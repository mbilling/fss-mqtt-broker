//! Kubernetes-style health endpoints over a tiny hand-rolled HTTP/1.1 server.
//!
//! Orchestrators (k8s liveness/readiness probes, load-balancer health checks) need
//! an HTTP signal the MQTT protocol does not provide. This module serves two:
//!
//! - **`GET /livez`** (alias `GET /healthz`) — **liveness**: the process is up and
//!   the hub actor loop is draining commands (it answers a [`HubCommand::Ping`]
//!   within [`LIVE_TIMEOUT`]). A failing `/livez` means the broker is wedged and
//!   should be restarted.
//! - **`GET /readyz`** — **readiness**: it is safe to send this node client traffic.
//!   Ready = live **and** the mesh has at least `min_members` members **and**, when
//!   durable sessions are enabled, the lease group is ready
//!   ([`DurablePlane::lease_group_ready`]) — there is a leader and this node is a
//!   voter, so it can durably own the sessions it would be handed. A failing
//!   `/readyz` should pull the node from the Service endpoints **without** killing it
//!   (correct during a rolling restart or a transient lease blip).
//!
//! No HTTP framework is pulled in: the server parses the request line, routes on the
//! path, and writes a small JSON body with `Connection: close`. It is deliberately
//! minimal and strictly **read-only** (`GET`/`HEAD` only). `/readyz` carries the
//! liveness/readiness booleans, member count, lease-group-ready flag, and (ADR 0049)
//! durable-serviceability detail — voter count and quorum-ack age — without those
//! details ever changing the ready/NotReady status code. **`GET /statusz`**
//! (ADR 0054) is the wider, structured operator-facing state body: identity,
//! membership view, lease detail, decommission, brownout, store sizes, and protocol
//! range — everything a controller (or a human with `curl`) needs to act, none of it
//! secret material, all of it on the same unauthenticated ops-network trust model as
//! the probes (ADR 0020 §2).

use crate::hub::{HubCommand, HubTx};
use mqtt_cluster::decommission::DrainStatus;
use mqtt_cluster::durable_plane::DurablePlane;
use mqtt_cluster::placement::Placement;
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tracing::debug;

/// How long the liveness probe waits for the hub to answer its ping before
/// reporting the broker wedged.
const LIVE_TIMEOUT: Duration = Duration::from_secs(2);

/// Shared brownout state (ADR 0054): flipped by the hub on
/// [`HubCommand::SetBrownout`] transitions, read by the `/statusz` body. The
/// rejection counters record symptoms; this is the condition itself.
#[derive(Debug, Default)]
pub struct BrownoutStatus {
    on: std::sync::atomic::AtomicBool,
    since_unix: std::sync::atomic::AtomicU64,
}

impl BrownoutStatus {
    /// Record a brownout transition (`on` = entered, `!on` = lifted).
    pub fn set(&self, on: bool) {
        use std::sync::atomic::Ordering::Relaxed;
        self.on.store(on, Relaxed);
        let since = if on {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs())
        } else {
            0
        };
        self.since_unix.store(since, Relaxed);
    }

    /// `(active, since-unix-seconds)`; `since` is `None` when not browned out.
    #[must_use]
    pub fn read(&self) -> (bool, Option<u64>) {
        use std::sync::atomic::Ordering::Relaxed;
        let on = self.on.load(Relaxed);
        let since = self.since_unix.load(Relaxed);
        (on, (on && since > 0).then_some(since))
    }
}

/// The durable sessions the hub has quarantined as unreadable (issue #1049),
/// written by the hub on every change and read by the `/statusz` body
/// (`session_quarantine`). `count` is whole; `sessions` holds the first
/// [`QUARANTINE_LISTED`](crate::hub::QUARANTINE_LISTED), each `(client id, last error)`.
#[derive(Debug, Default)]
pub struct SessionQuarantine {
    state: std::sync::Mutex<(usize, Vec<(String, String)>)>,
}

impl SessionQuarantine {
    /// Replace the snapshot: `count` quarantined sessions, the first of them listed.
    pub fn set(&self, count: usize, sessions: Vec<(String, String)>) {
        *self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = (count, sessions);
    }

    /// `(count, listed sessions)`.
    #[must_use]
    pub fn read(&self) -> (usize, Vec<(String, String)>) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

/// Cap on the bytes read while consuming the request HEAD (request line + every
/// header, through the terminating blank line) — a crude guard against a client
/// that streams forever. Generous: real probes and Prometheus-family scrapers
/// send well under 2 KiB of headers.
const MAX_REQUEST_HEAD: usize = 32 * 1024;

/// What the health server needs to answer probes: a handle to ping the hub, and the
/// readiness inputs (live membership and, when durable, the lease-group endpoint).
#[derive(Clone)]
pub struct HealthState {
    hub: HubTx,
    placement: Option<Arc<RwLock<Placement>>>,
    durable: Option<DurablePlane>,
    min_members: usize,
    /// Startup wiring has finished, including binding every configured client listener.
    startup_complete: Arc<std::sync::atomic::AtomicBool>,
    /// Set on graceful shutdown (ADR 0019): `/readyz` reports not-ready while draining
    /// so orchestrators stop routing new traffic, but `/livez` stays up so we are not
    /// killed mid-drain.
    draining: Arc<std::sync::atomic::AtomicBool>,
    /// Set when a decommission drain starts (ADR 0043 P3): `/readyz` then reports
    /// the drain's progress — pending hand-offs, rounds, completion — so an
    /// operator can watch the departure instead of guessing.
    decommission: Arc<OnceLock<Arc<DrainStatus>>>,
    /// When set, `GET /metrics` serves Prometheus exposition (ADR 0020); otherwise it 404s.
    metrics: Option<Arc<mqtt_observability::metrics::Metrics>>,
    /// `durable.write_elision_ms` (ADR 0089); 0 leaves `/statusz` without the block.
    write_elision_ms: u32,
    /// Identity block for `/statusz` (ADR 0054): the node id plus the shared
    /// cluster identity (founder flag + cluster id, filled at founding or on
    /// gossip adoption). `None` = `/statusz` 404s (opt-in via [`with_status`]).
    identity: Option<(String, Arc<mqtt_cluster::cluster_identity::ClusterIdentity>)>,
    /// Which release's default limits this node applies (ADR 0041 0041-T21a).
    limit_defaults: Option<Arc<crate::limit_defaults::DefaultsState>>,
    /// Brownout state for `/statusz` (ADR 0054).
    brownout: Option<Arc<BrownoutStatus>>,
    /// Store-size snapshot for `/statusz` (ADR 0054).
    stores: Option<Arc<crate::store_watch::StoreSnapshot>>,
    /// Applied-config checksum + generation for `/statusz` (ADR 0054 T3).
    config: Option<Arc<crate::reload::ConfigStamp>>,
    /// Accepted SWIM key fingerprints (rotation posture, ADR 0054 T3); filled
    /// once the gossip plane starts. Fingerprints only — never material.
    keys: Option<Arc<std::sync::OnceLock<Vec<String>>>>,
    /// Backup + restore state (ADR 0062): the `/statusz` blocks, and the `/readyz` gate
    /// that keeps a RESTORING node out of rotation until its import finishes.
    backup: Option<Arc<crate::backup::BackupStatus>>,
    /// Re-found self-quarantine (issue #92 follow-up): `(guard enabled and cluster
    /// networking configured, foreign-cluster gossip seen)`. `None` when the guard is
    /// off or this is not a cluster node. See [`Self::refound_quarantined`].
    refound: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// SWIM isolation flag (issue #368), written by the gossip driver: set while this
    /// node's own probes go unanswered past the isolation threshold, meaning its
    /// membership view is UNCONFIRMED (the one-way-failure shape where the view keeps
    /// looking healthy while peers evict us). Surfaced on `/statusz` so an operator
    /// reading the evictee sees the contradiction the counts alone hide.
    swim_isolated: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// The durable sessions the hub quarantined as unreadable (issue #1049), for the
    /// `/statusz` `session_quarantine` block.
    session_quarantine: Option<Arc<SessionQuarantine>>,
    /// The boot-time volume probe (ADR 0076) + the durable writer's counters,
    /// for the `/statusz` `store` block: the barrier floor durable throughput
    /// should be read against, and the live group-commit shape.
    store_probe: Option<(
        Arc<crate::store_probe::ProbeSlot>,
        Option<Arc<mqtt_cluster::durable_plane::WriterStats>>,
    )>,
    /// How many files the replica store spans (ADR 0076 T2). Reported in the
    /// `store` block so the layout an operator is running is answerable from
    /// the node, not inferred from `ls`.
    store_shards: Option<usize>,
    /// Cordon (ADR 0081 T8): set by the admin API. `/readyz` reports not-ready so
    /// load balancers stop sending new clients, and `/statusz` says why; existing
    /// sessions stay connected.
    cordon: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// The rule engine, for the `/statusz` `rules` block (ADR 0084): filled once the
    /// rules are loaded, after the health server is already up.
    rules: Arc<OnceLock<crate::rules::Rules>>,
}

impl std::fmt::Debug for HealthState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HealthState")
            .field("min_members", &self.min_members)
            .field("durable", &self.durable.is_some())
            .finish_non_exhaustive()
    }
}

/// A readiness snapshot, serialized into the `/readyz` JSON body.
#[allow(clippy::struct_excessive_bools)] // independent readiness predicates, not mutually exclusive states
struct Report {
    live: bool,
    ready: bool,
    startup_complete: bool,
    members: Option<usize>,
    lease_group_ready: Option<bool>,
    /// `(pending hand-offs, rounds, complete)` when a decommission drain is
    /// active (ADR 0043 P3).
    decommission: Option<(usize, u64, bool)>,
    /// Durable-serviceability signals (ADR 0049), reported in the body so an operator
    /// probing a suspect node can see a *green-but-degraded* durable plane — without
    /// changing the ready/`NotReady` contract the plain `/readyz` status code carries.
    /// `voters`: current lease-group voter count; `quorum_ack_age_ms`: ms since the
    /// leader last had a quorum ack (a growing value is the fsync-bound degradation
    /// behind the 2026-07-14 incident).
    voters: Option<usize>,
    quorum_ack_age_ms: Option<u64>,
    /// Whether a restore-from-backup is importing (ADR 0062). Reported in the body
    /// because a node that is `NotReady` for a bounded, progressing reason must not look
    /// like one that is merely slow to start.
    restoring: bool,
    /// Cordoned by an operator (ADR 0081 T8): not-ready on purpose, and staying so.
    cordoned: bool,
}

impl Report {
    fn to_json(&self) -> String {
        use std::fmt::Write;
        let status = if self.ready { "ok" } else { "unavailable" };
        let mut s = format!(
            "{{\"status\":\"{status}\",\"live\":{},\"ready\":{},\"startup_complete\":{}",
            self.live, self.ready, self.startup_complete
        );
        if let Some(m) = self.members {
            let _ = write!(s, ",\"members\":{m}");
        }
        if let Some(l) = self.lease_group_ready {
            let _ = write!(s, ",\"lease_group_ready\":{l}");
        }
        if let Some((pending, rounds, complete)) = self.decommission {
            let _ = write!(
                s,
                ",\"decommission\":{{\"pending\":{pending},\"rounds\":{rounds},\"complete\":{complete}}}"
            );
        }
        if let Some(v) = self.voters {
            let _ = write!(s, ",\"voters\":{v}");
        }
        if let Some(ms) = self.quorum_ack_age_ms {
            let _ = write!(s, ",\"quorum_ack_age_ms\":{ms}");
        }
        if self.restoring {
            s.push_str(",\"restore\":{\"in_progress\":true,\"reason\":\"restore-in-progress\"}");
        }
        if self.cordoned {
            s.push_str(",\"cordon\":{\"active\":true,\"reason\":\"cordoned-by-operator\"}");
        }
        s.push('}');
        s
    }
}

impl HealthState {
    /// Build the health state. `placement` (when clustered) supplies the member
    /// count; `durable` (when durable sessions are on) supplies lease-group
    /// readiness; `min_members` is the smallest mesh size `/readyz` accepts (1 = no
    /// membership gate).
    #[must_use]
    pub fn new(
        hub: HubTx,
        placement: Option<Arc<RwLock<Placement>>>,
        durable: Option<DurablePlane>,
        min_members: usize,
    ) -> Self {
        Self {
            hub,
            placement,
            durable,
            min_members,
            startup_complete: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            decommission: Arc::new(OnceLock::new()),
            metrics: None,
            write_elision_ms: 0,
            identity: None,
            limit_defaults: None,
            refound: None,
            swim_isolated: None,
            session_quarantine: None,
            store_probe: None,
            store_shards: None,
            cordon: None,
            backup: None,
            brownout: None,
            stores: None,
            config: None,
            keys: None,
            rules: Arc::new(OnceLock::new()),
        }
    }

    /// Hold readiness until the caller finishes startup. Production installs a false
    /// flag before starting health and sets it only after all client listeners bind.
    /// Liveness and the other readiness gates remain independent.
    #[must_use]
    pub fn with_startup_complete(mut self, flag: Arc<std::sync::atomic::AtomicBool>) -> Self {
        self.startup_complete = flag;
        self
    }

    /// Enable `GET /statusz` (ADR 0054): the structured operator-facing state body.
    /// `node_id` + the shared `cluster` identity form the identity block; `brownout`
    /// and `stores` are the shared snapshots the hub and store watcher keep current.
    #[must_use]
    pub fn with_status(
        mut self,
        node_id: String,
        cluster: Arc<mqtt_cluster::cluster_identity::ClusterIdentity>,
        brownout: Arc<BrownoutStatus>,
        config: Arc<crate::reload::ConfigStamp>,
        keys: Arc<std::sync::OnceLock<Vec<String>>>,
        stores: Option<Arc<crate::store_watch::StoreSnapshot>>,
    ) -> Self {
        self.identity = Some((node_id, cluster));
        self.brownout = Some(brownout);
        self.config = Some(config);
        self.keys = Some(keys);
        self.stores = stores;
        self
    }

    /// Report which release's default limits this node applies on `/statusz`
    /// (ADR 0041 0041-T21a): `limits_defaults` (`1.3`, `1.4` or `pending`), where it came
    /// from (`limits_defaults_from`: `setting` or `cluster`), and the column the cluster id
    /// records (`limits_defaults_cluster`), which can differ under a setting.
    #[must_use]
    pub fn with_limit_defaults(mut self, state: Arc<crate::limit_defaults::DefaultsState>) -> Self {
        self.limit_defaults = Some(state);
        self
    }

    /// Report the online-backup and restore state (ADR 0062) on `/statusz`, and fail
    /// `/readyz` while a restore is importing.
    #[must_use]
    pub fn with_backup_status(mut self, status: Arc<crate::backup::BackupStatus>) -> Self {
        self.backup = Some(status);
        self
    }

    /// Report the admin API's cordon (ADR 0081 T8): not-ready while it is set.
    #[must_use]
    pub fn with_cordon(mut self, flag: Arc<std::sync::atomic::AtomicBool>) -> Self {
        self.cordon = Some(flag);
        self
    }

    fn cordoned(&self) -> bool {
        self.cordon
            .as_ref()
            .is_some_and(|c| c.load(std::sync::atomic::Ordering::Acquire))
    }

    /// Serve Prometheus metrics on `GET /metrics` from this health server (ADR 0020).
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<mqtt_observability::metrics::Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// The write-elision window in force (ADR 0089), so `/statusz` can report what
    /// share of held deliveries the subscribers' PUBACKs discharged.
    #[must_use]
    pub fn with_write_elision_ms(mut self, ms: u32) -> Self {
        self.write_elision_ms = ms;
        self
    }

    /// Arm the re-found self-quarantine (issue #92 follow-up, ADR 0054 amendment).
    ///
    /// `evidence` is set by the gossip driver the first time it drops a datagram from a
    /// FOREIGN cluster. Pass `None` (do not call this) when `cluster.refound_guard` is
    /// off or the node is not cluster-configured — a standalone broker has no second
    /// cluster to be confused with.
    #[must_use]
    pub fn with_refound_guard(mut self, evidence: Arc<std::sync::atomic::AtomicBool>) -> Self {
        self.refound = Some(evidence);
        self
    }

    /// Surface the SWIM isolation flag (issue #368) on `/statusz`.
    ///
    /// `flag` is written by the gossip driver when this node's own probes go
    /// unanswered past the isolation threshold. Statusz-only: readiness is NOT
    /// gated on it (the lease-group and membership gates already fail closed;
    /// this flag explains WHY, on the one node whose own view cannot).
    #[must_use]
    pub fn with_swim_isolated(mut self, flag: Arc<std::sync::atomic::AtomicBool>) -> Self {
        self.swim_isolated = Some(flag);
        self
    }

    /// Surface the hub's quarantined sessions (issue #1049) on `/statusz`.
    /// Statusz-only: readiness is NOT gated on it (a decision on #1049 — an
    /// incomplete or quarantined scan does not make a node not-ready).
    #[must_use]
    pub fn with_session_quarantine(mut self, status: Arc<SessionQuarantine>) -> Self {
        self.session_quarantine = Some(status);
        self
    }

    /// Surface the data-dir volume probe and the durable writer's live
    /// counters (ADR 0076) as the `/statusz` `store` block.
    #[must_use]
    pub fn with_store_probe(
        mut self,
        probe: Arc<crate::store_probe::ProbeSlot>,
        writer: Option<Arc<mqtt_cluster::durable_plane::WriterStats>>,
    ) -> Self {
        self.store_probe = Some((probe, writer));
        self
    }

    /// Report the replica store's committed shard count (ADR 0076 T2).
    #[must_use]
    pub fn with_store_shards(mut self, shards: usize) -> Self {
        self.store_shards = Some(shards);
        self
    }

    /// Whether this node has quarantined ITSELF as the odd one out of a split brain.
    ///
    /// True when the guard is armed (cluster-configured, not disabled) and both:
    ///
    /// 1. **another cluster's gossip has been observed** — datagrams stamped with a
    ///    different identity, which this node drops as `cluster-mismatch`; and
    /// 2. **this node is alone** — its membership view holds only itself.
    ///
    /// Together those identify the divergent node and only the divergent node. It
    /// rejects every foreign datagram, so it never learns a peer and its view stays at
    /// one indefinitely; the healthy majority sees the same foreign gossip but has each
    /// other, so it keeps serving. A genuine first bootstrap is alone too — but nothing
    /// is alive to send it foreign gossip, so the first conjunct is unreachable and
    /// ordered bring-up is unaffected.
    ///
    /// Deliberately **not** keyed on `ClusterIdentity::minted`. That was the first
    /// design and the kind e2e falsified it: `minted` is per-PROCESS, while the
    /// divergence lives on disk. The re-founder mints only in its first life; once it
    /// has written the new `cluster-id`, every later life *loads* it and looks
    /// innocent — and the operator's fence, by deleting the pod, is exactly what ends
    /// that first life. Membership is the property that survives a restart.
    ///
    /// Evaluated live rather than latched, so a node that legitimately rejoins (its
    /// view grows past one) serves again without an operator having to clear anything.
    fn refound_quarantined(&self) -> bool {
        let Some(evidence) = &self.refound else {
            return false;
        };
        if !evidence.load(std::sync::atomic::Ordering::Acquire) {
            return false;
        }
        // `None` = not cluster-configured, which the arming check already excludes.
        self.member_count().is_some_and(|n| n <= 1)
    }

    /// A handle to this state's draining flag (ADR 0019). Setting it makes `/readyz`
    /// report not-ready (while `/livez` stays up), so an orchestrator drains traffic.
    #[must_use]
    pub fn draining_handle(&self) -> Arc<std::sync::atomic::AtomicBool> {
        self.draining.clone()
    }

    /// The slot a starting decommission drain (ADR 0043 P3) publishes its
    /// [`DrainStatus`] into, making the drain's progress visible on `/readyz`.
    #[must_use]
    pub fn decommission_slot(&self) -> Arc<OnceLock<Arc<DrainStatus>>> {
        self.decommission.clone()
    }

    /// The slot the rule engine goes in once it is loaded (ADR 0084): `/statusz` then
    /// reports the running rules' digest and counts, so the cluster view can show a node
    /// whose rules differ.
    #[must_use]
    pub fn rules_slot(&self) -> Arc<OnceLock<crate::rules::Rules>> {
        self.rules.clone()
    }

    /// Whether the hub actor loop is draining: it answers a ping within
    /// [`LIVE_TIMEOUT`]. A closed channel (hub gone) or a timeout reads as not-live.
    async fn live(&self) -> bool {
        let (tx, rx) = oneshot::channel();
        if self.hub.send(HubCommand::Ping { reply: tx }).is_err() {
            return false;
        }
        matches!(tokio::time::timeout(LIVE_TIMEOUT, rx).await, Ok(Ok(())))
    }

    /// The current member count, if this node is part of a cluster.
    fn member_count(&self) -> Option<usize> {
        self.placement.as_ref().map(|p| {
            p.read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .member_count()
        })
    }

    /// Evaluate readiness: live, mesh at/above `min_members`, and (when durable) the
    /// lease group ready.
    async fn readiness(&self) -> Report {
        let live = self.live().await;
        let members = self.member_count();
        let lease_group_ready = self.durable.as_ref().map(DurablePlane::lease_group_ready);
        let draining = self.draining.load(std::sync::atomic::Ordering::Acquire);
        let refound_quarantined = self.refound_quarantined();
        // Publish it as a gauge too (ADR 0020): a node that has quarantined itself is
        // NotReady forever, which no orchestrator-level alert distinguishes from a slow
        // start. This is the alertable signal.
        if let Some(m) = &self.metrics {
            m.set_refound_quarantine(refound_quarantined);
        }
        // A RESTORING node is not ready, and must say so: the import runs before the client
        // listeners bind, so reporting Ready would send an orchestrator's traffic to a port
        // that is not open yet (ADR 0062).
        let restoring = self
            .backup
            .as_ref()
            .is_some_and(|b| b.restore_in_progress());
        let startup_complete = self
            .startup_complete
            .load(std::sync::atomic::Ordering::Acquire);
        let cordoned = self.cordoned();
        let ready = startup_complete
            && !restoring
            && !refound_quarantined
            && !cordoned
            && !draining
            && live
            && members.is_none_or(|n| n >= self.min_members)
            && lease_group_ready.unwrap_or(true);
        let decommission = self.decommission.get().map(|d| {
            use std::sync::atomic::Ordering::Acquire;
            (
                d.pending.load(Acquire),
                d.rounds.load(Acquire),
                d.complete.load(Acquire),
            )
        });
        // Durable-serviceability detail (ADR 0049): voter count + quorum-ack age, so a
        // degraded-but-green durable plane is visible in the body (status code unchanged).
        let voters = self.durable.as_ref().map(DurablePlane::voter_count);
        let quorum_ack_age_ms = self
            .durable
            .as_ref()
            .and_then(DurablePlane::quorum_ack_age_ms);
        Report {
            live,
            ready,
            startup_complete,
            members,
            lease_group_ready,
            decommission,
            voters,
            quorum_ack_age_ms,
            restoring,
            cordoned,
        }
    }
}

/// Minimal JSON string escaping for operator-supplied values (node ids,
/// addresses, domains): quotes, backslashes, and control bytes.
fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write;
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out
}

impl HealthState {
    /// Build the `/statusz` body (ADR 0054): the structured, read-only,
    /// operator-facing state of this node. Unbounded detail (member lists, voter
    /// ids) lives HERE, never in metric labels — the ADR 0020 cardinality rule.
    /// Every value is broker state an ops-network reader may see; no secret
    /// material is ever included.
    // A flat, section-by-section JSON assembly — long by field count, not complexity.
    #[allow(clippy::too_many_lines)]
    pub async fn statusz(&self) -> Option<String> {
        use std::fmt::Write;
        let (node_id, cluster) = self.identity.as_ref()?;
        let report = self.readiness().await;
        let mut s = format!(
            "{{\"node_id\":\"{}\",\"version\":\"{}\",\"crypto\":\"{}\",\"founder\":{},\"ready\":{},\"live\":{},\"startup_complete\":{}",
            json_escape(node_id),
            env!("CARGO_PKG_VERSION"),
            mqtt_net::tls::crypto_module(),
            cluster.founder(),
            report.ready,
            report.live,
            report.startup_complete,
        );
        // The cluster identity (ADR 0054 T2): absent until known (a joiner before
        // its first authenticated contact). The operator's split-brain check is
        // "every pod reports the SAME cluster_id".
        if let Some(id) = cluster.get() {
            let _ = write!(s, ",\"cluster_id\":\"{}\"", json_escape(&id));
        }
        // Which release's default limits apply (ADR 0041 0041-T21a). "pending" is a joiner
        // that has not learned the cluster id yet and runs the tighter of the two columns.
        if let Some(state) = &self.limit_defaults {
            let applied = state.get();
            let _ = write!(s, ",\"limits_defaults\":\"{}\"", applied.label());
            if let Some(from) = applied.source_label() {
                let _ = write!(s, ",\"limits_defaults_from\":\"{from}\"");
            }
            if let Some(id) = cluster.get() {
                let _ = write!(
                    s,
                    ",\"limits_defaults_cluster\":\"{}\"",
                    crate::limit_defaults::classify_cluster_id(&id).as_str()
                );
            }
        }
        // Self-quarantine (issue #92 follow-up): this node re-founded beside a live
        // cluster and has taken itself out of rotation. Reported explicitly, because a
        // node that is merely NotReady looks like one that is still starting — and this
        // one will never become ready on its own.
        if self.refound_quarantined() {
            let _ = write!(
                s,
                ",\"quarantine\":{{\"active\":true,\"reason\":\"refounded-beside-live-cluster\"}}"
            );
        }
        // SWIM isolation (issue #368): the one node whose membership view looks
        // healthiest may be the one nobody can hear. Reported here because every
        // OTHER signal on this node (members, lease detail) is exactly the stale
        // view the flag impeaches.
        if let Some(flag) = &self.swim_isolated {
            if flag.load(std::sync::atomic::Ordering::Relaxed) {
                s.push_str(",\"swim_isolated\":true");
            }
        }
        // Quarantined sessions (issue #1049): durable sessions this node owns and
        // cannot read, which its session scans no longer wait for. Present only while
        // there are any; the count is whole, the list the first few.
        if let Some(q) = &self.session_quarantine {
            let (count, sessions) = q.read();
            if count > 0 {
                let _ = write!(
                    s,
                    ",\"session_quarantine\":{{\"count\":{count},\"sessions\":["
                );
                for (i, (client, error)) in sessions.iter().enumerate() {
                    if i > 0 {
                        s.push(',');
                    }
                    let _ = write!(
                        s,
                        "{{\"client\":\"{}\",\"error\":\"{}\"}}",
                        json_escape(client),
                        json_escape(error)
                    );
                }
                s.push_str("]}");
            }
        }
        // Cordon (ADR 0081 T8): refusing new connections on an operator's say-so.
        if self.cordoned() {
            s.push_str(",\"cordon\":{\"active\":true}");
        }
        // A temporary log filter (ADR 0081 T9): what is overriding the configured one, and
        // for how much longer.
        if let Some(status) = crate::log_filter::global().map(crate::log_filter::LogFilter::status)
        {
            if let (Some(filter), Some(secs)) =
                (status.override_filter, status.override_remaining_secs)
            {
                let _ = write!(
                    s,
                    ",\"log_filter\":{{\"override\":\"{}\",\"remaining_secs\":{secs}}}",
                    json_escape(&filter)
                );
            }
        }
        // The store's self-measurement (ADR 0076): the boot-probed barrier
        // floor of the data-dir volume, and the durable writer's cumulative
        // group-commit shape. The floor is the number every durable-throughput
        // figure should be read against — published by the broker itself so an
        // operator does not need a bench rig to learn it.
        if let Some((probe, writer)) = &self.store_probe {
            s.push_str(",\"store\":{");
            match probe.get() {
                Some(p) => {
                    let _ = write!(
                        s,
                        "\"barrier_floor\":{},\"barrier_floor_4stream\":{},\"probed_at\":{}",
                        p.single_per_sec, p.four_stream_per_sec, p.probed_epoch_secs
                    );
                }
                None => s.push_str("\"probed\":false"),
            }
            if let Some(shards) = self.store_shards {
                let _ = write!(s, ",\"shards\":{shards}");
            }
            if let Some(w) = writer {
                use std::sync::atomic::Ordering::Relaxed;
                let batches = w.batches.load(Relaxed);
                let ops = w.ops.load(Relaxed);
                let commit_ms = w
                    .commit_nanos
                    .load(Relaxed)
                    .checked_div(batches)
                    .unwrap_or(0)
                    / 1_000_000;
                let mean_batch_x100 = (ops * 100).checked_div(batches).unwrap_or(0);
                let _ = write!(
                    s,
                    ",\"writer\":{{\"batches\":{batches},\"ops\":{ops},\
                     \"mean_batch_x100\":{mean_batch_x100},\"max_batch\":{},\
                     \"commit_ms_mean\":{commit_ms}}}",
                    w.max_batch.load(Relaxed)
                );
            }
            s.push('}');
        }
        // Write elision (ADR 0089 D9): the window, and what the held deliveries came
        // to. `discharged_x100` is the share of held deliveries the subscriber's
        // PUBACK discharged inside the window; the rest were written.
        if let (true, Some(m)) = (self.write_elision_ms > 0, &self.metrics) {
            let e = m.elision_snapshot();
            let discharged_x100 = (e.elided * 10_000)
                .checked_div(e.elided + e.written)
                .unwrap_or(0);
            let _ = write!(
                s,
                ",\"write_elision\":{{\"window_ms\":{},\"elided\":{},\"written\":{},\
                 \"discharged_x100\":{discharged_x100},\"backoffs\":{},\"behind\":{}}}",
                self.write_elision_ms, e.elided, e.written, e.backoffs, e.behind
            );
        }
        // The hub loop's placement (ADR 0092 D1): an OS thread of its own or a task of
        // the shared runtime, and the CPU it is pinned to (`null` when it is not).
        if let Some((dedicated, core)) = self.metrics.as_ref().and_then(|m| m.hub_thread()) {
            let _ = write!(
                s,
                ",\"hub\":{{\"thread\":\"{}\",\"core\":{}}}",
                if dedicated { "dedicated" } else { "shared" },
                core.map_or_else(|| "null".to_string(), |c| c.to_string())
            );
        }
        // Membership: the placement view (self + non-dead peers). Deterministic order.
        if let Some(p) = &self.placement {
            let (members, health, floor, floor_source) = {
                let p = p.read().unwrap_or_else(std::sync::PoisonError::into_inner);
                (
                    p.members_snapshot(),
                    p.replication_health(),
                    p.min_replicas(),
                    p.write_floor_source(),
                )
            };
            s.push_str(",\"members\":[");
            for (i, (id, addr, domain)) in members.iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                let _ = write!(s, "{{\"id\":\"{}\"", json_escape(&id.0));
                if let Some(a) = addr {
                    let _ = write!(s, ",\"addr\":\"{}\"", json_escape(a));
                }
                if let Some(d) = domain {
                    let _ = write!(s, ",\"failure_domain\":\"{}\"", json_escape(d));
                }
                s.push('}');
            }
            s.push(']');
            // Replication health (issue #167): the silent min(R, members) degradation,
            // stated where an operator looks. `under_replicated: true` means at least
            // one placement group is committing durable writes on fewer copies than
            // configured; `min_actual < write_floor` means groups below the floor are
            // REFUSING durable writes instead. `write_floor_source` (issue #239)
            // disambiguates a floor of 1 three ways: `derived` = this node knows of no
            // peers yet, `configured` = the operator set an explicit floor (1 = disabled),
            // `durable-off` = there is no durable plane, so nothing can be refused.
            let _ = write!(
                s,
                ",\"replication\":{{\"desired\":{},\"min_actual\":{},\
                 \"under_replicated\":{},\"write_floor\":{floor},\
                 \"write_floor_source\":\"{}\"}}",
                health.desired,
                health.min_actual,
                health.is_under_replicated(),
                floor_source,
            );
        }
        // Lease group (durable mode): role, epoch, voter identities, readiness —
        // and which OWNERSHIP DOMAIN is in force (ADR 0073): "members" while the
        // whole cluster holds the scale-out capability, "voters" otherwise
        // (ADR 0049's posture, including the operator escape hatch and any
        // mixed-version window).
        if let Some(plane) = &self.durable {
            // The committed replication factor, an open change's progress, and a
            // reload's proposal with why it waits or was refused (ADR 0080 §4).
            let _ = write!(
                s,
                ",\"replication_factor\":{}",
                plane.replica_change().statusz_fragment()
            );
            let (is_leader, epoch) = plane.lease_role();
            let _ = write!(
                s,
                ",\"lease\":{{\"leader\":{is_leader},\"epoch\":{epoch},\"group_ready\":{},\"ownership_domain\":\"{}\",\"voters\":[",
                plane.lease_group_ready(),
                if plane.ownership_domain_all() {
                    "members"
                } else {
                    "voters"
                }
            );
            for (i, v) in plane.voter_ids().iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                let _ = write!(s, "\"{}\"", json_escape(&v.0));
            }
            s.push(']');
            if let Some(ms) = plane.quorum_ack_age_ms() {
                let _ = write!(s, ",\"quorum_ack_age_ms\":{ms}");
            }
            let (current, tracked) = plane.caught_up_summary();
            let _ = write!(
                s,
                ",\"replica_groups\":{{\"current\":{current},\"tracked\":{tracked}}}}}"
            );
        }
        // Decommission drain (ADR 0043), including the previously unsurfaced
        // `active` flag — an operator distinguishes a draining shrink from a roll.
        if let Some(d) = self.decommission.get() {
            use std::sync::atomic::Ordering::Acquire;
            let _ = write!(
                s,
                ",\"decommission\":{{\"active\":{},\"pending\":{},\"rounds\":{},\"complete\":{}}}",
                d.active.load(Acquire),
                d.pending.load(Acquire),
                d.rounds.load(Acquire),
                d.complete.load(Acquire)
            );
        }
        // Brownout state (ADR 0041 §5): the condition, not the symptoms.
        if let Some(b) = &self.brownout {
            let (on, since) = b.read();
            let _ = write!(s, ",\"brownout\":{{\"disk\":{on}");
            if let Some(t) = since {
                let _ = write!(s, ",\"since_unix\":{t}");
            }
            s.push('}');
        }
        // Store sizes + watermark, from the store watcher's shared snapshot.
        if let Some(stores) = &self.stores {
            let (sizes, max) = stores.read();
            s.push_str(",\"store\":{");
            for (i, (name, bytes)) in sizes.iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                let _ = write!(s, "\"{name}\":{bytes}");
            }
            if let Some(max) = max {
                let _ = write!(s, ",\"max_bytes\":{max}");
            }
            s.push('}');
        }
        // Rotation posture (ADR 0054 T3): accepted-key FINGERPRINTS (never
        // material) — 1 steady state, 2 = a rotation window is open.
        if let Some(fps) = self.keys.as_ref().and_then(|k| k.get()) {
            let _ = write!(s, ",\"keys\":{{\"count\":{},\"fingerprints\":[", fps.len());
            for (i, fp) in fps.iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                let _ = write!(s, "\"{}\"", json_escape(fp));
            }
            s.push_str("]}");
        }
        // Applied-config identity (ADR 0054 T3): the fleet convergence check is
        // "same checksum on every node".
        if let Some(stamp) = &self.config {
            let (sum, generation) = stamp.read();
            if !sum.is_empty() {
                let _ = write!(
                    s,
                    ",\"config\":{{\"checksum\":\"{sum}\",\"generation\":{generation}}}"
                );
            }
        }
        // The running rules (ADR 0084): per node, so "same digest everywhere" is the
        // fleet's convergence check after a rules write, which reaches one node only.
        if let Some(rules) = self.rules.get() {
            let set = rules.current();
            let _ = write!(
                s,
                ",\"rules\":{{\"digest\":\"{}\",\"rules\":{},\"enabled\":{}}}",
                json_escape(set.digest()),
                set.len(),
                crate::reload::enabled_rules(&set)
            );
        }
        // Online backup + restore (ADR 0062): the last export's age is the RPO an operator
        // alerts on, and a restore in progress is why this node is NotReady.
        if let Some(fragment) = self.backup.as_ref().and_then(|b| b.statusz_fragment()) {
            s.push_str(&fragment);
        }
        // Peer-bus protocol range: a mixed-version fleet is visible per node.
        let _ = write!(
            s,
            ",\"proto\":{{\"min\":{},\"max\":{}}}",
            mqtt_cluster::peer::PROTO_MIN,
            mqtt_cluster::peer::PROTO_MAX
        );
        s.push('}');
        Some(s)
    }
}

/// Serve health endpoints on `listener` for the life of the process. Each connection is
/// handled off the accept loop so a slow client cannot stall probes, and an accept error
/// pauses rather than ends the loop (issue #504): a dead health listener leaves `/metrics`,
/// `/readyz` and `/livez` unanswered while the broker runs.
pub async fn serve(listener: TcpListener, state: HealthState) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let state = state.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle(stream, state).await {
                        debug!(error = %e, "health connection ended with an error");
                    }
                });
            }
            Err(e) => crate::accept::pause_after_error(&e, "health").await,
        }
    }
}

/// Read one request, route it, write the response, close.
async fn handle(mut stream: TcpStream, state: HealthState) -> std::io::Result<()> {
    let target = read_request_target(&mut stream).await?;
    let (status, body, content_type) = match target {
        Some(path) => route(&state, &path).await,
        None => (400, "{\"error\":\"bad request\"}".to_string(), JSON),
    };
    write_response(&mut stream, status, &body, content_type).await
}

/// JSON content type for the health endpoints.
const JSON: &str = "application/json";
/// `OpenMetrics` content type for `/metrics` (the format `prometheus-client` emits).
const OPENMETRICS: &str = "application/openmetrics-text; version=1.0.0; charset=utf-8";

/// Map a request path to an HTTP status, body, and content type.
async fn route(state: &HealthState, path: &str) -> (u16, String, &'static str) {
    match path {
        "/livez" | "/healthz" => {
            if state.live().await {
                (200, "{\"status\":\"ok\",\"live\":true}".to_string(), JSON)
            } else {
                (
                    503,
                    "{\"status\":\"unavailable\",\"live\":false}".to_string(),
                    JSON,
                )
            }
        }
        "/readyz" => {
            let report = state.readiness().await;
            (if report.ready { 200 } else { 503 }, report.to_json(), JSON)
        }
        // Metrics exposition (ADR 0020); 404 when metrics are not enabled.
        "/metrics" => match &state.metrics {
            Some(m) => {
                // The rule state store counts its calls itself; a scrape reads them.
                if let Some(rules) = state.rules_slot().get() {
                    rules.export_state_metrics();
                }
                (200, m.render(), OPENMETRICS)
            }
            None => (404, "{\"error\":\"not found\"}".to_string(), JSON),
        },
        // Structured operator-facing state (ADR 0054); 404 until wired via
        // `with_status`. Always 200 when wired — /statusz reports state, only
        // /readyz carries the ready/NotReady contract in its status code.
        "/statusz" => match state.statusz().await {
            Some(body) => (200, body, JSON),
            None => (404, "{\"error\":\"not found\"}".to_string(), JSON),
        },
        _ => (404, "{\"error\":\"not found\"}".to_string(), JSON),
    }
}

/// Read the ENTIRE request head — request line plus every header, through the
/// terminating blank line — and return the request line's path (query string
/// stripped). `None` for a malformed line, a non-`GET`/`HEAD` method, a
/// connection that closes first, or an over-long head.
///
/// Consuming the whole head (not just the first line) is load-bearing, not
/// pedantry (issue #364): this server responds and closes, and closing a socket
/// with UNREAD data in its receive buffer sends RST, not FIN — which clobbers
/// the buffered response on the client. Whether a client survived was a race on
/// how its headers were segmented: `curl`'s two short headers usually share the
/// first segment and win; a Prometheus-family scraper's five headers over a real
/// network always lose, so every scrape failed with "connection reset by peer"
/// while curl said 200. GET/HEAD carry no body, so the head is the whole request.
async fn read_request_target(stream: &mut TcpStream) -> std::io::Result<Option<String>> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 1024];
    loop {
        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let line_end = buf[..end + 2]
                .windows(2)
                .position(|w| w == b"\r\n")
                .unwrap_or(end);
            return Ok(parse_request_line(&buf[..line_end]));
        }
        if buf.len() > MAX_REQUEST_HEAD {
            return Ok(None);
        }
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Ok(None); // closed before a full request head
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}

/// Parse `GET /path?query HTTP/1.1` into its path, accepting only `GET`/`HEAD`.
fn parse_request_line(line: &[u8]) -> Option<String> {
    let line = std::str::from_utf8(line).ok()?;
    let mut parts = line.split(' ');
    let method = parts.next()?;
    let target = parts.next()?;
    if method != "GET" && method != "HEAD" {
        return None;
    }
    let path = target.split('?').next().unwrap_or(target);
    Some(path.to_string())
}

/// Write a minimal HTTP/1.1 response with a JSON body and `Connection: close`.
async fn write_response(
    stream: &mut TcpStream,
    status: u16,
    body: &str,
    content_type: &str,
) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        503 => "Service Unavailable",
        _ => "",
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await
}

#[cfg(test)]
mod tests {
    use super::{parse_request_line, HealthState, LIVE_TIMEOUT};
    use crate::hub::{HubCommand, HubTx};
    use mqtt_cluster::placement::{Placement, DEFAULT_REPLICAS};
    use mqtt_cluster::NodeId;
    use std::sync::{Arc, RwLock};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc;

    /// A hub stand-in that answers pings, so `live()` succeeds.
    fn spawn_live_hub() -> HubTx {
        let (tx, mut rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(cmd) = rx.recv().await {
                if let HubCommand::Ping { reply } = cmd {
                    let _ = reply.send(());
                }
            }
        });
        HubTx::from(tx)
    }

    fn placement(members: usize) -> Arc<RwLock<Placement>> {
        let mut p = Placement::new(NodeId("self".into()), DEFAULT_REPLICAS);
        for i in 1..members {
            p.observe(
                &NodeId(format!("peer-{i}")),
                mqtt_cluster::swim::MemberState::Alive,
                &format!("peer-{i}:7000"),
                None,
            );
        }
        Arc::new(RwLock::new(p))
    }

    #[test]
    fn parses_get_and_head_with_query_strings() {
        assert_eq!(
            parse_request_line(b"GET /readyz HTTP/1.1").as_deref(),
            Some("/readyz")
        );
        assert_eq!(
            parse_request_line(b"HEAD /livez HTTP/1.1").as_deref(),
            Some("/livez")
        );
        assert_eq!(
            parse_request_line(b"GET /readyz?verbose=1 HTTP/1.1").as_deref(),
            Some("/readyz")
        );
        // A write method is refused (these endpoints are read-only).
        assert_eq!(parse_request_line(b"POST /readyz HTTP/1.1"), None);
        assert_eq!(parse_request_line(b"garbage"), None);
    }

    #[tokio::test]
    async fn livez_is_ok_when_the_hub_answers_and_unavailable_when_it_is_gone() {
        let live = HealthState::new(spawn_live_hub(), None, None, 1);
        assert_eq!(super::route(&live, "/livez").await.0, 200);
        assert_eq!(super::route(&live, "/healthz").await.0, 200);

        // A hub whose receiver is dropped is not live.
        let (tx, rx) = mpsc::unbounded_channel();
        drop(rx);
        let dead = HealthState::new(HubTx::from(tx), None, None, 1);
        assert_eq!(super::route(&dead, "/livez").await.0, 503);
    }

    #[tokio::test]
    async fn startup_must_finish_before_readiness_but_does_not_override_other_gates() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let complete = Arc::new(AtomicBool::new(false));
        let state = HealthState::new(spawn_live_hub(), Some(placement(1)), None, 1)
            .with_startup_complete(complete.clone());
        assert_eq!(super::route(&state, "/livez").await.0, 200);
        let (code, body, _) = super::route(&state, "/readyz").await;
        assert_eq!(code, 503, "a live hub is not yet a bound MQTT listener");
        assert!(body.contains("\"startup_complete\":false"));
        complete.store(true, Ordering::Release);
        assert_eq!(super::route(&state, "/readyz").await.0, 200);
        state.draining_handle().store(true, Ordering::Release);
        assert_eq!(super::route(&state, "/readyz").await.0, 503);
        let below_floor = HealthState::new(spawn_live_hub(), Some(placement(1)), None, 2)
            .with_startup_complete(complete);
        assert_eq!(super::route(&below_floor, "/readyz").await.0, 503);
    }

    #[tokio::test]
    async fn a_cordon_makes_readyz_not_ready_and_statusz_say_why() {
        let flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cluster = Arc::new(
            mqtt_cluster::cluster_identity::ClusterIdentity::load_or_mint(true, None).unwrap(),
        );
        let state = HealthState::new(spawn_live_hub(), Some(placement(1)), None, 1)
            .with_status(
                "node-a".into(),
                cluster,
                Arc::new(super::BrownoutStatus::default()),
                Arc::new(crate::reload::ConfigStamp::default()),
                Arc::new(std::sync::OnceLock::new()),
                None,
            )
            .with_cordon(flag.clone());
        assert_eq!(super::route(&state, "/readyz").await.0, 200);
        flag.store(true, std::sync::atomic::Ordering::Release);
        let (status, body, _) = super::route(&state, "/readyz").await;
        assert_eq!(status, 503);
        assert!(
            body.contains("\"reason\":\"cordoned-by-operator\""),
            "{body}"
        );
        // Still live: a cordoned node is not to be restarted.
        assert_eq!(super::route(&state, "/livez").await.0, 200);
        let (_, body, _) = super::route(&state, "/statusz").await;
        assert!(body.contains("\"cordon\":{\"active\":true}"), "{body}");
        flag.store(false, std::sync::atomic::Ordering::Release);
        assert_eq!(super::route(&state, "/readyz").await.0, 200);
    }

    #[tokio::test]
    async fn readyz_gates_on_min_members() {
        // A single-member mesh with min_members=1 is ready; raising the floor to 2
        // makes it not-ready until a peer is seen.
        let ready = HealthState::new(spawn_live_hub(), Some(placement(1)), None, 1);
        assert_eq!(super::route(&ready, "/readyz").await.0, 200);

        let waiting = HealthState::new(spawn_live_hub(), Some(placement(1)), None, 2);
        let (status, body, _) = super::route(&waiting, "/readyz").await;
        assert_eq!(status, 503);
        assert!(body.contains("\"ready\":false"));
        assert!(body.contains("\"members\":1"));

        let quorate = HealthState::new(spawn_live_hub(), Some(placement(2)), None, 2);
        assert_eq!(super::route(&quorate, "/readyz").await.0, 200);
    }

    #[tokio::test]
    async fn unknown_paths_are_404() {
        let state = HealthState::new(spawn_live_hub(), None, None, 1);
        assert_eq!(super::route(&state, "/").await.0, 404);
        // /metrics 404s when metrics are not enabled (no `with_metrics`).
        assert_eq!(super::route(&state, "/metrics").await.0, 404);
        // /statusz 404s until wired via with_status (ADR 0054).
        assert_eq!(super::route(&state, "/statusz").await.0, 404);
    }

    /// ADR 0054: `/statusz` reports the structured operator-facing state —
    /// Build a state with the re-found guard armed. `members` is this node's
    /// membership view size (1 = alone), `evidence` whether foreign-cluster gossip has
    /// been seen.
    fn guarded_state(
        members: usize,
        evidence: bool,
    ) -> (HealthState, Arc<std::sync::atomic::AtomicBool>) {
        let cluster = Arc::new(
            mqtt_cluster::cluster_identity::ClusterIdentity::load_or_mint(true, None).unwrap(),
        );
        let seen = Arc::new(std::sync::atomic::AtomicBool::new(evidence));
        let state = HealthState::new(spawn_live_hub(), Some(placement(members)), None, 1)
            .with_status(
                "node-a".into(),
                cluster,
                Arc::new(super::BrownoutStatus::default()),
                Arc::new(crate::reload::ConfigStamp::default()),
                Arc::new(std::sync::OnceLock::new()),
                None,
            )
            .with_refound_guard(seen.clone());
        (state, seen)
    }

    /// ADR 0076: once wired, `/statusz` carries the `store` block — the
    /// boot-probed barrier floor (or `probed:false` until the probe lands)
    /// and the durable writer's live group-commit shape.
    #[tokio::test]
    async fn statusz_reports_the_store_self_measurement() {
        let cluster = Arc::new(
            mqtt_cluster::cluster_identity::ClusterIdentity::load_or_mint(true, None).unwrap(),
        );
        let slot = Arc::new(crate::store_probe::ProbeSlot::default());
        let writer = Arc::new(mqtt_cluster::durable_plane::WriterStats::default());
        writer
            .batches
            .store(4, std::sync::atomic::Ordering::Relaxed);
        writer.ops.store(100, std::sync::atomic::Ordering::Relaxed);
        writer
            .commit_nanos
            .store(8_000_000, std::sync::atomic::Ordering::Relaxed);
        let state = HealthState::new(spawn_live_hub(), Some(placement(1)), None, 1)
            .with_status(
                "node-a".into(),
                cluster,
                Arc::new(super::BrownoutStatus::default()),
                Arc::new(crate::reload::ConfigStamp::default()),
                Arc::new(std::sync::OnceLock::new()),
                None,
            )
            .with_store_probe(slot.clone(), Some(writer));
        // Before the probe lands: the block exists and says so.
        let (_, body, _) = super::route(&state, "/statusz").await;
        assert!(body.contains("\"store\":{\"probed\":false"), "{body}");
        assert!(
            body.contains("\"mean_batch_x100\":2500"),
            "100 ops over 4 batches is a mean batch of 25.00: {body}"
        );
        // After: the floor pair and the probe time are reported.
        slot.set(crate::store_probe::BarrierProbe {
            single_per_sec: 2162,
            four_stream_per_sec: 8041,
            probed_epoch_secs: 1_755_000_000,
        });
        let (_, body, _) = super::route(&state, "/statusz").await;
        assert!(body.contains("\"barrier_floor\":2162"), "{body}");
        assert!(body.contains("\"barrier_floor_4stream\":8041"), "{body}");
    }

    /// A NON-DURABLE node alone must be healthy when it is *meant* to be alone.
    ///
    /// This is the single-node deployment: nothing to join, nothing to lose, and a
    /// readiness floor of 1. It must serve.
    #[tokio::test]
    async fn a_lone_single_node_is_healthy_without_durable() {
        // No durable plane => `lease_group_ready` is None and cannot gate; the floor is
        // the only check, and it is satisfied.
        let state = HealthState::new(spawn_live_hub(), Some(placement(1)), None, 1);
        let (status, _, _) = super::route(&state, "/readyz").await;
        assert_eq!(status, 200, "a single-node cluster must be healthy alone");
    }

    /// ...and a NON-DURABLE node that is short of its expected members must NOT be.
    ///
    /// With durable on, an unadmitted node is caught by `lease_group_ready`. With durable
    /// off there is no lease gate at all, and `member_count()` counts SELF — so an
    /// isolated node reports 1. The readiness floor is the only thing standing between
    /// "isolated" and "serving clients an empty store", which is why an armed ordinal 0
    /// now renders the joiner's majority floor instead of 1.
    #[tokio::test]
    async fn a_non_durable_node_below_its_member_floor_is_not_ready() {
        // Alone (member_count = 1) but expecting a majority of 3.
        let state = HealthState::new(spawn_live_hub(), Some(placement(1)), None, 2);
        let (status, _, _) = super::route(&state, "/readyz").await;
        assert_eq!(
            status, 503,
            "an isolated node must not serve when it expects company"
        );

        // With the majority present it serves again — the floor gates on membership, not
        // on being lonely forever.
        let state = HealthState::new(spawn_live_hub(), Some(placement(2)), None, 2);
        let (status, _, _) = super::route(&state, "/readyz").await;
        assert_eq!(status, 200, "a majority is enough to serve");
    }

    /// THE case the guard must never break: a genuine first bootstrap.
    ///
    /// pod-0 comes up alone, founds the cluster, and must reach Ready by itself — under
    /// `podManagementPolicy: OrderedReady` nothing else is created until it does, so a
    /// guard that refused readiness to a lone node would deadlock every fresh install.
    /// It is safe because being alone is not enough: foreign gossip must ALSO have
    /// arrived, and on a first boot nothing is alive to send any.
    #[tokio::test]
    async fn a_first_cold_start_is_ready_alone() {
        let (state, _) = guarded_state(1, false);
        let (status, _, _) = super::route(&state, "/readyz").await;
        assert_eq!(
            status, 200,
            "alone with no foreign gossip is a bootstrap, not a split brain"
        );
    }

    /// The divergent node — alone, because it rejects every datagram from the cluster
    /// that owns this address space — takes itself out of rotation rather than serve
    /// clients an empty session and retained store (issue #92 follow-up).
    #[tokio::test]
    async fn a_node_alone_beside_a_foreign_cluster_quarantines_itself() {
        let (state, _) = guarded_state(1, true);
        let (status, _, _) = super::route(&state, "/readyz").await;
        assert_eq!(status, 503, "the odd one out must refuse to serve");

        // And it must SAY so: a merely-`NotReady` node looks like one still starting,
        // whereas this one will not recover without operator action.
        let (status, body, _) = super::route(&state, "/statusz").await;
        assert_eq!(status, 200);
        assert!(
            body.contains("\"quarantine\":{\"active\":true"),
            "the quarantine must be visible in /statusz: {body}"
        );
        assert!(body.contains("refounded-beside-live-cluster"), "{body}");
    }

    /// The healthy majority sees exactly the same foreign gossip — from the divergent
    /// node — and must keep serving. Being alone is what separates the two, so a node
    /// with peers is never quarantined however much foreign gossip arrives.
    #[tokio::test]
    async fn the_healthy_majority_is_not_quarantined_by_foreign_gossip() {
        let (state, _) = guarded_state(3, true);
        let (status, _, _) = super::route(&state, "/readyz").await;
        assert_eq!(
            status, 200,
            "a node with peers is the cluster, not the odd one out"
        );
    }

    /// The verdict tracks membership LIVE rather than latching: a node that rejoins
    /// properly serves again with no operator action. (The divergent node cannot use
    /// this to escape — it rejects the very gossip that would grow its view.)
    #[tokio::test]
    async fn rejoining_the_cluster_clears_the_quarantine() {
        let (state, seen) = guarded_state(1, false);
        seen.store(true, std::sync::atomic::Ordering::Release);
        let (status, _, _) = super::route(&state, "/readyz").await;
        assert_eq!(status, 503, "alone + foreign gossip = quarantined");

        let (rejoined, _) = guarded_state(2, true);
        let (status, _, _) = super::route(&rejoined, "/readyz").await;
        assert_eq!(status, 200, "once it has a peer it is no longer alone");
    }

    /// ADR 0092 D1: `/statusz` names where the hub loop runs once it is started, and the
    /// core it is pinned to; before, there is no block.
    #[tokio::test]
    async fn statusz_names_where_the_hub_loop_runs() {
        let status = |state: HealthState| {
            let cluster = Arc::new(
                mqtt_cluster::cluster_identity::ClusterIdentity::load_or_mint(true, None).unwrap(),
            );
            state.with_status(
                "node-a".into(),
                cluster,
                Arc::new(super::BrownoutStatus::default()),
                Arc::new(crate::reload::ConfigStamp::default()),
                Arc::new(std::sync::OnceLock::new()),
                None,
            )
        };
        let metrics = Arc::new(mqtt_observability::metrics::Metrics::new("t"));
        let before = status(
            HealthState::new(spawn_live_hub(), Some(placement(1)), None, 1)
                .with_metrics(metrics.clone()),
        );
        let (_, body, _) = super::route(&before, "/statusz").await;
        assert!(!body.contains("\"hub\":"), "not started: no block: {body}");

        metrics.set_hub_thread(true, Some(3));
        let after = status(
            HealthState::new(spawn_live_hub(), Some(placement(1)), None, 1).with_metrics(metrics),
        );
        let (_, body, _) = super::route(&after, "/statusz").await;
        assert!(
            body.contains("\"hub\":{\"thread\":\"dedicated\",\"core\":3}"),
            "{body}"
        );
    }

    /// ADR 0084: once the rules are loaded, `/statusz` carries the running set's digest
    /// and counts — the cluster view compares the digest across nodes — and follows a
    /// reload. Before, there is no block.
    /// ADR 0089 D9: with write elision on, `/statusz` reports the window and what the
    /// held deliveries came to; with it off, there is no block.
    #[tokio::test]
    async fn statusz_reports_write_elision_when_it_is_on() {
        let status = |state: HealthState| {
            let cluster = Arc::new(
                mqtt_cluster::cluster_identity::ClusterIdentity::load_or_mint(true, None).unwrap(),
            );
            state.with_status(
                "node-a".into(),
                cluster,
                Arc::new(super::BrownoutStatus::default()),
                Arc::new(crate::reload::ConfigStamp::default()),
                Arc::new(std::sync::OnceLock::new()),
                None,
            )
        };
        let metrics = Arc::new(mqtt_observability::metrics::Metrics::new("t"));
        for _ in 0..3 {
            metrics.durable_elided(0.001);
        }
        metrics.durable_elision_fallback("timeout");
        metrics.durable_elision_backoff();
        metrics.durable_elision_behind();
        metrics.durable_elision_behind();

        let off = status(
            HealthState::new(spawn_live_hub(), Some(placement(1)), None, 1)
                .with_metrics(metrics.clone()),
        );
        let (_, body, _) = super::route(&off, "/statusz").await;
        assert!(!body.contains("write_elision"), "off: no block: {body}");

        let on = status(
            HealthState::new(spawn_live_hub(), Some(placement(1)), None, 1)
                .with_metrics(metrics)
                .with_write_elision_ms(50),
        );
        let (_, body, _) = super::route(&on, "/statusz").await;
        assert!(
            body.contains(
                "\"write_elision\":{\"window_ms\":50,\"elided\":3,\"written\":1,\
                 \"discharged_x100\":7500,\"backoffs\":1,\"behind\":2}"
            ),
            "{body}"
        );
    }

    #[tokio::test]
    async fn statusz_reports_the_running_rules() {
        let cluster = Arc::new(
            mqtt_cluster::cluster_identity::ClusterIdentity::load_or_mint(true, None).unwrap(),
        );
        let state = HealthState::new(spawn_live_hub(), Some(placement(1)), None, 1).with_status(
            "node-a".into(),
            cluster,
            Arc::new(super::BrownoutStatus::default()),
            Arc::new(crate::reload::ConfigStamp::default()),
            Arc::new(std::sync::OnceLock::new()),
            None,
        );
        let (_, body, _) = super::route(&state, "/statusz").await;
        assert!(
            !body.contains("\"rules\""),
            "no rules block before they load: {body}"
        );

        let parse = |text: &str| Arc::new(mqtt_rules::RuleSet::parse(text).unwrap().rules);
        let first = parse(
            "[rules.a]\nsql = 'SELECT * FROM \"t\"'\nactions = []\n\
             [rules.b]\nsql = 'SELECT * FROM \"t\"'\nactions = []\nenable = false\n",
        );
        let digest = first.digest().to_string();
        let (tx, rx) = tokio::sync::watch::channel(first);
        let _ = state
            .rules_slot()
            .set(crate::rules::Rules::new(rx, Arc::from("node-a"), None));
        let (_, body, _) = super::route(&state, "/statusz").await;
        assert!(
            body.contains(&format!(
                "\"rules\":{{\"digest\":\"{digest}\",\"rules\":2,\"enabled\":1}}"
            )),
            "{body}"
        );
        let next = parse("");
        let digest = next.digest().to_string();
        tx.send(next).unwrap();
        let (_, body, _) = super::route(&state, "/statusz").await;
        assert!(
            body.contains(&format!(
                "\"rules\":{{\"digest\":\"{digest}\",\"rules\":0,\"enabled\":0}}"
            )),
            "{body}"
        );
    }

    /// Issue #1049: the hub's quarantined sessions are named on `/statusz`, with
    /// their errors and the whole count, only while there are any — and readiness
    /// does not move (an incomplete or quarantined scan is not made not-ready).
    #[tokio::test]
    async fn statusz_names_the_quarantined_sessions() {
        let quarantine = Arc::new(super::SessionQuarantine::default());
        let state = HealthState::new(spawn_live_hub(), None, None, 1)
            .with_status(
                "node-a".into(),
                Arc::new(
                    mqtt_cluster::cluster_identity::ClusterIdentity::load_or_mint(true, None)
                        .unwrap(),
                ),
                Arc::new(super::BrownoutStatus::default()),
                Arc::new(crate::reload::ConfigStamp::default()),
                Arc::new(std::sync::OnceLock::new()),
                None,
            )
            .with_session_quarantine(quarantine.clone());
        let (_, body, _) = super::route(&state, "/statusz").await;
        assert!(
            !body.contains("session_quarantine"),
            "absent while empty: {body}"
        );

        quarantine.set(
            2,
            vec![("stuck \"one\"".into(), "no replication quorum".into())],
        );
        let (status, body, _) = super::route(&state, "/statusz").await;
        assert_eq!(status, 200);
        assert!(
            body.contains(
                "\"session_quarantine\":{\"count\":2,\"sessions\":[{\"client\":\"stuck \\\"one\\\"\",\
                 \"error\":\"no replication quorum\"}]}"
            ),
            "{body}"
        );
        assert!(
            body.contains("\"ready\":true"),
            "readiness unchanged: {body}"
        );
        serde_json::from_str::<serde_json::Value>(&body).expect("valid JSON");

        quarantine.set(0, Vec::new());
        let (_, body, _) = super::route(&state, "/statusz").await;
        assert!(
            !body.contains("session_quarantine"),
            "gone once lifted: {body}"
        );
    }

    /// `/statusz` names the default-limits column (ADR 0041 0041-T21a): a joiner is
    /// pending until it adopts the cluster id, shows the id's column as soon as it is
    /// known, and applies it once resolved; a node without the state reports none of it.
    #[tokio::test]
    async fn statusz_reports_the_limits_defaults_column_and_its_source() {
        use crate::limit_defaults::{Applied, Defaults, DefaultsState, Source};
        let joiner = Arc::new(
            mqtt_cluster::cluster_identity::ClusterIdentity::load_or_mint(false, None).unwrap(),
        );
        let defaults = Arc::new(DefaultsState::new(Applied::Pending));
        let build = |cluster: Arc<mqtt_cluster::cluster_identity::ClusterIdentity>| {
            HealthState::new(spawn_live_hub(), Some(placement(2)), None, 1).with_status(
                "node-b".into(),
                cluster,
                Arc::new(super::BrownoutStatus::default()),
                Arc::new(crate::reload::ConfigStamp::default()),
                Arc::new(std::sync::OnceLock::new()),
                None,
            )
        };
        let state = build(joiner.clone()).with_limit_defaults(defaults.clone());
        let (_, body, _) = super::route(&state, "/statusz").await;
        assert!(body.contains("\"limits_defaults\":\"pending\""), "{body}");
        assert!(!body.contains("limits_defaults_from"), "{body}");
        assert!(!body.contains("limits_defaults_cluster"), "{body}");

        assert!(joiner.adopt("0123456789abcdef-1.4"));
        let (_, body, _) = super::route(&state, "/statusz").await;
        assert!(
            body.contains("\"limits_defaults\":\"pending\"")
                && body.contains("\"limits_defaults_cluster\":\"1.4\""),
            "the record is known before this node applies it: {body}"
        );
        assert_eq!(
            defaults.resolve_on_adoption("0123456789abcdef-1.4"),
            Some(Applied::Known(Defaults::V1_4, Source::Cluster))
        );
        let (_, body, _) = super::route(&state, "/statusz").await;
        assert!(
            body.contains(
                "\"limits_defaults\":\"1.4\",\"limits_defaults_from\":\"cluster\",\
                 \"limits_defaults_cluster\":\"1.4\""
            ),
            "{body}"
        );
        serde_json::from_str::<serde_json::Value>(&body).expect("valid JSON");

        // A setting is reported as the source, beside the column the id records.
        let founder = Arc::new(
            mqtt_cluster::cluster_identity::ClusterIdentity::load_or_mint(true, None).unwrap(),
        );
        let state = build(founder).with_limit_defaults(Arc::new(DefaultsState::new(
            Applied::Known(Defaults::V1_4, Source::Setting),
        )));
        let (_, body, _) = super::route(&state, "/statusz").await;
        assert!(
            body.contains(
                "\"limits_defaults\":\"1.4\",\"limits_defaults_from\":\"setting\",\
                 \"limits_defaults_cluster\":\"1.3\""
            ),
            "{body}"
        );

        let (_, body, _) = super::route(&build(joiner), "/statusz").await;
        assert!(!body.contains("limits_defaults"), "{body}");
    }

    /// identity, membership view, brownout state (with a since-timestamp while
    /// active), and the peer protocol range — and always answers 200 (only
    /// `/readyz` carries readiness in its status code).
    #[tokio::test]
    async fn statusz_reports_identity_members_brownout_and_proto() {
        let brownout = Arc::new(super::BrownoutStatus::default());
        // A founder identity (no persistence): mints an id at construction.
        let cluster = Arc::new(
            mqtt_cluster::cluster_identity::ClusterIdentity::load_or_mint(true, None).unwrap(),
        );
        let cluster_id = cluster.get().expect("founder mints");
        let stamp = Arc::new(crate::reload::ConfigStamp::default());
        stamp.record(b"[node]\nid = \"node-a\"\n");
        let keys = Arc::new(std::sync::OnceLock::new());
        keys.set(vec!["aabbccddeeff0011".to_string()]).unwrap();
        let state = HealthState::new(spawn_live_hub(), Some(placement(2)), None, 1).with_status(
            "node-a".into(),
            cluster,
            brownout.clone(),
            stamp.clone(),
            keys,
            None,
        );

        let (status, body, _) = super::route(&state, "/statusz").await;
        assert_eq!(status, 200);
        assert!(body.contains("\"node_id\":\"node-a\""), "{body}");
        assert!(body.contains("\"founder\":true"), "{body}");
        assert!(
            body.contains(&format!("\"cluster_id\":\"{cluster_id}\"")),
            "{body}"
        );
        assert!(body.contains("\"members\":["), "{body}");
        assert!(body.contains("\"id\":\"peer-1\""), "{body}");
        // Replication health (issue #167): a cluster that has only ever had 2 members
        // wants 2 copies under R=3 (the factor is capped by the membership the node
        // knows it belongs to), holds them, and is not under-replicated; a lost member
        // is (statusz_reports_the_derived_write_floor_and_its_source). This placement
        // comes from `Placement::new`, i.e. an explicit `Fixed(1)` floor — so the
        // source reads `configured` (issue #239).
        assert!(
            body.contains(
                "\"replication\":{\"desired\":2,\"min_actual\":2,\
                 \"under_replicated\":false,\"write_floor\":1,\
                 \"write_floor_source\":\"configured\"}"
            ),
            "{body}"
        );
        assert!(body.contains("\"brownout\":{\"disk\":false}"), "{body}");
        // Rotation + convergence blocks (ADR 0054 T3).
        assert!(
            body.contains("\"keys\":{\"count\":1,\"fingerprints\":[\"aabbccddeeff0011\"]}"),
            "{body}"
        );
        let (sum, generation) = stamp.read();
        assert_eq!(generation, 1);
        assert!(
            body.contains(&format!(
                "\"config\":{{\"checksum\":\"{sum}\",\"generation\":1}}"
            )),
            "{body}"
        );
        assert!(
            body.contains(&format!(
                "\"proto\":{{\"min\":{},\"max\":{}}}",
                mqtt_cluster::peer::PROTO_MIN,
                mqtt_cluster::peer::PROTO_MAX
            )),
            "{body}"
        );

        // A brownout transition is visible as STATE, with its onset timestamp.
        brownout.set(true);
        let (status, body, _) = super::route(&state, "/statusz").await;
        assert_eq!(status, 200, "statusz reports state; it never turns 503");
        assert!(
            body.contains("\"brownout\":{\"disk\":true,\"since_unix\":"),
            "{body}"
        );
        brownout.set(false);
        let (_, body, _) = super::route(&state, "/statusz").await;
        assert!(body.contains("\"brownout\":{\"disk\":false}"), "{body}");
    }

    /// Issue #239: `/statusz` reports the RESOLVED write floor and where it came from,
    /// so an operator can tell "floor 1 because this node is alone" from "floor 1
    /// because someone disabled it" — and can see, on the degraded node itself, that
    /// `min_actual < write_floor` (durable writes are being refused).
    #[tokio::test]
    async fn statusz_reports_the_derived_write_floor_and_its_source() {
        use mqtt_cluster::placement::WriteFloor;
        use std::collections::BTreeSet;

        // Two live members of a three-member durable roster, default posture.
        let mut p = Placement::new(NodeId("self".into()), DEFAULT_REPLICAS)
            .with_write_floor(WriteFloor::Majority { declared: 1 });
        p.observe(
            &NodeId("peer-1".into()),
            mqtt_cluster::swim::MemberState::Alive,
            "peer-1:7000",
            None,
        );
        p.set_durable_roster(
            ["self", "peer-1", "peer-2"]
                .iter()
                .map(|i| NodeId((*i).to_string()))
                .collect::<BTreeSet<_>>(),
            0,
        );
        // `/statusz` only exists once the identity block is installed (ADR 0054).
        let state = HealthState::new(spawn_live_hub(), Some(Arc::new(RwLock::new(p))), None, 1)
            .with_status(
                "self".into(),
                Arc::new(
                    mqtt_cluster::cluster_identity::ClusterIdentity::load_or_mint(true, None)
                        .unwrap(),
                ),
                Arc::new(super::BrownoutStatus::default()),
                Arc::new(crate::reload::ConfigStamp::default()),
                Arc::new(std::sync::OnceLock::new()),
                None,
            );

        let (status, body, _) = super::route(&state, "/statusz").await;
        assert_eq!(status, 200);
        assert!(
            body.contains(
                "\"replication\":{\"desired\":3,\"min_actual\":2,\
                 \"under_replicated\":true,\"write_floor\":2,\
                 \"write_floor_source\":\"derived\"}"
            ),
            "{body}"
        );
    }

    /// Operator-supplied strings (node ids) are JSON-escaped in the body.
    #[test]
    fn json_escape_handles_quotes_backslashes_and_control_bytes() {
        assert_eq!(super::json_escape("plain-id"), "plain-id");
        assert_eq!(super::json_escape("a\"b\\c"), "a\\\"b\\\\c");
        assert_eq!(super::json_escape("nl\n"), "nl\\u000a");
    }

    #[tokio::test]
    async fn metrics_endpoint_serves_exposition_when_enabled() {
        let state = HealthState::new(spawn_live_hub(), None, None, 1)
            .with_metrics(Arc::new(mqtt_observability::metrics::Metrics::new("test")));
        let (status, body, content_type) = super::route(&state, "/metrics").await;
        assert_eq!(status, 200);
        assert!(
            body.contains("mqttd_build_info{version=\"test\"}"),
            "{body}"
        );
        assert!(content_type.contains("openmetrics-text"));
    }

    /// End to end over a real TCP socket: a GET to /livez returns a 200 with a JSON
    /// body — the hand-rolled HTTP path works against a real client.
    #[tokio::test]
    async fn serves_a_real_http_request_over_tcp() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = HealthState::new(spawn_live_hub(), Some(placement(1)), None, 1);
        tokio::spawn(super::serve(listener, state));

        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(b"GET /readyz HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .unwrap();
        let mut response = Vec::new();
        // Read to EOF (the server sends Connection: close).
        tokio::time::timeout(
            LIVE_TIMEOUT + Duration::from_secs(1),
            stream.read_to_end(&mut response),
        )
        .await
        .expect("response within timeout")
        .unwrap();
        let response = String::from_utf8(response).unwrap();
        assert!(response.starts_with("HTTP/1.1 200 OK"), "got: {response}");
        assert!(response.contains("\"status\":\"ok\""));
        assert!(response.contains("\"members\":1"));
    }

    /// The server consumes the FULL request head before responding (issue #364):
    /// responding after the request line alone and closing leaves the client's
    /// still-in-flight headers unread, which turns the close into a TCP RST that
    /// clobbers the buffered response — real Prometheus-family scrapers (whose
    /// header block lands in later segments over a real network) failed on every
    /// scrape with "connection reset by peer" while curl raced through.
    ///
    /// Asserted directly: with the request line sent but the head unterminated,
    /// the server must NOT have responded yet; once the header block and blank
    /// line arrive, the response comes back complete and the socket closes
    /// cleanly at EOF (readable to the end — an RST would error the read).
    #[tokio::test]
    async fn waits_for_the_full_request_head_before_responding() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = HealthState::new(spawn_live_hub(), Some(placement(1)), None, 1);
        tokio::spawn(super::serve(listener, state));

        let mut stream = TcpStream::connect(addr).await.unwrap();
        // Request line + one header, head NOT yet terminated.
        stream
            .write_all(b"GET /livez HTTP/1.1\r\nHost: x\r\n")
            .await
            .unwrap();
        let mut probe = [0u8; 1];
        let early = tokio::time::timeout(Duration::from_millis(300), stream.read(&mut probe)).await;
        assert!(
            early.is_err(),
            "server responded before the request head was complete"
        );

        // The rest of a Prometheus-scraper-shaped head, then the blank line.
        stream
            .write_all(
                b"User-Agent: prom-scraper/1.0\r\nAccept: text/plain\r\n\
                  Accept-Encoding: gzip\r\nX-Prometheus-Scrape-Timeout-Seconds: 2\r\n\r\n",
            )
            .await
            .unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(
            LIVE_TIMEOUT + Duration::from_secs(1),
            stream.read_to_end(&mut response),
        )
        .await
        .expect("response within timeout")
        .expect("clean EOF, not a reset");
        let response = String::from_utf8(response).unwrap();
        assert!(response.starts_with("HTTP/1.1 200 OK"), "got: {response}");
        assert!(response.contains("\"live\":true"));
    }
}
