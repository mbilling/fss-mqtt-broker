//! The MQTT broker server binary.
//!
//! Milestone: a clustered MQTT 3.1.1 broker — `QoS` 0/1/2 delivery, retained
//! messages, wills, keepalive — with transport security
//! (ADR 0002). Clients connect over TLS 1.3; peer links run mutual TLS against
//! a dedicated cluster CA; peers are discovered dynamically via SWIM gossip
//! (preferred) or configured statically. Auth/authz arrive in later milestones.
//!
//! Secure-by-default: no listener runs unless explicitly enabled, and every
//! plaintext option is loudly logged as insecure.
//!
//! Configuration (ADR 0046): every setting below is loaded in precedence order
//! **defaults < TOML file < `MQTTD_*` env var** (CLI flags on top) into a typed
//! `mqtt_config::Config` — the `MQTTD_*` variables are the env layer of that config, not
//! read directly here. The TOML file is named by `--config <path>` or `MQTTD_CONFIG`; with
//! neither, config is defaults + the env overlay (fully backward compatible). Each
//! `MQTTD_*` variable maps to exactly one config key (see `mqtt_config::ENV_VARS`).
//! `mqttd --check-config` (ADR 0046 T3) validates the effective config and exits without
//! binding any port — the GitOps/pre-rollout gate. `SIGHUP` (and the `MQTTD_CONFIG_WATCH`
//! filesystem watcher) reload the whole config file through the ADR 0032 validate-before-swap
//! path (ADR 0046 T4): a bad edit is rejected and the running config kept; live-swappable
//! settings (policy files, `allow_anonymous`, quotas) change without a restart; every other
//! change is logged + audited as requires-restart.
//! - `MQTTD_NODE_ID`        — this node's id (default `node-local`)
//! - `MQTTD_MAX_QUEUED_MESSAGES` — per-session offline-queue cap (default 100000)
//! - `MQTTD_QUEUE_OVERFLOW` — `drop-oldest` (default) or `reject-newest`
//! - `MQTTD_TOPIC_ALIAS_MAX` — Topic Alias Maximum advertised to v5 clients (ADR 0011;
//!   default 16, `0` disables inbound topic aliases)
//! - `MQTTD_RECEIVE_MAXIMUM` — Receive Maximum advertised to v5 clients (ADR 0012;
//!   default 256, floored at 1). A client exceeding it is sent DISCONNECT `0x93`.
//! - `MQTTD_AUTH_TIMEOUT` — per-round enhanced-auth reply timeout in seconds (ADR 0013;
//!   default 10, floored at 1)
//! - `MQTTD_DURABLE_SESSIONS` — the durable, consensus-backed session store
//!   (ADR 0006/0007), replicating persistent sessions across the peer mesh, is the
//!   **default** (ADR 0029). Opt out with `0`/`false`/`off`/`no` for the lightweight
//!   in-memory store. A node with no `MQTTD_SWIM_SEEDS` is the cluster founder that
//!   bootstraps the lease group (exactly one per cluster). Durable ON with no
//!   `MQTTD_DATA_DIR` **refuses to start** (issue #240) unless
//!   `MQTTD_ALLOW_EPHEMERAL_DURABILITY` is set — see below.
//! - `MQTTD_ALLOW_EPHEMERAL_DURABILITY` — any non-empty value opts in to **ephemeral
//!   durability** (issue #240): durable sessions ON with no data dir, the replicated
//!   state living only in MEMORY, so a correlated restart of a quorum loses
//!   acknowledged messages. Without it that combination is a hard startup error
//!   (and fails `--check-config` and a live reload) naming both remedies. For
//!   development and tests only; loudly **warned** on every start while active.
//! - `MQTTD_MIN_REPLICAS`    — the min-replicas write floor (issues #167, #239). Default
//!   `majority`: a placement group holding fewer than a majority of the members this node
//!   knows about — **capped at the replication factor** — REFUSES durable writes (QoS>=1
//!   acks withheld, retained mutations queue) rather than acking a durability promise it
//!   cannot keep. That is no floor at all while the node has never known a peer
//!   (single-node stays fully operational) and 2 copies once it knows it has peers, which
//!   the write quorum already requires. Because of the cap it stays 2 in wider topologies:
//!   on 5 or 7 nodes a group down to 2 copies still commits. An integer sets an absolute
//!   floor on the replica-set size instead; `1` disables the refusal and accepts
//!   single-copy acks. A floor above the replication factor is rejected at startup (and by
//!   `--check-config` and a live reload). With durable sessions off there is no floor.
//! - `MQTTD_DATA_DIR`        — directory for on-disk session persistence (ADR 0018).
//!   With durable on (the default) it makes the lease group and replicated log
//!   on-disk, so sessions survive a full-cluster restart (the recommended production
//!   setup); **unset with durable on is REFUSED at startup** (issue #240) unless
//!   `MQTTD_ALLOW_EPHEMERAL_DURABILITY` opts into the in-memory mode. With durable
//!   opted out, it stores single-node sessions in `<dir>/sessions.redb` (restart-safe,
//!   not replicated); unset is then plain in-memory, no opt-in needed.
//! - `MQTTD_FAILURE_DOMAIN`  — this node's own failure-domain label (ADR 0016 T5), e.g.
//!   `rack-a`. Advertised over the authenticated SWIM gossip payload so the cluster's
//!   failure-domain topology **self-assembles** (the bounded lease-voter set spreads across
//!   racks/zones without a static map). The preferred mechanism — each node sets only its own
//!   label. Unset → this node is unlabelled (its own singleton domain) unless a peer or the
//!   static map below supplies one. When the cluster-bus certificate **attests** a label
//!   (ADR 0016 T6, see `MQTTD_PEER_TLS_*`), the certificate is authoritative: this value
//!   must match it or peers reject this node's gossip, and it may be omitted entirely
//!   (the cert alone labels the node).
//! - `MQTTD_FAILURE_DOMAINS` — static failure-domain topology (ADR 0016 T4): `node-id=domain`
//!   pairs (e.g. `n1=rack-a,n2=rack-a,n3=rack-b`) so the bounded lease-voter set is spread
//!   across racks/zones and one domain's loss cannot take quorum. A cluster-uniform seed/
//!   fallback; gossip-advertised labels (`MQTTD_FAILURE_DOMAIN`) override it per node.
//!   Unset → no static spread (id-ordered voter selection unless labels are gossiped).
//! - `MQTTD_TLS_BIND`       — TLS client listener bind, e.g. `0.0.0.0:8883`
//!   (requires `MQTTD_TLS_CERT` + `MQTTD_TLS_KEY`, PEM paths)
//! - `MQTTD_TLS_CLIENT_CA`  — PEM CA bundle; when set, clients must present a
//!   certificate it issued (mTLS)
//! - `MQTTD_TLS_CRL`        — PEM certificate revocation list (requires
//!   `MQTTD_TLS_CLIENT_CA`); a client whose cert is listed is refused at the TLS
//!   handshake. Re-read on `SIGHUP`, so a published CRL applies without a restart
//! - `MQTTD_ACL_FILE`       — TOML topic-ACL policy (deny by default); without
//!   it authorization is not enforced and loudly logged
//! - `MQTTD_PLAINTEXT_BIND` — insecure client listener bind, e.g. `127.0.0.1:1883`
//! - `MQTTD_ALLOW_ANONYMOUS` — any non-empty value permits clients that present
//!   no credentials at all; default-off and loudly logged as insecure
//! - `MQTTD_PASSWORD_FILE`  — Argon2id `username:phc-hash` file (ADR 0004 step 6)
//! - `MQTTD_JWT_HS256_SECRET_FILE` / `MQTTD_JWT_RS256_PEM` — JWT verification key, read from a
//!   file (ADR 0046 T5 secret-by-reference); optional `MQTTD_JWT_ISSUER` / `MQTTD_JWT_AUDIENCE`
//! - `MQTTD_OIDC_ISSUER` — OIDC-mode token auth (ADR 0050): discovery + JWKS rotation from the
//!   issuer; requires `MQTTD_OIDC_AUDIENCE`; optional `MQTTD_OIDC_JWKS_REFRESH` (secs, 300),
//!   `MQTTD_OIDC_MAX_STALE` (secs, 86400 — fail-closed beyond), `MQTTD_OIDC_GROUPS_CLAIM`
//!   (`groups`), `MQTTD_OIDC_ALLOW_HTTP` (INSECURE, tests only). Mutually exclusive with the
//!   static `MQTTD_JWT_*` verifier; OIDC settings are read at startup (not hot-reloaded)
//! - `MQTTD_CONFIG_WATCH`   — opt-in filesystem auto-reload (ADR 0033): poll interval in
//!   seconds; when a configured policy file (ACL, password, JWT PEM, TLS cert/key/CA/CRL)
//!   changes on disk, reload through the same fail-safe routine as `SIGHUP` (no restart).
//!   Unset/`0` = disabled (signal-only, the default). For declarative/Kubernetes-ConfigMap use
//! - `MQTTD_PEER_BIND`      — inter-node listener bind, e.g. `127.0.0.1:7001`
//! - `MQTTD_PEER_ADVERTISE` — the peer-link address gossip advertises to other
//!   nodes (default: the `MQTTD_PEER_BIND` value). Set it when the address
//!   peers can dial differs from the bound one — NAT, container port mapping,
//!   or a fronting proxy/relay.
//! - `MQTTD_PEER_TLS_CA` / `MQTTD_PEER_TLS_CERT` / `MQTTD_PEER_TLS_KEY` —
//!   cluster-bus mTLS material (set all three); without them peer links are
//!   plaintext and loudly logged. A leaf whose SANs carry
//!   `URI:urn:fss:failure-domain:<label>` has its failure domain **CA-attested**
//!   (ADR 0016 T6): the label is authoritative on the gossip plane and a
//!   disagreeing self-claim is rejected.
//! - `MQTTD_PEER_TLS_CRL`   — PEM CRL for the **cluster bus** (ADR 0022 T7; requires the
//!   three above): signed gossip from a revoked certificate is dropped. The CRL must be
//!   signed by the cluster CA; it hot-reloads via SIGHUP / `MQTTD_CONFIG_WATCH` (ADR
//!   0032/0033), so publishing a new CRL evicts a compromised node without a restart.
//!   Expired/not-yet-valid certificates are rejected on the gossip plane regardless.
//! - `MQTTD_PEERS`          — comma-separated peer addresses to dial (static mesh)
//! - `MQTTD_SWIM_BIND`      — SWIM gossip UDP bind, e.g. `127.0.0.1:7946`
//!   (requires `MQTTD_PEER_BIND`; peer links are then established from
//!   membership, no `MQTTD_PEERS` needed)
//! - `MQTTD_SWIM_ADVERTISE` — gossip address this node claims as its own; default
//!   the bind. Set it when the dialable address differs from the bound one (NAT,
//!   port mapping) or the bind is `0.0.0.0` (issue #396)
//! - `MQTTD_SWIM_SEEDS`     — comma-separated SWIM addresses of existing members
//! - `MQTTD_SWIM_KEY`       — 64-hex-char cluster gossip key (ADR 0003), inline, e.g.
//!   from `openssl rand -hex 32`; without it (or `MQTTD_SWIM_KEY_FILE`) gossip is
//!   unauthenticated and loudly logged
//! - `MQTTD_SWIM_KEY_FILE`  — path to a file holding the 64-hex gossip key (ADR 0046 T5
//!   secret-by-reference); mutually exclusive with the inline `MQTTD_SWIM_KEY`
//! - `MQTTD_SWIM_KEY_ACCEPT` — comma-separated extra 64-hex keys that incoming
//!   gossip may also be sealed with (ADR 0003 zero-downtime rotation): datagrams
//!   are sealed with `MQTTD_SWIM_KEY` but opened with it *or* any of these. Rotate
//!   by staging the new key here cluster-wide, promoting it to `MQTTD_SWIM_KEY`,
//!   then dropping the old one. Requires `MQTTD_SWIM_KEY`.
//! - `MQTTD_SWIM_SIGNED`    — per-node gossip signatures (ADR 0022): `require`
//!   (sign + reject unsigned) or `off`. Defaults to `require` when both
//!   `MQTTD_SWIM_KEY` and the peer-TLS material are present, else `off`. `require`
//!   needs both; otherwise a startup error. Signs with the cluster-bus leaf key,
//!   verified against the CA. A signed node accepts only signed gossip — each
//!   posture is strict (no mixed-version coexistence).
//! - `MQTTD_SWIM_REPLAY`    — gossip anti-replay (ADR 0023): `require` (sequence +
//!   reject un-sequenced) or `off` (default). Needs `MQTTD_SWIM_SIGNED=require`
//!   (the sequence binds to the per-node signature) and `MQTTD_DATA_DIR` (a
//!   restart-safe, clock-free sequence counter persists in `<dir>/gossip-seq`).
//!   Otherwise a startup error. A sequenced node accepts only sequenced gossip.
//! - `MQTTD_HEALTH_BIND`    — HTTP health-probe bind for orchestrators, e.g.
//!   `0.0.0.0:8080`; serves `GET /livez` (hub responsive), `GET /readyz`
//!   (mesh + durable-store ready), and `GET /metrics` (Prometheus, ADR 0020).
//!   Unset = no health server.
//! - `MQTTD_METRICS_BIND`   — optional separate bind for `GET /metrics` (ADR 0020),
//!   to isolate the metrics scrape from the health probes. Plaintext, internal/ops
//!   network only — do not expose publicly.
//! - `MQTTD_OTLP_ENDPOINT`  — OTLP/HTTP base URL of an OpenTelemetry Collector (e.g.
//!   `http://collector:4318`); when set, the same metrics are pushed via OTLP in
//!   addition to the Prometheus endpoint (ADR 0020 T9). `/v1/metrics` is appended.
//! - `MQTTD_OTLP_INTERVAL`  — OTLP push interval in seconds (default 10).
//! - `MQTTD_READY_MIN_MEMBERS` — smallest mesh size `/readyz` accepts (default 1;
//!   raise it to hold a node out of rotation until it has joined its peers)
//! - `MQTTD_SHUTDOWN_GRACE` — seconds to drain live client connections after a
//!   `SIGTERM`/`SIGINT` before forcing shutdown (ADR 0019; default 30). `/readyz`
//!   flips to draining immediately so orchestrators stop routing new connections.
//!
//! Signals: `SIGTERM`/`SIGINT` begin the ADR 0019 graceful shutdown (a second one
//! forces immediate exit). **`SIGUSR1` begins a DECOMMISSION** (ADR 0043 P3): the
//! node first hands every durable key it holds to each group's post-departure
//! replica set and verifies the copies landed (progress on `/readyz` as
//! `decommission{pending,rounds,complete}`), and only then runs the graceful
//! leave — so a planned removal loses nothing, unlike pulling the plug. A
//! `SIGTERM` during the drain escalates to a plain shutdown (crash semantics).
//! **`SIGUSR2` takes an ONLINE BACKUP** (ADR 0062): an export of this node's readable
//! durable state into `[backup] dir`, from the live process — nothing is stopped, no
//! second store handle is opened. `mqttd --backup` is the front end for it. Its handler is
//! installed UNCONDITIONALLY at startup, whether or not a `[backup] dir` is configured: the
//! default disposition of `SIGUSR2` is *terminate*, so a node without the handler would be
//! killed — with crash semantics, no drain — by the signal the docs advertise. With no
//! destination configured the signal logs that fact and the broker keeps serving.
//!
//! Subcommands (each validates + exits, binding nothing): `--check-config [--config <path>]`
//! (ADR 0046 T3) validates the effective config; `--print-config [--config <path>]` (ADR 0081
//! T11) prints it as TOML with every secret fingerprinted; `--check-tls [--config <path>]`
//! (ADR 0081 T12) checks every configured certificate, key, CA bundle and CRL — loads, key
//! match, chain order, expiry, names — and exits non-zero on any failure;
//! **`--decommission [--pid <n>] [--timeout <secs>]`**
//! (ADR 0047 T4) sends `SIGUSR1` to the running broker (`--pid`, default 1 — the container
//! entrypoint) to begin the decommission drain and **blocks until it exits**, so a Kubernetes
//! `preStop` holds the pod open for the whole drain even though the distroless image has no shell.
//! **`--backup [--pid <n>] [--timeout <secs>]`** (ADR 0062) sends `SIGUSR2` to the running broker
//! and waits for a new export file to appear under the configured `[backup] dir`, so a cron job or
//! a `kubectl exec` can take a backup on an image with no shell.
//! **`--admin <verb> [args]`** (ADR 0081) calls a running broker's authenticated admin API
//! over mTLS and prints the answer; `mqttd --admin help` lists the verbs.

/// The process allocator (ADR 0079). The shipped binary is static musl, whose
/// `malloc` serializes concurrent allocation: with the tokio workers allocating
/// beside it, the durable writer's commit cost 13.4 µs per op on musl against
/// 3.9 µs on mimalloc (4 cores, the same commit). Binary only — the workspace's
/// libraries leave the choice to whoever links them.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use mqtt_auth::basic::BasicAuthenticator;
use mqtt_auth::{Authenticator, Authorizer};
use mqtt_cluster::placement::{self, Placement, WriteFloor};
use mqtt_cluster::swim::Swim;
use mqtt_cluster::swim_auth::SwimAuth;
use mqtt_cluster::{swim_driver, NodeId};
use mqtt_config::{Config, ConfigError, Jwt, MinReplicas, OwnershipDomain};
use mqtt_net::tls;
use mqtt_observability::{AuditLog, AuditSink};
use mqtt_storage::logged::ReplicatedSessionStore;
use mqtt_storage::persistent_log::PersistentLog;
use mqtt_storage::persistent_retained::PersistentRetainedStore;
use mqtt_storage::{MemorySessionStore, OverflowPolicy, QueueLimits, RetainedStore, SessionStore};
use mqttd::accept::accept_backoff;
use mqttd::{admission, cluster, config_watch, conn, hub, peer, reload};
use mqttd::{out, outln};
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::mpsc;
use tokio_rustls::TlsAcceptor;
use tracing::{debug, error, info, warn};

/// Why the broker could not start. Rust prints a `main` error with `Debug`, which
/// would escape a multi-line message (a rules file's parse error points at the line
/// and column it means) into one unreadable string; this prints the message as written.
struct StartupError(Box<dyn std::error::Error>);

impl<E: Into<Box<dyn std::error::Error>>> From<E> for StartupError {
    fn from(e: E) -> Self {
        Self(e.into())
    }
}

impl std::fmt::Debug for StartupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// The process entry: the runtime first — ADR 0093 D4's first arm is an option of the
/// runtime, so it cannot wait for the configuration — then the startup sequence on it.
fn main() -> Result<(), StartupError> {
    let runtime = build_runtime().map_err(|e| StartupError(Box::new(e)))?;
    runtime.block_on(serve())
}

/// Whether the runtime was built without tokio's LIFO slot, for the startup log.
static LIFO_SLOT_OFF: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether `MQTTD_HUB_LIFO_SLOT` asks for the runtime without tokio's LIFO slot (`off`,
/// `false`, `0` or `no`). Read from the environment, not the typed config, because the
/// runtime exists before the config is loaded, as `MQTTD_WORKERS` is; an experiment
/// (ADR 0093 D4).
fn hub_lifo_slot_off() -> bool {
    std::env::var("MQTTD_HUB_LIFO_SLOT").is_ok_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "off" | "false" | "0" | "no"
        )
    })
}

/// The runtime every task of the broker runs on: what `#[tokio::main]` built, with the
/// worker count of ADR 0092 Amendment 4 (the physical cores by default; see
/// [`runtime_workers`]), plus ADR 0093 D4's first arm. With `MQTTD_HUB_LIFO_SLOT=off` the runtime has no LIFO slot, so
/// a task woken from a worker is queued for any worker instead of running next on the
/// waker's — the slot is what let the prototype's two shards take turns on one worker,
/// and what makes the one loop's own wakes cheap; which outweighs which is the
/// measurement. The option is tokio's unstable API: it takes effect in a build with
/// `--cfg tokio_unstable` (the rig's) and is reported and ignored in any other.
fn build_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    builder.worker_threads(runtime_workers().0);
    if hub_lifo_slot_off() {
        #[cfg(tokio_unstable)]
        {
            builder.disable_lifo_slot();
            LIFO_SLOT_OFF.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        #[cfg(not(tokio_unstable))]
        eprintln!(
            "MQTTD_HUB_LIFO_SLOT=off: this build keeps tokio's LIFO slot (not built with \
             --cfg tokio_unstable); ignored"
        );
    }
    builder.build()
}

/// The runtime's worker count and where it came from (ADR 0092 Amendment 4):
/// `MQTTD_WORKERS`, else tokio's own `TOKIO_WORKER_THREADS` (the builder reads it only
/// when no count is set, so it is read here to keep working), else the physical cores,
/// else the available parallelism. Read from the environment, not the typed config,
/// because the runtime exists before the config is loaded. An unusable value is reported
/// on stderr (logging is not up yet) and ignored.
fn runtime_workers() -> (usize, &'static str) {
    let explicit = |var: &str, value: Option<String>| -> Option<usize> {
        let value = value?;
        match value.trim().parse::<usize>() {
            Ok(n) if n > 0 => Some(n),
            _ => {
                eprintln!("{var}={value:?} is not a positive count of worker threads; ignored");
                None
            }
        }
    };
    workers_from(
        explicit("MQTTD_WORKERS", std::env::var("MQTTD_WORKERS").ok()),
        explicit(
            "TOKIO_WORKER_THREADS",
            std::env::var("TOKIO_WORKER_THREADS").ok(),
        ),
        physical_cores(),
        std::thread::available_parallelism().map_or(1, std::num::NonZero::get),
    )
}

/// [`runtime_workers`]'s choice, from its inputs: an explicit count wins as given; the
/// physical cores are clamped to the available parallelism (a container's CPU quota
/// counts, its host's cores do not).
fn workers_from(
    explicit: Option<usize>,
    tokio_env: Option<usize>,
    physical: Option<usize>,
    available: usize,
) -> (usize, &'static str) {
    if let Some(n) = explicit {
        return (n, "MQTTD_WORKERS");
    }
    if let Some(n) = tokio_env {
        return (n, "TOKIO_WORKER_THREADS");
    }
    match physical {
        Some(cores) => (cores.min(available).max(1), "the physical cores"),
        None => (available.max(1), "the available parallelism"),
    }
}

/// This machine's physical cores on Linux: the distinct (package, core) pairs of the
/// online CPUs, from sysfs. `None` elsewhere, or when sysfs says nothing.
fn physical_cores() -> Option<usize> {
    physical_cores_in(std::path::Path::new("/sys/devices/system/cpu"))
}

/// [`physical_cores`] under `root`, which has sysfs's `online` list and each CPU's
/// `topology/{physical_package_id,core_id}`.
fn physical_cores_in(root: &std::path::Path) -> Option<usize> {
    let online = std::fs::read_to_string(root.join("online")).ok()?;
    let mut pairs = std::collections::HashSet::new();
    for cpu in cpu_list(online.trim()) {
        let read = |name: &str| -> Option<u32> {
            std::fs::read_to_string(root.join(format!("cpu{cpu}/topology/{name}")))
                .ok()?
                .trim()
                .parse()
                .ok()
        };
        if let (Some(package), Some(core)) = (read("physical_package_id"), read("core_id")) {
            pairs.insert((package, core));
        }
    }
    (!pairs.is_empty()).then_some(pairs.len())
}

/// The CPUs a sysfs list names: `0-3,8,10-11` is 0, 1, 2, 3, 8, 10, 11. Malformed
/// pieces are skipped.
fn cpu_list(spec: &str) -> Vec<usize> {
    spec.split(',')
        .filter(|piece| !piece.trim().is_empty())
        .flat_map(|piece| {
            let piece = piece.trim();
            match piece.split_once('-') {
                Some((lo, hi)) => match (lo.parse::<usize>(), hi.parse::<usize>()) {
                    (Ok(lo), Ok(hi)) if lo <= hi => (lo..=hi).collect::<Vec<_>>(),
                    _ => Vec::new(),
                },
                None => piece.parse::<usize>().ok().into_iter().collect(),
            }
        })
        .collect()
}

// Startup is a linear wiring sequence; splitting it would only scatter the order it
// documents.
#[allow(clippy::too_many_lines)]
async fn serve() -> Result<(), StartupError> {
    // Validate the entire invocation before even help/version dispatch. A typo,
    // stray value or misplaced option must never start a broker or signal one.
    reject_invalid_cli();
    // Process-default crypto provider (aws-lc-rs, ADR 0053): reqwest's rustls-no-provider
    // build (the OIDC JWKS fetcher, ADR 0050) resolves its TLS provider from here. With a
    // single provider compiled into the build this is belt-and-braces determinism — no
    // binary or test can silently resolve a different stack.
    let _ = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider().install_default();
    // `--admin <verb>` (ADR 0081 §3): a client of a running broker's admin API. First, so
    // `--admin … --help` is the admin help, and before logging: its output is the answer.
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Some(rest) = args.strip_prefix(&["--admin".to_string()]) {
        std::process::exit(mqttd::admin::cli::run(rest).await);
    }
    // The filter is reloadable (ADR 0081 T9): the admin API can raise it for a while and it
    // falls back to this one — `RUST_LOG`, or `info`.
    mqttd::log_filter::init(
        &std::env::var("RUST_LOG")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "info".to_string()),
    );
    if LIFO_SLOT_OFF.load(std::sync::atomic::Ordering::Relaxed) {
        info!(
            "the runtime runs without tokio's LIFO slot (MQTTD_HUB_LIFO_SLOT=off, ADR 0093 \
             D4): a task woken from a worker is queued for any worker"
        );
    }

    // `--version` / `-V` and `--help` / `-h`: local, print-and-exit, before any subcommand
    // or config work (#169). `--version` in particular MUST exist — an operator typing it
    // expecting a version once silently BOOTED A BROKER, because unrecognised flags fell
    // through to startup (the complete-invocation check above closes that).
    if std::env::args()
        .skip(1)
        .any(|a| a == "--version" || a == "-V")
    {
        outln!("mqttd {}", env!("CARGO_PKG_VERSION"));
        std::process::exit(0);
    }
    if std::env::args().skip(1).any(|a| a == "--help" || a == "-h") {
        print_usage();
        std::process::exit(0);
    }

    // ADR 0046 T3: `--check-config` validates the config the broker would boot with and exits,
    // without binding a port or starting the hub — the GitOps/pre-rollout gate. Handled here,
    // before any resource is acquired.
    if std::env::args().skip(1).any(|a| a == "--check-config") {
        check_config();
    }
    // ADR 0081 T11/T12: offline like `--check-config` — print the effective config with
    // secrets fingerprinted, or check every configured TLS material set, and exit.
    if std::env::args().skip(1).any(|a| a == "--print-config") {
        print_config();
    }
    if std::env::args().skip(1).any(|a| a == "--check-tls") {
        check_tls();
    }
    // ADR 0083: validate a rules file, or run one rule statement against a simulated
    // message — offline, nothing bound.
    if std::env::args().skip(1).any(|a| a == "--check-rules") {
        check_rules_cli();
    }
    if std::env::args().skip(1).any(|a| a == "--rule-test") {
        rule_test_cli();
    }

    // `--hash-password [<username>]` prints an Argon2id password-file line and exits.
    // Before the broker configures anything: it is a local text utility, not a server mode.
    if std::env::args().skip(1).any(|a| a == "--hash-password") {
        hash_password_cli();
    }

    // `--probe [/readyz|/livez]` asks the RUNNING broker's health endpoint and exits with
    // its verdict — the health check for orchestrators that run a command (Compose,
    // Podman, systemd) rather than performing the HTTP GET themselves, on an image with
    // no shell and no curl.
    if std::env::args().skip(1).any(|a| a == "--probe") {
        probe_health().await;
    }

    // ADR 0047 T4: `--decommission` sends SIGUSR1 to the running broker (PID 1 in a distroless
    // container, which has no shell/`kill`) and waits for the drain + graceful shutdown to
    // complete — the Kubernetes `preStop` hook. Handled here so it never touches the network.
    if std::env::args().skip(1).any(|a| a == "--decommission") {
        run_decommission();
    }

    // ADR 0062: `--backup` sends SIGUSR2 to the running broker and waits for a new export
    // file to appear. A NEW process signalling the old one — never a second reader of the
    // stores, which redb's exclusive flock makes impossible anyway.
    if std::env::args().skip(1).any(|a| a == "--backup") {
        run_backup();
    }

    // ADR 0046 T2: assemble the effective configuration in precedence order —
    // defaults < TOML file < `MQTTD_*` env. The file path comes from `--config <path>` or
    // `MQTTD_CONFIG` (the flag wins); with neither, the config is defaults + the env overlay,
    // fully backward-compatible with the env-only deployments that predate file config. CLI
    // flags are ADR 0046's top layer; today `--config` is the only one, so env is the highest
    // value layer. Every `MQTTD_*` setting below is now read from this typed `Config`, never
    // from `std::env` directly — the env surface is mapped once, in `mqtt_config`.
    let config = Arc::new(load_config()?);
    let node_id = NodeId(config.node.id.clone());
    info!(
        version = env!("CARGO_PKG_VERSION"),
        node = %node_id.0,
        crypto = mqtt_net::tls::crypto_module(),
        "starting mqttd"
    );
    {
        // Logged here, after every print-and-exit verb above has had its turn: the
        // runtime is built before them, but `--version` and `--help` are answered by
        // their output alone, with no line of the broker's beside it (ADR 0092
        // Amendment 4).
        let (workers, why) = runtime_workers();
        info!(
            workers,
            "runtime: {workers} worker threads ({why}; ADR 0092 Amendment 4)"
        );
    }
    log_effective_config(&config);

    // ADR 0046 T4: the running config, shared with the policy reload closures so a `SIGHUP` /
    // watch re-load of the file reaches them (a changed ACL path, a changed quota) through the
    // ADR 0032 validate-before-swap path. The one-time startup wiring below reads the immutable
    // `config` snapshot (those settings are requires-restart); only the reload path reads `live`.
    let live_config = Arc::new(RwLock::new((*config).clone()));

    // Server-wide MQTT 5 wire limits (ADR 0011/0012/0013), configurable via env, set once
    // before any connection is served.
    let wire_limits = wire_limits_from_config(&config)?;
    // The same ceiling governs the transport frame reader (ADR 0041 T4): the
    // advertised Maximum Packet Size and the enforced cap cannot drift apart.
    mqtt_net::set_max_packet_bytes(wire_limits.max_packet_size as usize);
    conn::set_wire_limits(wire_limits);

    // Session-placement ring (ADR 0005), kept in step with SWIM membership and
    // read by the hub to identify each persistent session's owner node.
    let write_floor = resolve_write_floor(&config)?;
    let placement = Arc::new(RwLock::new(
        Placement::new(node_id.clone(), placement::DEFAULT_REPLICAS)
            // This node's own failure-domain label (ADR 0016 T5), so placement reports it
            // in the topology map without waiting for gossip to round-trip.
            .with_local_domain(config.node.failure_domain.clone())
            .with_write_floor(write_floor),
    ));

    // The backup task stamps the membership it can see into every export header, so the
    // import's coverage check can refuse a union that is missing a node (ADR 0062).
    let placement_for_backup = placement.clone();

    // Graceful-shutdown plumbing (ADR 0019): a cancellation token that stops the accept
    // loops and drains live connections, and a tracker that lets us wait for them.
    let shutdown = tokio_util::sync::CancellationToken::new();
    let connections = tokio_util::task::TaskTracker::new();
    // When this broker started, as the rule statistics report it (ADR 0084).
    let started_at = std::time::SystemTime::now();

    // Metrics (ADR 0020), built once and shared (Arc) into the hub (publish/deliver
    // counts), the connections, the listeners, the gossip driver, and the health server's
    // /metrics endpoint. With MQTTD_OTLP_ENDPOINT set, the same measurements are also
    // pushed via OTLP/HTTP (ADR 0020 T9); otherwise it is the Prometheus endpoint only.
    let version = env!("CARGO_PKG_VERSION");
    let metrics = Arc::new(
        if let Some(endpoint) = &config.observability.otlp_endpoint {
            let interval = Duration::from_secs(config.observability.otlp_interval_secs);
            // node_id becomes service.instance.id so each cluster node's OTLP series are
            // distinct at the backend (otherwise all nodes collide into one series).
            let m = mqtt_observability::metrics::Metrics::with_otlp(
                version, endpoint, interval, &node_id.0,
            )?;
            info!(%endpoint, interval_s = interval.as_secs(), "OTLP/HTTP metric export enabled");
            m
        } else {
            mqtt_observability::metrics::Metrics::new(version)
        },
    );
    // ADR 0068 runtime visibility: the metric half (the startup banner and
    // /statusz are the other two).
    metrics.set_crypto_module(mqtt_net::tls::crypto_module());
    // Durable-path stage timings recorded inside mqtt-cluster, which cannot depend on
    // the metrics crate: route them into mqttd_durable_stage_seconds.
    {
        let metrics = Arc::clone(&metrics);
        mqtt_cluster::stage_timing::set_sink(move |stage, elapsed| {
            metrics.observe_durable_stage(stage.label(), elapsed.as_secs_f64());
        });
    }
    // Async-runtime scheduling delay (#662): mqttd_runtime_wake_seconds{probe}.
    mqttd::runtime_probe::spawn(Arc::clone(&metrics));

    // Build and spawn the routing hub with its session store (durable opt-in, or
    // the bounded in-memory default). The store is shared with connections for the
    // QoS-2 dedup window (ADR 0007 §5).
    // Shared operator-state snapshots (ADR 0054): the hub flips brownout, the store
    // watcher fills sizes, /statusz reads both.
    let brownout_status = Arc::new(mqttd::health::BrownoutStatus::default());
    // The hub's quarantined sessions (issue #1049), named on /statusz.
    let session_quarantine = Arc::new(mqttd::health::SessionQuarantine::default());
    // Ingress credit for client publishes (ADR 0082 T3), shared by every connection
    // (which acquires it) and the hub (which releases it and exports its gauges).
    let ingress = ingress_from_config(&config);
    let store_snapshot = Arc::new(mqttd::store_watch::StoreSnapshot::default());
    // Online backup + restore state (ADR 0062), shared with /statusz and /readyz.
    let backup_status = Arc::new(mqttd::backup::BackupStatus::default());
    // SIGUSR2 — the online-backup trigger — is installed HERE, unconditionally and before
    // anything can send one, because installing the stream is what overrides the signal's
    // default disposition, and that default is TERMINATE. Installed inside the backup task
    // (which only exists when `[backup] dir` is set) it left every default-configured node
    // one `kill -USR2` away from a crash-semantics death. See `backup::install_on_demand_signal`.
    let backup_demand = mqttd::backup::install_on_demand_signal();
    // A restore is only ever into a FRESH node — or into the node it already restored, which
    // must boot normally rather than refuse. Decided HERE, before any store is opened, so
    // the check is local and race-free (a peer's already-imported keys would make a "the
    // store is empty" query fail on the next node of a cluster restore).
    let mut restore_from = config.backup.restore_from.clone();
    if let Some(from) = &config.backup.restore_from {
        let Some(dir) = &config.node.data_dir else {
            return Err(
                "backup.restore_from requires node.data_dir: there is nothing durable \
                        to restore into without one"
                    .into(),
            );
        };
        match mqttd::backup::restore_disposition(std::path::Path::new(dir), from)? {
            mqttd::backup::RestoreDisposition::Proceed => {}
            mqttd::backup::RestoreDisposition::AlreadyRestored(stamp) => {
                // The ordinary restart of an already-restored node. The setting is part of
                // the pod spec / unit file and does not go away after the restore, so this
                // path is every reschedule, OOM kill and rolling upgrade of a recovered
                // cluster — it must be a normal start, not a refusal.
                info!(
                    restored_from = %stamp.restored_from,
                    restored_at = %stamp.restored_at,
                    files = stamp.files.len(),
                    set_sha256 = %stamp.set_sha256,
                    partial = stamp.partial,
                    forfeited_nodes = ?stamp.forfeited_nodes,
                    "this data dir already holds a COMPLETED restore of this set (ADR 0062): \
                     backup.restore_from is INERT this boot and the node starts normally. \
                     Restoring a different set into this node would be a merge and is refused \
                     — use a fresh volume for that"
                );
                backup_status.set_restore(
                    2,
                    Some(format!(
                        "completed {} from {} ({} files, set {}); this boot imported nothing",
                        stamp.restored_at,
                        stamp.restored_from,
                        stamp.files.len(),
                        stamp.set_sha256
                    )),
                );
                metrics.set_restore_state(2);
                restore_from = None;
            }
            mqttd::backup::RestoreDisposition::AlreadyRestoredUnreadable(why) => {
                warn!(
                    detail = %why,
                    "this data dir holds a {} stamp that cannot be read; treating it as a \
                     COMPLETED restore (a stamp only exists once an import finished) and \
                     starting normally without importing anything",
                    mqttd::backup::RESTORED_STAMP
                );
                backup_status.set_restore(
                    2,
                    Some(
                        "completed earlier (unreadable stamp); this boot imported nothing"
                            .to_string(),
                    ),
                );
                metrics.set_restore_state(2);
                restore_from = None;
            }
        }
    }
    // Cluster identity (ADR 0054 T2): the founder (seedless) mints it, joiners adopt
    // it over gossip, and gossip from a separately-founded cluster is dropped —
    // split-brain becomes detectable (compare /statusz across nodes) AND contained.
    let cluster_identity = Arc::new(
        mqtt_cluster::cluster_identity::ClusterIdentity::load_or_mint(
            config.cluster.swim.seeds.is_empty(),
            config
                .node
                .data_dir
                .as_ref()
                .map(|d| std::path::Path::new(d).join("cluster-id")),
        )
        // Flattened to its message so the operator gets the same one-line shape as every
        // other startup refusal. Boxing the `io::Error` itself renders as
        // `Custom { kind: NotFound, error: "…" }`, which buries the path it now carries.
        .map_err(|e| e.to_string())?,
    );
    // Evidence for the re-found self-quarantine (issue #92 follow-up): set the first
    // time the gossip driver drops a datagram from a FOREIGN cluster. Created here
    // because health starts long before the gossip plane, and both need the handle.
    //
    // Cluster-configured is the same predicate the hub is told (peer/gossip networking
    // is set up), hoisted so readiness can be armed before the cluster plane exists.
    let cluster_configured = config.cluster.peer_bind.is_some()
        || !config.cluster.peers.is_empty()
        || config.cluster.swim.bind.is_some()
        || !config.cluster.swim.seeds.is_empty();
    let foreign_cluster_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // SWIM isolation flag (issue #368): written by the gossip driver while this
    // node's own probes go unanswered; read by /statusz and the swim_isolated gauge.
    let swim_isolated = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // Config stamp (ADR 0054 T3): checksum + generation of the applied config,
    // recorded at startup and on every successful reload.
    let config_stamp = Arc::new(mqttd::reload::ConfigStamp::default());
    {
        let bytes = config_path()
            .ok()
            .flatten()
            .and_then(|p| std::fs::read(p).ok())
            .unwrap_or_default();
        config_stamp.record(&bytes);
        let (sum, _) = config_stamp.read();
        metrics.set_config_info(&sum);
    }
    // SWIM key-rotation posture (ADR 0054 T3): filled by start_swim once auth is built.
    let swim_key_fps = Arc::new(std::sync::OnceLock::new());
    metrics.set_peer_proto(mqtt_cluster::peer::PROTO_MIN, mqtt_cluster::peer::PROTO_MAX);
    metrics.set_founder(cluster_identity.founder());
    if cluster_identity.minted() {
        // A founding event. Expected exactly once, on a brand-new cluster's first
        // boot; any later founding (a founder restarted over a lost data dir) is
        // the split-brain alarm the foundings counter exists for.
        metrics.founding();
        info!(
            cluster_id = cluster_identity.get().as_deref().unwrap_or(""),
            "founded a NEW cluster identity (ADR 0054)"
        );
    }
    // Export cluster_info{cluster_id} once the identity is known (immediately for
    // the founder; after gossip adoption for a joiner).
    {
        let (m, id) = (metrics.clone(), cluster_identity.clone());
        tokio::spawn(async move {
            loop {
                if let Some(v) = id.get() {
                    m.set_cluster_info(&v);
                    return;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }
    let (hub_tx, store, retained_store, durable_plane, lease_driver) = start_hub(
        &config,
        &node_id,
        &placement,
        &metrics,
        &brownout_status,
        &session_quarantine,
        &ingress,
    )
    .await?;

    // ADR 0076 T1: the broker measures its OWN volume once, shortly after
    // start (never contending with recovery), and publishes the result — the
    // barrier floor every durable figure should be read against, without a
    // bench rig. Durable nodes only: an in-memory node has no volume to probe.
    let store_probe_slot = Arc::new(mqttd::store_probe::ProbeSlot::default());
    if durable_plane.is_some() {
        if let Some(dir) = config.node.data_dir.clone() {
            let slot = store_probe_slot.clone();
            let m = metrics.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(2)).await;
                let probed = tokio::task::spawn_blocking(move || {
                    mqttd::store_probe::measure(std::path::Path::new(&dir), 48)
                })
                .await;
                match probed {
                    Ok(Ok(p)) => {
                        info!(
                            barriers_per_sec = p.single_per_sec,
                            four_stream_per_sec = p.four_stream_per_sec,
                            "data-dir volume probed (ADR 0076): durable throughput \
                             should be read against this floor"
                        );
                        m.set_store_barrier_probe(p.single_per_sec, p.four_stream_per_sec);
                        slot.set(p);
                    }
                    Ok(Err(e)) => warn!(error = %e, "data-dir barrier probe failed; \
                         store metrics stay unprobed"),
                    Err(e) => warn!(error = %e, "data-dir barrier probe task failed"),
                }
            });
        }
    }

    // ADR 0076 T2 (amended): the same volume, asked the SHARDING question —
    // would splitting the store into K files pay on this device? Throughput
    // scales P(K)/K, so it pays only where the device serves K nearly
    // independent queues. Measured here and reported; never acted on. The
    // curve costs a few hundred fsyncs once, after the barrier probe.
    let shard_advice = Arc::new(std::sync::OnceLock::<usize>::new());
    if durable_plane.is_some() {
        if let Some(dir) = config.node.data_dir.clone() {
            let advice = shard_advice.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(4)).await;
                let curve = tokio::task::spawn_blocking(move || {
                    mqttd::store_probe::parallel_barrier_curve(std::path::Path::new(&dir), 32)
                })
                .await;
                match curve {
                    Ok(Ok(curve)) => {
                        let pays = mqttd::store_probe::sharding_would_pay(&curve);
                        info!(
                            curve = ?curve, sharding_would_pay = ?pays,
                            "data-dir parallel-barrier curve (ADR 0076 T2): sharding the \
                             store into K files divides the group-commit batch by K and \
                             multiplies the barrier rate by only P(K), so it pays only \
                             where P(K) ~ K"
                        );
                        if let Some(k) = pays {
                            let _ = advice.set(k);
                        }
                    }
                    Ok(Err(e)) => warn!(error = %e, "parallel-barrier curve failed"),
                    Err(e) => warn!(error = %e, "parallel-barrier curve task failed"),
                }
            });
        }
    }

    // ADR 0071: poll the durable-write serializer's counters into Prometheus.
    // Counters are inc'd by delta so the exposed series stay true counters.
    if let Some(plane) = &durable_plane {
        let stats = plane.writer_stats();
        let m = metrics.clone();
        let shards = plane.shard_count();
        let advice_slot = shard_advice.clone();
        tokio::spawn(async move {
            use std::sync::atomic::Ordering::Relaxed;
            let (mut seen_batches, mut seen_ops, mut seen_micros) = (0u64, 0u64, 0u64);
            let mut advised = false;
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let batches = stats.batches.load(Relaxed);
                let ops = stats.ops.load(Relaxed);
                let micros = stats.commit_nanos.load(Relaxed) / 1_000;
                m.durable_writer_progress(
                    batches - seen_batches,
                    ops - seen_ops,
                    stats.max_batch.load(Relaxed),
                    micros - seen_micros,
                );
                (seen_batches, seen_ops, seen_micros) = (batches, ops, micros);
                // The shard ADVISOR (ADR 0076 T2, amended). The layout is never
                // changed under a running node — a reshard moves committed
                // data — so the broker only ever SAYS what its own measurement
                // found. And it says it rarely: the boot curve has to show this
                // device serving K nearly-independent queues (P(K) ~ K) before
                // splitting the group-commit batch K ways could pay at all.
                // On every volume measured so far it does not, which is why the
                // store is one file and this gauge stays 0.
                let advice = advice_slot.get().copied().filter(|k| *k > shards);
                m.set_store_shards(shards, advice);
                if let Some(suggested) = advice {
                    if !advised {
                        advised = true;
                        tracing::warn!(
                            committed = shards,
                            suggested,
                            "this volume serves parallel fsync streams nearly \
                             independently (P(K) ~ K), so a {suggested}-shard replica \
                             store could out-run the single file here — unusual, and \
                             worth your own A/B before believing it. The layout is NOT \
                             changed automatically: to take it, bring up a node on a \
                             FRESH data dir with MQTTD_STORE_SHARDS={suggested} and let \
                             it re-replicate (ADR 0076 T2)"
                        );
                    }
                }
            }
        });
    }

    // Health endpoints for orchestrators (opt-in via MQTTD_HEALTH_BIND), serving
    // /livez (hub responsive) and /readyz (mesh + durable-store ready). Keep a plane
    // handle to stop openraft cleanly on shutdown.
    let plane_for_shutdown = durable_plane.clone();
    let startup_complete = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // Cordon (ADR 0081 T8): set by the admin API; the admission gate refuses new
    // connections and /readyz reports not-ready while it is set.
    let cordon = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (draining, decommission_slot, health_state) = start_health(
        &config,
        &hub_tx,
        &placement,
        durable_plane.clone(),
        metrics.clone(),
        &node_id,
        &cluster_identity,
        &brownout_status,
        &session_quarantine,
        &store_snapshot,
        &config_stamp,
        &swim_key_fps,
        &backup_status,
        &startup_complete,
        // Arm the guard only for a cluster node that has not opted out.
        (cluster_configured && config.cluster.refound_guard).then(|| foreign_cluster_seen.clone()),
        cluster_configured.then(|| swim_isolated.clone()),
        store_probe_slot.clone(),
        durable_plane
            .as_ref()
            .map(mqtt_cluster::durable_plane::DurablePlane::writer_stats),
        durable_plane
            .as_ref()
            .map(mqtt_cluster::durable_plane::DurablePlane::shard_count),
        cordon.clone(),
    )
    .await?;

    // Cluster-bus mTLS context (ADR 0002): one CA + node cert pair secures both
    // the accepting and dialing side of every peer link.
    let peer_tls_parts = peer_tls_from_config(&config)?;
    let (peer_tls, peer_tls_reload) = match peer_tls_parts {
        Some((tls, reload_parts)) => (Some(tls), Some(reload_parts)),
        None => (None, None),
    };

    // Client policy (ADR 0004 auth/authz/audit + ADR 0005 session relocation),
    // built before the peer listener so the latter can serve sessions relocated
    // here by other nodes. The same policy serves the client listeners below.
    let proxy = conn::ProxyContext {
        node: node_id.clone(),
        placement: placement.clone(),
        connector: peer_tls.as_ref().map(|t| t.connector.clone()),
        cluster_crl: peer_tls.as_ref().map(|t| t.gossip_crl.clone()),
        own_cert_end: peer_tls.as_ref().map(|t| t.own_cert_end.clone()),
        durable: durable_plane.is_some(),
    };
    let (policy, mut reloader, trace_rx) = client_policy(
        &live_config,
        &node_id,
        Some(proxy),
        store.clone(),
        shutdown.clone(),
        metrics.clone(),
        ingress.clone(),
    )?;
    let audit_for_shutdown = policy.audit.clone();
    let audit_for_admin = policy.audit.clone();
    let admin_authz = policy.authz.clone();
    let admin_rules = policy.rules.clone();
    let admin_sessions = mqttd::admin::sessions::SessionAccess {
        hub: hub_tx.clone(),
        store: store.clone(),
        placement: Some(placement_for_backup.clone()),
    };
    reloader.attach_config_stamp(config_stamp.clone());
    // Every reload attempt, for the rule statistics (ADR 0084).
    let last_reload = Arc::new(reload::LastReload::default());
    reloader.attach_last_reload(last_reload.clone());
    // Watching the running rules (ADR 0084): /statusz reports their digest, and the
    // statistics and trace tasks publish on $SYS. Both run until the drain begins, idle
    // while their settings are off, and follow a reload's settings at once.
    if let Some(rules) = &policy.rules {
        let _ = health_state.rules_slot().set(rules.clone());
        tokio::spawn(mqttd::rules_sys::run_stats(
            rules.clone(),
            Some(metrics.clone()),
            hub_tx.clone(),
            ingress.clone(),
            last_reload.clone(),
            started_at,
            shutdown.clone(),
        ));
        tokio::spawn(mqttd::rules_sys::run_trace(
            trace_rx,
            rules.clone(),
            hub_tx.clone(),
            ingress.clone(),
            shutdown.clone(),
        ));
        tokio::spawn(mqttd::rules_sys::run_state_metrics(
            rules.clone(),
            shutdown.clone(),
        ));
    }

    // Fold the cluster-bus gossip CRL (ADR 0022 T7) into the same validate-before-swap
    // reload as the client policy: a republished CRL revokes a node's gossip on the next
    // datagram after SIGHUP (or the ADR 0033 watcher), with no restart.
    if let Some(tls) = &peer_tls {
        if let Some(path) = tls.crl_path.clone() {
            let ca_der = tls.ca_der.clone();
            reloader.attach_swim_crl(tls.gossip_crl.clone(), move || {
                load_gossip_crl(&path, &ca_der)
            });
        }
    }
    // Peer-bus TLS reload (ADR 0040 T4, paying the ADR 0032 deferred item): the
    // acceptor/connector are rebuilt in the same validate-before-swap reload, so a
    // rotated cluster cert/key/CA is served on the next peer handshake.
    if let Some(parts) = peer_tls_reload {
        reloader.attach_peer_tls(
            parts.acceptor_tx,
            parts.connector_tx,
            parts.own_cert_end,
            parts.build,
        );
    }

    // A cluster whose nodes all answer to the same name is broken in ways that
    // surface late and confusingly: session placement is keyed by node id (the HRW
    // ring), gossip identifies members by it, and a server-assigned client id is
    // qualified with it. Kubernetes users never meet this because the chart sets
    // MQTTD_NODE_ID from the pod name — which is exactly why it is worth saying out
    // loud for everyone deploying a cluster any other way.
    let clustered = config.cluster.peer_bind.is_some()
        || config.cluster.swim.bind.is_some()
        || !config.cluster.peers.is_empty()
        || !config.cluster.swim.seeds.is_empty();
    if clustered && config.node.id == mqtt_config::DEFAULT_NODE_ID {
        warn!(
            node_id = %config.node.id,
            "clustering is configured but MQTTD_NODE_ID is still the default — every \
             node will answer to the same id, which breaks session placement, gossip \
             identity, and server-assigned client ids. Set a UNIQUE MQTTD_NODE_ID per node."
        );
    }

    // Cluster peer mesh (opt-in).
    let peer_bind = config.cluster.peer_bind.clone();
    // The store whose `eventual` namespaces every peer link carries (ADR 0085 D15).
    let rule_state = policy
        .rules
        .as_ref()
        .and_then(|rules| rules.state().cloned());
    if let Some(bind) = &peer_bind {
        if peer_tls.is_none() {
            warn!(%bind, "INSECURE: starting PLAINTEXT peer listener (no mTLS) — testing use only");
        }
        let listener = TcpListener::bind(bind).await?;
        info!(%bind, mtls = peer_tls.is_some(), "accepting cluster peer links");
        tokio::spawn(peer::serve_listener_with_ingress(
            listener,
            node_id.clone(),
            hub_tx.clone(),
            peer_tls.clone(),
            Some(policy.clone()),
            durable_plane.clone(),
            Some(ingress.clone()),
            rule_state.clone(),
        ));
    }
    for addr in &config.cluster.peers {
        info!(%addr, "dialing cluster peer (static)");
        tokio::spawn(peer::dial_forever_with_ingress(
            addr.clone(),
            node_id.clone(),
            hub_tx.clone(),
            peer_tls.clone(),
            durable_plane.clone(),
            None,
            rule_state.clone(),
        ));
    }

    // SWIM gossip membership (opt-in): discovers peers and drives the peer mesh,
    // replacing the need for a static MQTTD_PEERS list. Takes the reloader so the
    // gossip signing identity joins the same validate-before-swap reload as the peer
    // TLS contexts it is derived from (issue #269).
    start_swim(
        &config,
        &node_id,
        peer_bind,
        &hub_tx,
        peer_tls.as_ref(),
        placement,
        &shutdown,
        metrics.clone(),
        durable_plane.clone(),
        cluster_identity.clone(),
        swim_key_fps.clone(),
        foreign_cluster_seen.clone(),
        swim_isolated.clone(),
        &mut reloader,
        ingress.clone(),
        rule_state,
    )
    .await?;

    // Client listeners. TLS is the intended path; plaintext is a loudly-logged
    // local-testing escape hatch. The serve loops stop themselves on `shutdown`. The TLS
    // branch registers its acceptor with the reloader so SIGHUP also rotates cert/key/CA.
    // Revocation reaches live state (ADR 0040 T2): after every successful reload the
    // hub sweeps online sessions against the new policy — a CRL'd certificate, a
    // removed password user, or a connect-ACL deny evicts the live session. The
    // client-CRL serials mirror the same MQTTD_TLS_CRL file the TLS verifier enforces
    // per handshake; parsing it is part of the same validate-before-swap reload.
    let client_crl_build = config.tls.crl.clone().map(|path| {
        Box::new(move || load_client_crl(&path))
            as Box<dyn Fn() -> reload::ClientCrlBuildResult + Send + Sync>
    });
    reloader.attach_identity_sweep(hub_tx.clone(), client_crl_build);
    // ADR 0046 T4: whole-config hot reload. On SIGHUP / watch the reloader now re-loads the
    // config file, validates it (validate-before-swap), swaps `live_config`, rebuilds the policy
    // from it, pushes the live-swappable settings (quotas) to the hub, and logs every changed
    // non-live section as requires-restart. A bad edit is rejected and the running config kept.
    {
        let hub_for_apply = hub_tx.clone();
        let audit_for_apply = policy.audit.clone();
        let rules_for_apply = policy.rules.as_ref().and_then(|r| r.observe().cloned());
        let replica_change = durable_plane
            .as_ref()
            .map(mqtt_cluster::durable_plane::DurablePlane::replica_change);
        reloader.attach_config_source(reload::ConfigSource {
            live: live_config.clone(),
            path: config_path()?,
            precheck: Box::new(runtime_precheck),
            apply: Box::new(move |old, new| {
                apply_live_config(
                    old,
                    new,
                    &hub_for_apply,
                    &audit_for_apply,
                    replica_change.as_deref(),
                    rules_for_apply.as_deref(),
                )
            }),
        });
    }
    // Disk visibility + watermark brownout (ADR 0041 T5): stat the redb stores
    // periodically, export store_bytes{store}, and drive the hub's brownout flag
    // when MQTTD_STORE_MAX_BYTES is configured.
    if let Some(dir) = &config.node.data_dir {
        // ADR 0041 T5: the disk high-water cap. A configured zero is meaningless (it would
        // brown out immediately), so reject it as the env path did.
        let max_bytes = match config.durable.store_max_bytes {
            Some(0) => return Err("store_max_bytes must be a positive integer".into()),
            other => other,
        };
        if let Some(max) = max_bytes {
            info!(
                max,
                poll_secs = config.limits.watermark_poll_secs,
                "disk watermark active (ADR 0041): brownout above it, sampled every \
                 poll_secs (and every poll_secs/10, floor 1s, within 10% of the mark)"
            );
        }
        tokio::spawn(mqttd::store_watch::watch(
            std::path::PathBuf::from(dir),
            max_bytes,
            hub_tx.clone(),
            Some(metrics.clone()),
            Some(mqttd::store_watch::WatermarkPoll::from_secs(
                config.limits.watermark_poll_secs,
            )),
            Some(store_snapshot.clone()),
        ));
    }

    // Process-memory visibility + watermark brownout (ADR 0041 T8): sample RSS
    // periodically, export process_resident_bytes, and drive the hub's brownout flag on
    // the memory axis when MQTTD_MEMORY_MAX_BYTES is configured. Runs regardless of a
    // data dir — memory pressure is not a durable-store concern.
    let memory_max_bytes = match config.limits.memory_max_bytes {
        // A configured zero would brown out immediately and never recover; reject it
        // rather than accept an instruction that cannot have been meant.
        Some(0) => return Err("memory_max_bytes must be a positive integer".into()),
        other => other,
    };
    if let Some(max) = memory_max_bytes {
        info!(
            max,
            poll_secs = config.limits.watermark_poll_secs,
            "memory watermark active (ADR 0041 T8): brownout above it. This is a \
             watermark, not a ceiling — RSS can overshoot by poll_secs x the allocation \
             rate, so keep the container/cgroup memory limit as the hard bound"
        );
    }
    tokio::spawn(mqttd::memory_watch::watch(
        memory_max_bytes,
        hub_tx.clone(),
        Some(metrics.clone()),
        Some(mqttd::store_watch::WatermarkPoll::from_secs(
            config.limits.watermark_poll_secs,
        )),
        None,
    ));

    // Per-client and global state quotas (ADR 0041 T3/T4), configured once before
    // any listener accepts. Unset = uncapped; a non-positive or unparseable value
    // is a startup error. Live-swappable on config reload (ADR 0046 T4).
    let quotas = quotas_from_config(&config)?;
    if quotas.max_subscriptions_per_client.is_some()
        || quotas.max_retained_messages.is_some()
        || quotas.max_sessions.is_some()
    {
        info!(?quotas, "state quotas active (ADR 0041)");
        let _ = hub_tx.send(mqttd::hub::HubCommand::SetQuotas(quotas));
    }

    // The hub consults the live authorizer when a persistent session resumes
    // (ADR 0040 T3): grants a tightening reload revoked while the session slept are
    // removed at resume, before any replay. Sent before any listener accepts.
    let _ = hub_tx.send(mqttd::hub::HubCommand::AttachAuthorizer(
        mqttd::hub::AuthzWatch(policy.authz.clone()),
    ));
    // The hub runs the rule engine on the one publish it originates for a client — its
    // Will (ADR 0083); client publishes are evaluated on their connection tasks.
    if let Some(rules) = &policy.rules {
        let _ = hub_tx.send(mqttd::hub::HubCommand::AttachRules(rules.clone()));
    }

    // Restore from backup (ADR 0062), BEFORE any client listener binds: a node serving
    // half an import is the one state this design refuses. /readyz reports NotReady with
    // reason `restore-in-progress` for the whole window (the gate is armed by the status
    // handle the health server already holds), and a failure exits non-zero rather than
    // starting a broker with a partial store.
    if let Some(from) = restore_from.clone() {
        run_restore(
            &from,
            &config,
            &store,
            &hub_tx,
            &backup_status,
            &metrics,
            &durable_plane,
            &placement_for_backup,
        )
        .await?;
    }

    // The online-backup task (ADR 0062): a schedule and/or SIGUSR2, holding the LIVE store
    // handles and never opening a redb handle of its own. Spawned on the connections
    // tracker with the shutdown token, so an export in flight at SIGTERM is cancelled and
    // awaited with everything else instead of outliving the process's hold on the data dir
    // (#242: a task that outlives the node keeps the dir locked and the next start fails
    // with "Database already open").
    match config.backup.dir.clone() {
        Some(dir) if retained_store.is_some() => {
            let task = mqttd::backup::BackupTask {
                ctx: mqttd::backup::ExportContext {
                    dir: std::path::PathBuf::from(dir),
                    keep: config.backup.keep,
                    node_id: node_id.0.clone(),
                    // Filled per run by the closures below.
                    cluster_id: None,
                    durable: config.durable.enabled,
                    members: Vec::new(),
                },
                every_secs: config.backup.every_secs,
                sessions: store.clone(),
                // Retained values AND their convergence tokens, read together through the
                // hub — the only place the pair is atomic (ADR 0062).
                retained: Arc::new(HubRetainedSource {
                    hub: hub_tx.clone(),
                }),
                status: backup_status.clone(),
                metrics: Some(metrics.clone()),
                // Read fresh per export: the import's coverage check is only as strong
                // as the membership the header names.
                members: {
                    let placement = placement_for_backup.clone();
                    Arc::new(move || {
                        placement
                            .read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .members()
                            .into_iter()
                            .map(|n| n.0)
                            .collect()
                    })
                },
                // Also fresh per export: a joiner adopts the cluster identity over gossip
                // AFTER this point in startup, so a value read once here would leave every
                // never-restarted node's exports stamped `cluster_id: null` — the field the
                // cross-cluster refusal and the provenance promise both rest on.
                cluster_id: {
                    let identity = cluster_identity.clone();
                    Arc::new(move || identity.get())
                },
            };
            connections.spawn(task.run(shutdown.clone(), backup_demand));
        }
        Some(_) => {
            // Unreachable: `Config::validate` refuses `backup.dir` without a data dir, so
            // this is defence in depth rather than a second policy. Kept because the
            // alternative — silently not backing up — is the failure mode this feature
            // exists to prevent.
            return Err("backup.dir is set but this node has no durable store \
                        (node.data_dir unset): there is nothing to export"
                .into());
        }
        None => {
            // No destination: the SIGUSR2 handle still has to be held by something, or the
            // signal falls back to its default disposition and kills the broker. This task
            // answers it with the missing setting instead.
            connections.spawn(mqttd::backup::log_no_backup_dir(
                backup_demand,
                shutdown.clone(),
            ));
        }
    }

    // The stop signals are registered BEFORE the first client can connect: from here on a
    // SIGTERM must drain, not kill. Registered later (when `graceful_shutdown` first
    // waits), a stop landing in the rest of startup took the signal's default action and
    // ended a node already serving clients with no drain and no closing audit record.
    // Earlier than this there is nothing to drain, and the default action keeps a stuck
    // startup killable.
    let (mut stop, mut decommission) = (StopSignals::install(), DecommissionSignal::install());
    // SIGHUP's default action ends the process too. Registered only when the reload task
    // first ran, a reload sent in the rest of startup (or before that task was scheduled)
    // killed a node already serving clients; registered here it is kept until the reloader
    // is ready to take it.
    let reload_signal = ReloadSignal::install();
    let hub_for_shutdown = hub_tx.clone();
    start_client_listeners(
        &config,
        hub_tx,
        policy,
        &mut reloader,
        &shutdown,
        &connections,
        &cordon,
    )
    .await?;
    // A restored lease group can be ready before startup reaches the MQTT binds.
    // Do not route clients here until every configured listener actually exists.
    startup_complete.store(true, std::sync::atomic::Ordering::Release);

    // The admin listener's TLS (ADR 0081 T18): built now, while the reloader can still take
    // its rebuild, so a reload rotates the admin certificate and CAs too.
    let admin_tls = prepare_admin_tls(&config, &live_config, &mut reloader)?;

    // Expiry is visible (ADR 0088 D2): the validity window of every certificate, CA
    // bundle and revocation list loaded above feeds two gauges per role and a warning in
    // the log past `tls.expiry_warn_permille` of its lifetime. Read again after each
    // reload that commits; looked at every minute in between. It refuses nothing.
    {
        use mqttd::tls_expiry::{self, Role, TlsExpiry};
        let expiry = Arc::new(TlsExpiry::new(
            config.tls.expiry_warn_permille,
            Some(metrics.clone()),
        ));
        tls_expiry::emit(&expiry.load(&Role::ALL, &tls_expiry::loaded_sources(&config, &config)));
        let (held, startup, live) = (expiry.clone(), config.clone(), live_config.clone());
        let scope = tls_expiry::reloaded_roles(&config);
        reloader.attach_tls_expiry(move || {
            let live = live
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            tls_expiry::emit(&held.load(&scope, &tls_expiry::loaded_sources(&startup, &live)));
            tls_expiry::emit(&held.tick(std::time::SystemTime::now()));
        });
        tokio::spawn(tls_expiry::run(expiry, shutdown.clone()));
    }

    // Share the (now fully-configured) reloader between the SIGHUP handler and the optional
    // filesystem watcher; both drive the same validate-before-swap routine.
    let reloader = std::sync::Arc::new(reloader);

    // SIGHUP reloads the security policy (ACL + authenticator + TLS material) in place
    // (ADR 0032) — no restart, no dropped connections; a bad file keeps the running policy.
    spawn_reload_handler(reloader.clone(), reload_signal);
    let reloader_for_admin = reloader.clone();

    // Optional filesystem watcher (ADR 0033): MQTTD_CONFIG_WATCH=<seconds> auto-reloads when a
    // configured policy file changes on disk (the Kubernetes ConfigMap case), through the same
    // fail-safe reload. Off by default — signal-driven reload stays the default.
    spawn_config_watcher(&config, reloader, &shutdown);

    // The authenticated admin API (ADR 0081), when `admin.bind` is set. After the client
    // listeners, like them: it reports a node that is actually serving.
    start_admin(
        &config,
        admin_tls,
        &node_id,
        health_state,
        &live_config,
        audit_for_admin,
        admin_sessions,
        admin_authz,
        mqttd::admin::config::ReloadAccess {
            reloader: reloader_for_admin,
            stamp: config_stamp.clone(),
        },
        cordon,
        admin_rules.map(|rules| mqttd::admin::rules::RulesAccess::new(rules, last_reload)),
    )
    .await?;

    // Run until a shutdown signal, then drain gracefully (ADR 0019).
    graceful_shutdown(
        &mut stop,
        &mut decommission,
        Duration::from_secs(config.runtime.shutdown_grace_secs),
        &shutdown,
        &connections,
        &hub_for_shutdown,
        &draining,
        plane_for_shutdown,
        lease_driver,
        node_id,
        decommission_slot,
        Some(metrics.clone()),
        audit_for_shutdown,
    )
    .await;
    // Push a final OTLP batch so the last counters are not lost on exit (no-op without
    // OTLP; the provider also flushes when the last Arc<Metrics> drops).
    metrics.flush();
    Ok(())
}

/// Bind and spawn the MQTT client listeners (TLS, WSS, QUIC, plaintext, WS) selected by the
/// `MQTTD_*_BIND` shims. Each accept loop owns its `shutdown` clone and stops itself when the
/// token fires, so the join handles are intentionally dropped.
// A flat sequence of per-listener setup blocks: long by count (one per transport), not by
// branching complexity — like `Metrics::build`'s registration list.
#[allow(clippy::too_many_lines)]
/// Build the connection-admission gate (ADR 0041 T1) from
/// `MQTTD_MAX_CONNECTIONS` / `MQTTD_MAX_CONNECTIONS_PER_IP`. Unset = uncapped
/// (today's behavior); a value that does not parse as a positive integer is a
/// startup error, not a silent misconfiguration.
fn admission_gate(
    config: &Config,
    metrics: Option<Arc<mqtt_observability::metrics::Metrics>>,
    audit: Option<Arc<dyn mqtt_observability::AuditSink>>,
) -> Result<admission::AdmissionGate, Box<dyn std::error::Error>> {
    let max_connections = positive_cap("limits.max_connections", config.limits.max_connections)?;
    let max_per_ip = positive_cap(
        "limits.max_connections_per_ip",
        config.limits.max_connections_per_ip,
    )?;
    // Auth-failure penalty box (ADR 0041 T2): threshold enables it; the decay is
    // how long one strike takes to age away (default 60s).
    let penalty = match config.security.auth_penalty.threshold {
        None | Some(0) => None,
        Some(threshold) => {
            let decay_secs = config.security.auth_penalty.decay_secs.unwrap_or(60);
            Some(admission::PenaltyConfig {
                threshold,
                decay: std::time::Duration::from_secs(decay_secs),
            })
        }
    };
    if max_connections.is_some() || max_per_ip.is_some() || penalty.is_some() {
        info!(
            ?max_connections,
            ?max_per_ip,
            ?penalty,
            "connection admission caps active (ADR 0041): over-cap or penalized \
             connections are closed at accept, before any TLS work"
        );
    }
    Ok(admission::AdmissionGate::with_penalty(
        max_connections,
        max_per_ip,
        penalty,
        metrics,
        audit,
    ))
}

/// Prove a TLS material file is readable *before* it reaches rustls, so the failure names the
/// **environment variable** that pointed at it as well as the path.
///
/// The loaders in `mqtt_net::tls` name the file they could not read, but they cannot know
/// which setting chose it — and one acceptor is built from up to four paths (cert, key, client
/// CA, CRL) while the cluster-bus context is built from another three. An operator who has
/// just been told to edit five marked lines in `mqttd.env` needs to know *which* line is
/// wrong, and on a host where the file exists but the broker's service account cannot read it
/// the filename alone says nothing. Checked in the order the env file lists them, so the
/// message names the first setting to fix rather than an arbitrary one.
fn tls_path_readable(var: &str, path: &str) -> Result<(), String> {
    std::fs::File::open(path)
        .map(|_| ())
        .map_err(|e| format!("cannot read {var} ({path}): {e}"))
}

/// The client-TLS material the TLS and WSS listeners share: the paths, the TLS 1.2 posture,
/// and a builder the reloader re-runs. Resolved in one place so `--check-config` refuses
/// exactly what listener startup would (issue #671): [`ClientTls::from_config`] is pure
/// config, [`ClientTls::check_readable`] and [`ClientTls::acceptor`] touch the files.
#[derive(Clone)]
struct ClientTls {
    cert: String,
    key: String,
    client_ca: Option<String>,
    /// Optional certificate revocation list (ADR 0002 T8): a client whose cert is listed is
    /// rejected at the TLS handshake. Re-read by every [`ClientTls::acceptor`] call, so a
    /// freshly-published CRL takes effect on the next reload with no restart (ADR 0032 §5).
    crl: Option<String>,
    session_cache: usize,
    tls12: tls::Tls12,
}

impl ClientTls {
    /// `None` when neither `tls_bind` nor `wss_bind` is configured.
    fn from_config(config: &Config) -> Result<Option<Self>, Box<dyn std::error::Error>> {
        if config.listeners.tls_bind.is_none() && config.listeners.wss_bind.is_none() {
            return Ok(None);
        }
        let (Some(cert), Some(key)) = (config.tls.cert.clone(), config.tls.key.clone()) else {
            return Err(
                "tls_bind / wss_bind require a TLS cert and key (MQTTD_TLS_CERT / MQTTD_TLS_KEY)"
                    .into(),
            );
        };
        let client_ca = config.tls.client_ca.clone();
        let crl = config.tls.crl.clone();
        // Resumption cache sized for the fleet (MQTTD_TLS_SESSION_CACHE; 0 disables) —
        // rustls' own 256-entry default is no resumption at all once more devices than
        // that reconnect, and battery-powered clients pay a full handshake every time.
        let session_cache = config
            .tls
            .session_cache
            .unwrap_or(tls::DEFAULT_SESSION_CACHE);
        // A relaxation of a thing that is off cannot mean anything — refuse the
        // combination rather than silently ignoring half of it (the CRL-without-CA rule).
        if config.tls.allow_unsafe_tls12_features && !config.tls.allow_tls12 {
            return Err(
                "MQTTD_TLS_ALLOW_UNSAFE_TLS12_FEATURES requires MQTTD_TLS_ALLOW_TLS12 — \
                 there is no TLS 1.2 posture to relax while TLS 1.2 is off"
                    .into(),
            );
        }
        let tls12 = match (
            config.tls.allow_tls12,
            config.tls.allow_unsafe_tls12_features,
        ) {
            (false, _) => tls::Tls12::Off,
            (true, false) => tls::Tls12::Hardened,
            (true, true) => tls::Tls12::UnsafeLegacyFeatures,
        };
        Ok(Some(Self {
            cert,
            key,
            client_ca,
            crl,
            session_cache,
            tls12,
        }))
    }

    /// Named-variable readability check (see `tls_path_readable`): all four of these come
    /// from different lines of the operator's environment file, and rustls would report
    /// only the filename.
    fn check_readable(&self) -> Result<(), String> {
        tls_path_readable("MQTTD_TLS_CERT", &self.cert)?;
        tls_path_readable("MQTTD_TLS_KEY", &self.key)?;
        if let Some(p) = &self.client_ca {
            tls_path_readable("MQTTD_TLS_CLIENT_CA", p)?;
        }
        if let Some(p) = &self.crl {
            tls_path_readable("MQTTD_TLS_CRL", p)?;
        }
        Ok(())
    }

    /// Read and parse the material into an acceptor — at startup, on every reload, and in
    /// `--check-config --preflight`.
    fn acceptor(&self) -> Result<TlsAcceptor, mqtt_net::NetError> {
        tls::server_acceptor_versions(
            Path::new(&self.cert),
            Path::new(&self.key),
            self.client_ca.as_deref().map(Path::new),
            self.crl.as_deref().map(Path::new),
            self.session_cache,
            self.tls12,
        )
    }
}

/// The QUIC listener's address and certificate material: `None` without `quic_bind`. QUIC
/// binds a UDP socket from a literal socket address (no name resolution), and mandates
/// TLS 1.3 (no plaintext mode), so it reuses the TLS listener's cert, key and client CA —
/// a `quic_bind` without them is refused.
struct QuicTls {
    udp: std::net::SocketAddr,
    cert: String,
    key: String,
    client_ca: Option<String>,
}

impl QuicTls {
    fn from_config(config: &Config) -> Result<Option<Self>, String> {
        let Some(bind) = &config.listeners.quic_bind else {
            return Ok(None);
        };
        let (Some(cert), Some(key)) = (config.tls.cert.clone(), config.tls.key.clone()) else {
            return Err(
                "quic_bind requires a TLS cert and key (MQTTD_TLS_CERT / MQTTD_TLS_KEY)".into(),
            );
        };
        let udp = bind
            .parse()
            .map_err(|e| format!("MQTTD_QUIC_BIND is not a UDP socket address ({bind}): {e}"))?;
        Ok(Some(Self {
            udp,
            cert,
            key,
            client_ca: config.tls.client_ca.clone(),
        }))
    }
}

/// The connection policy for one client listener (issue #669): the shared policy with that
/// listener's anonymous-access override, loudly logged when it admits anonymous clients.
fn listener_policy(
    policy: &Arc<conn::ConnPolicy>,
    listener: &str,
    allow_anonymous: Option<bool>,
) -> Arc<conn::ConnPolicy> {
    match allow_anonymous {
        Some(true) => warn!(
            listener,
            "INSECURE: anonymous MQTT clients are PERMITTED on this listener \
             ({listener}_allow_anonymous)"
        ),
        Some(false) => info!(
            listener,
            "anonymous MQTT clients are refused on this listener ({listener}_allow_anonymous)"
        ),
        None => {}
    }
    policy.for_listener(allow_anonymous)
}

// One linear listener-wiring flow; splitting it would scatter the env-var reads.
#[allow(clippy::too_many_lines)]
async fn start_client_listeners(
    config: &Config,
    hub_tx: hub::HubTx,
    policy: Arc<conn::ConnPolicy>,
    reloader: &mut reload::Reloader,
    shutdown: &tokio_util::sync::CancellationToken,
    connections: &tokio_util::task::TaskTracker,
    cordon: &Arc<std::sync::atomic::AtomicBool>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut any = false;
    // Connection admission caps (ADR 0041 T1), shared by every client listener, and the
    // admin API's cordon (ADR 0081 T8).
    let gate = admission_gate(config, policy.metrics.clone(), Some(policy.audit.clone()))?
        .with_cordon(cordon.clone());
    let tls_bind = config.listeners.tls_bind.clone();
    let wss_bind = config.listeners.wss_bind.clone();

    // A single reloadable client-TLS acceptor, shared by the TLS and WSS listeners (ADR 0035
    // WSS reuses the ADR 0002 TLS stack + the ADR 0032 reloadable acceptor — one TLS path).
    let acceptor_rx = if let Some(client_tls) = ClientTls::from_config(config)? {
        if config.tls.allow_tls12 {
            // The same register as the other posture reductions: impossible to miss in
            // the log, stated at every start, never silent. The README advertises
            // 1.3-only as the default posture, and this is the one sanctioned exception.
            warn!(
                "REDUCED TLS POSTURE: TLS 1.2 clients are admitted on the TLS listener \
                 (MQTTD_TLS_ALLOW_TLS12) — hardened: ECDHE+AEAD suites only, Extended \
                 Master Secret required. Intended only for device fleets that cannot \
                 negotiate TLS 1.3. The cluster bus and QUIC remain 1.3-only."
            );
        }
        if config.tls.allow_unsafe_tls12_features {
            warn!(
                "UNSAFE TLS 1.2 FEATURES ENABLED (MQTTD_TLS_ALLOW_UNSAFE_TLS12_FEATURES): \
                 Extended Master Secret is no longer required, reopening the \
                 triple-handshake surface for clients that do not offer it. Use only for \
                 legacy firmware that predates RFC 7627, and plan its retirement."
            );
        }
        client_tls.check_readable()?;
        let acceptor = client_tls.acceptor()?;
        // Register the acceptor for SIGHUP reload (ADR 0032 T6): the closure re-reads the
        // same paths so a renewed cert/key/client-CA — and an updated CRL — is served on the
        // next handshake.
        Some(reloader.attach_tls(acceptor, move || {
            client_tls.acceptor().map_err(|e| e.to_string())
        }))
    } else {
        None
    };

    if let Some(bind) = tls_bind {
        let listener = TcpListener::bind(&bind).await?;
        info!(%bind, "accepting MQTT 3.1.1 clients over TLS 1.3");
        tokio::spawn(serve_tls_clients(
            gate.clone(),
            listener,
            acceptor_rx
                .clone()
                .expect("acceptor built when tls_bind set"),
            hub_tx.clone(),
            listener_policy(&policy, "tls", config.listeners.tls_allow_anonymous),
            shutdown.clone(),
            connections.clone(),
        ));
        any = true;
    }
    if let Some(bind) = wss_bind {
        let listener = TcpListener::bind(&bind).await?;
        info!(%bind, "accepting MQTT clients over WebSocket + TLS 1.3 (wss, ADR 0035)");
        tokio::spawn(serve_wss_clients(
            gate.clone(),
            listener,
            acceptor_rx
                .clone()
                .expect("acceptor built when wss_bind set"),
            hub_tx.clone(),
            listener_policy(&policy, "wss", config.listeners.wss_allow_anonymous),
            shutdown.clone(),
            connections.clone(),
        ));
        any = true;
    }
    if let Some(addr) = config.listeners.plaintext_bind.clone() {
        warn!(%addr, "INSECURE: starting PLAINTEXT MQTT listener (no TLS) — testing use only");
        let listener = TcpListener::bind(&addr).await?;
        info!(%addr, "accepting MQTT 3.1.1 clients");
        tokio::spawn(serve_plaintext_clients(
            gate.clone(),
            listener,
            hub_tx.clone(),
            listener_policy(
                &policy,
                "plaintext",
                config.listeners.plaintext_allow_anonymous,
            ),
            shutdown.clone(),
            connections.clone(),
        ));
        any = true;
    }
    if let Some(addr) = config.listeners.ws_bind.clone() {
        warn!(%addr, "INSECURE: starting PLAINTEXT WebSocket listener (no TLS) — testing use only");
        let listener = TcpListener::bind(&addr).await?;
        info!(%addr, "accepting MQTT clients over WebSocket (ws, ADR 0035)");
        tokio::spawn(serve_ws_clients(
            gate.clone(),
            listener,
            hub_tx.clone(),
            listener_policy(&policy, "ws", config.listeners.ws_allow_anonymous),
            shutdown.clone(),
            connections.clone(),
        ));
        any = true;
    }
    if let Some(quic) = QuicTls::from_config(config)? {
        // The endpoint is built once (cert hot-reload is a follow-on, ADR 0036).
        let endpoint = mqtt_net::quic::server_endpoint(
            quic.udp,
            Path::new(&quic.cert),
            Path::new(&quic.key),
            quic.client_ca.as_deref().map(Path::new),
        )?;
        info!(bind = %quic.udp, "accepting MQTT clients over QUIC + TLS 1.3 (ADR 0036)");
        tokio::spawn(serve_quic_clients(
            gate.clone(),
            endpoint,
            hub_tx.clone(),
            listener_policy(&policy, "quic", config.listeners.quic_allow_anonymous),
            shutdown.clone(),
            connections.clone(),
        ));
        any = true;
    }
    if !any {
        warn!(
            "No client listener active. Set MQTTD_TLS_BIND, MQTTD_WSS_BIND, or \
             MQTTD_QUIC_BIND (with MQTTD_TLS_CERT and MQTTD_TLS_KEY) for the secure \
             TLS / WebSocket-TLS / QUIC listeners, or MQTTD_PLAINTEXT_BIND / MQTTD_WS_BIND \
             for insecure local testing."
        );
    }
    Ok(())
}

/// What [`client_policy`] builds: the connection policy, the reloader that swaps it, and
/// the receiving end of the rule trace's queue (ADR 0084).
type ClientPolicy = (
    Arc<conn::ConnPolicy>,
    reload::Reloader,
    tokio::sync::mpsc::Receiver<mqttd::rules::TraceRecord>,
);

/// Build the connection policy — authentication, topic authorization, and
/// auditing — from the `MQTTD_*` shims (ADR 0004). Everything is deny-by-default;
/// the insecure fallbacks are explicit and loudly logged.
fn client_policy(
    live: &Arc<RwLock<Config>>,
    // This node's id, passed explicitly rather than read off `proxy`: what this
    // node is called and whether session relocation is configured are two separate
    // facts, and a server-assigned client id must stay unique across the cluster
    // even if they ever stop coinciding.
    node: &NodeId,
    proxy: Option<conn::ProxyContext>,
    store: Arc<dyn SessionStore>,
    shutdown: tokio_util::sync::CancellationToken,
    metrics: Arc<mqtt_observability::metrics::Metrics>,
    ingress: Arc<mqttd::ingress::IngressCredit>,
) -> Result<ClientPolicy, Box<dyn std::error::Error>> {
    // ADR 0066 T3: with an export endpoint configured, every audit record —
    // genesis and the closing shutdown record included — also ships to the SIEM
    // as RFC 5424 syslog (shed-and-count, never blocking the broker).
    let audit: Arc<dyn AuditSink> = match live.read().expect("config lock").audit.syslog.clone() {
        Some(addr) => {
            info!(%addr, "audit export: shipping the audit chain as RFC 5424 syslog");
            Arc::new(AuditLog::with_syslog(&addr, Some(metrics.clone())))
        }
        None => Arc::new(AuditLog::new()),
    };
    // Build the initial policy, and a closure that re-reads the configured files on reload
    // (ADR 0032). The closure returns the freshly-built (authorizer, authenticator) or an
    // error string that aborts the swap — validate-before-swap lives in `reload::Reloader`.
    // The closure reads the *current* config snapshot from `live` each call (ADR 0046 T4): a
    // config-file reload swaps `live` first, so a changed ACL/password/JWT path — not just the
    // file contents at a fixed path — is picked up here.
    // OIDC-mode token auth (ADR 0050) is built ONCE, outside the reload closure: its JWKS
    // cache (last-known-good keys) and single fetch loop must survive policy hot-reloads —
    // a reload rebuilds the chain around the same Arc. OIDC settings are start-time.
    let oidc_auth = {
        let snap = live
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        oidc_from_config(&snap, shutdown.clone())?
    };
    let initial: (Arc<dyn Authorizer>, Arc<dyn Authenticator>) = {
        let snap = live
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (
            authorizer_from_config(&snap)?,
            authenticator_from_config(&snap, oidc_auth.clone(), Some(&metrics))?,
        )
    };
    let build = {
        let live = live.clone();
        let oidc_auth = oidc_auth.clone();
        let metrics = metrics.clone();
        move || -> reload::BuildResult {
            let snap = live
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let authz = authorizer_from_config(&snap).map_err(|e| e.to_string())?;
            let auth = authenticator_from_config(&snap, oidc_auth.clone(), Some(&metrics))
                .map_err(|e| e.to_string())?;
            Ok((authz, auth))
        }
    };
    let (mut reloader, handles) =
        reload::Reloader::with_metrics(initial, audit.clone(), Some(metrics.clone()), build);

    // The rule engine (ADR 0083): loaded before any listener accepts — a rules file that
    // does not load refuses the boot, exactly as an ACL file that does not parse does —
    // and re-read by every reload, validate-before-swap, from whatever path the live
    // config names then.
    let (functions, rule_state, initial_rules) = rules_at_startup(live)?;
    metrics.set_rules_loaded(
        reload::enabled_rules(&initial_rules),
        initial_rules.digest(),
    );
    if !initial_rules.is_empty() {
        info!(
            rules = initial_rules.len(),
            enabled = reload::enabled_rules(&initial_rules),
            digest = %initial_rules.digest(),
            "rule engine: rules loaded (ADR 0083)"
        );
    }
    let (rules_tx, rules_rx) = tokio::sync::watch::channel(Arc::new(initial_rules));
    // Watched from the start (ADR 0084), with the startup `[rules]` settings; a reload's
    // commit hook applies later ones.
    let (observe, trace_rx) = mqttd::rules::RulesObserve::new();
    {
        let snap = live
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        observe.apply(&snap.rules, trace_exposure(&snap));
    }
    let rules =
        mqttd::rules::Rules::new(rules_rx, Arc::from(node.0.as_str()), Some(metrics.clone()))
            .with_observe(observe)
            .with_functions(functions.clone())
            .with_state(rule_state);
    reloader.attach_rules(rules_tx, {
        let live = live.clone();
        move || -> reload::RulesBuildResult {
            let path = live
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .rules
                .file
                .clone();
            mqttd::rules::load_with(path.as_deref(), &functions).map(Arc::new)
        }
    });

    let policy = Arc::new(conn::ConnPolicy {
        anonymous: None,
        auth: handles.auth,
        authz: handles.authz,
        // Start-time, like the OIDC settings above: re-keying every ACL under live
        // sessions is a restart-level change, and `requires_restart` reports an edit as
        // such (ADR 0046 T4). Validated at config load, so `parse` cannot fail here.
        identity_source: identity_source_from_config(
            &live
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        ),
        audit,
        proxy,
        node: Some(node.clone()),
        store: Some(store),
        connect_timeout: conn::DEFAULT_CONNECT_TIMEOUT,
        enhanced: None,
        shutdown: Some(shutdown),
        metrics: Some(metrics),
        ingress: Some(ingress),
        rules: Some(rules),
    });
    Ok((policy, reloader, trace_rx))
}

/// Why any client may read the rule trace, when one can (ADR 0084): no ACL file, or one
/// whose `default` is allow. `None` when an ACL that denies by default governs `$SYS`.
fn trace_exposure(config: &Config) -> Option<&'static str> {
    #[derive(serde::Deserialize)]
    struct AclDefault {
        default: Option<String>,
    }
    let Some(path) = &config.security.acl_file else {
        return Some("no MQTTD_ACL_FILE is configured");
    };
    let acl: AclDefault = toml::from_str(&std::fs::read_to_string(path).ok()?).ok()?;
    (acl.default.as_deref() == Some("allow")).then_some("the ACL's default is allow")
}

/// Which field of a verified client certificate is the identity (ADR 0004 T11).
///
/// `Config::validate` has already rejected an unrecognised spelling at load, so an
/// unparseable value here cannot come from a validated config; it is treated as the
/// secure-by-default CN and logged rather than panicking in the connection path.
fn identity_source_from_config(config: &Config) -> mqtt_auth::mtls::IdentitySource {
    let Some(raw) = config.security.mtls_identity_source.as_deref() else {
        return mqtt_auth::mtls::IdentitySource::default();
    };
    match mqtt_auth::mtls::IdentitySource::parse(raw) {
        Ok(source) => {
            if source != mqtt_auth::mtls::IdentitySource::default() {
                info!(
                    source = %source,
                    "mTLS identity is read from a Subject Alternative Name, not the Common Name (ADR 0004 T11)"
                );
            }
            source
        }
        Err(bad) => {
            error!(
                value = %bad,
                "unrecognised security.mtls_identity_source; falling back to the Common Name"
            );
            mqtt_auth::mtls::IdentitySource::default()
        }
    }
}

/// Build the topic authorizer (ADR 0004 step 3): a TOML ACL file gives deny-by-default
/// per-identity topic policy; without one, authorization is not enforced — loudly. Reads
/// the file fresh each call, so it is reusable at startup *and* on a SIGHUP reload (ADR 0032).
fn authorizer_from_config(
    config: &Config,
) -> Result<Arc<dyn Authorizer>, Box<dyn std::error::Error>> {
    if let Some(path) = &config.security.acl_file {
        // One open: a probe then a read is two, and the second can wait forever on a
        // FIFO whose writer has gone (see the password file).
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read MQTTD_ACL_FILE ({path}): {e}"))?;
        let policy = mqtt_auth::acl::AclPolicy::from_toml_str(&text)?;
        info!(%path, "topic ACL policy loaded (deny by default)");
        Ok(Arc::new(policy))
    } else {
        warn!(
            "INSECURE: no MQTTD_ACL_FILE configured — topic authorization is \
             NOT enforced (every authenticated client may publish/subscribe \
             anywhere)"
        );
        Ok(Arc::new(mqtt_auth::AllowAll))
    }
}

/// Install the SIGHUP handler that drives [`reload::Reloader::reload`] for the process
/// lifetime (ADR 0032). Non-Unix has no SIGHUP, so reload is unavailable there (logged).
#[cfg(unix)]
fn spawn_reload_handler(reloader: std::sync::Arc<reload::Reloader>, signal: ReloadSignal) {
    let Some(mut hup) = signal.hup else {
        return;
    };
    tokio::spawn(async move {
        while hup.recv().await.is_some() {
            info!("SIGHUP received — reloading configuration (ADR 0046 T4) + security policy");
            reloader.reload("signal");
        }
    });
}

#[cfg(not(unix))]
fn spawn_reload_handler(_reloader: std::sync::Arc<reload::Reloader>, _signal: ReloadSignal) {
    warn!("security policy reload (SIGHUP) is unavailable on this platform");
}

/// The configured policy file paths the reload closures read — the set the filesystem watcher
/// stats (ADR 0033 T1). Only file-backed material, the JWT HS256 secret included since it is
/// read from a file (ADR 0046 T5). A path is included only when its env var is set.
fn watched_policy_paths(config: &Config) -> Vec<std::path::PathBuf> {
    [
        config.security.acl_file.as_ref(),
        config.security.password_file.as_ref(),
        config.security.jwt.hs256_secret_file.as_ref(),
        config.security.jwt.rs256_pem_file.as_ref(),
        config.tls.cert.as_ref(),
        config.tls.key.as_ref(),
        config.tls.client_ca.as_ref(),
        config.tls.crl.as_ref(),
        // The peer-bus material (issue #269): SIGHUP always rebuilt the TLS contexts, but
        // these three were missing from the WATCH scope — a re-mounted (rotated) leaf sat
        // inert until an operator manufactured a signal. Watched, a rotation lands within
        // a poll tick: TLS contexts on the next peer handshake, and the gossip signing
        // identity (same key file) on the next outgoing datagram.
        config.cluster.peer_tls.ca.as_ref(),
        config.cluster.peer_tls.cert.as_ref(),
        config.cluster.peer_tls.key.as_ref(),
        config.cluster.peer_tls.crl.as_ref(),
        // The rules file (ADR 0083): the reload rebuilds it, so an edit lands like an ACL edit.
        config.rules.file.as_ref(),
    ]
    .into_iter()
    .flatten()
    .map(std::path::PathBuf::from)
    .collect()
}

/// Spawn the opt-in filesystem watcher (ADR 0033) when `runtime.config_watch_secs`
/// (`MQTTD_CONFIG_WATCH`) is non-zero (0 = disabled, the signal-only default). Polls the
/// configured policy files and auto-reloads through the same fail-safe routine as `SIGHUP`.
fn spawn_config_watcher(
    config: &Config,
    reloader: std::sync::Arc<reload::Reloader>,
    shutdown: &tokio_util::sync::CancellationToken,
) {
    let secs = config.runtime.config_watch_secs;
    if secs == 0 {
        return; // unset / explicitly disabled — signal-only default
    }
    let mut paths = watched_policy_paths(config);
    // ADR 0046 T4: also watch the config file itself, so editing it (a Kubernetes ConfigMap
    // update) auto-reloads the whole config through the same fail-safe path as SIGHUP.
    if let Ok(Some(p)) = config_path() {
        paths.push(p);
    }
    if paths.is_empty() {
        warn!("config_watch is set but no watchable files are configured — watcher idle");
        return;
    }
    info!(
        interval_secs = secs,
        files = paths.len(),
        "config-file watcher enabled (ADR 0033): auto-reload on change"
    );
    tokio::spawn(config_watch::watch(
        reloader,
        paths,
        std::time::Duration::from_secs(secs),
        shutdown.clone(),
    ));
}

/// Build the CONNECT authenticator (ADR 0004 steps 2 + 6): a certificate /
/// anonymous baseline, then — when configured — an Argon2id password file
/// (`MQTTD_PASSWORD_FILE`) and a JWT verifier (`MQTTD_JWT_HS256_SECRET_FILE` or
/// `MQTTD_JWT_RS256_PEM`, with optional `MQTTD_JWT_ISSUER`/`MQTTD_JWT_AUDIENCE`, each a
/// claim the token must then carry).
/// Credentials are tried cert → password → token via a chain.
fn authenticator_from_config(
    config: &Config,
    oidc: Option<Arc<mqtt_auth::oidc::OidcAuthenticator>>,
    metrics: Option<&Arc<mqtt_observability::metrics::Metrics>>,
) -> Result<Arc<dyn Authenticator>, Box<dyn std::error::Error>> {
    let allow_anonymous = config.security.allow_anonymous;
    if allow_anonymous {
        warn!(
            "INSECURE: anonymous MQTT clients are PERMITTED (allow_anonymous / \
             MQTTD_ALLOW_ANONYMOUS) — testing use only"
        );
    }
    let mut members: Vec<Arc<dyn Authenticator>> =
        vec![Arc::new(BasicAuthenticator { allow_anonymous })];

    if let Some(path) = &config.security.password_file {
        // One open, not a readability probe followed by a read: the file may be a FIFO a
        // secret agent writes once, and a second open after the writer has gone waits for a
        // writer forever, leaving startup held at credential loading.
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read MQTTD_PASSWORD_FILE ({path}): {e}"))?;
        let pw = mqtt_auth::password::PasswordAuthenticator::from_file_contents(&text)?;
        info!(%path, "Argon2id password file loaded");
        members.push(Arc::new(pw));
    }

    // Secrets by reference (ADR 0046 T5): the HS256 shared secret is read from the file at
    // `hs256_secret_file` (like the RS256 PEM), so the HMAC key is mounted from a Secret, never
    // inlined in the config. Whitespace trimming follows the one shared rule in
    // `mqtt_core::secrets` so the on-disk file and an inline value agree.
    if let Some(path) = &config.security.jwt.hs256_secret_file {
        let secret = mqtt_core::read_secret_file(path)
            .map_err(|e| format!("cannot read MQTTD_JWT_HS256_SECRET_FILE ({path}): {e}"))?;
        // An empty or whitespace-only file is refused: an empty HMAC key would let anyone
        // sign a token. The error names the file, so the operator knows which to fix.
        let tok = mqtt_auth::token::TokenAuthenticator::hs256(&secret, jwt_config(config))
            .map_err(|e| format!("MQTTD_JWT_HS256_SECRET_FILE ({path}): {e}"))?;
        info!(%path, "JWT HS256 verification enabled (secret from file)");
        members.push(Arc::new(tok));
    } else if let Some(pem_path) = &config.security.jwt.rs256_pem_file {
        let pem = std::fs::read(pem_path)
            .map_err(|e| format!("cannot read MQTTD_JWT_RS256_PEM ({pem_path}): {e}"))?;
        let tok = mqtt_auth::token::TokenAuthenticator::rs256_pem(&pem, jwt_config(config))?;
        info!(%pem_path, "JWT RS256 verification enabled");
        members.push(Arc::new(tok));
    }

    // The remote hook (ADR 0004 T16) goes LAST among password verifiers: a local password
    // file is cheaper and does not depend on a network, so a user present in both is
    // answered without a round trip. The chain stops at the first real verdict, so a local
    // file that REJECTS also stops here — which is why the hook is for users the file does
    // not contain, not a fallback for ones it refuses.
    if let Some(http_cfg) =
        mqttd::http_auth::HttpAuthConfig::from_config(&config.security.http_auth)?
    {
        info!(
            url = %http_cfg.url,
            timeout_s = http_cfg.timeout.as_secs_f64(),
            cache_s = http_cfg.cache_ttl.as_secs_f64(),
            "HTTP authentication hook enabled — an unreachable hook DENIES (fail closed)"
        );
        members.push(Arc::new(mqttd::http_auth::HttpAuthenticator::new(
            http_cfg,
            metrics.cloned(),
        )?));
    }

    // OIDC after any static JWT verifier: `Config::validate()` refuses configuring both
    // (ADR 0050 §1), since the chain's first real verdict would let one shadow the other.
    if let Some(oidc) = oidc {
        members.push(oidc);
    }
    let both_factors = config.security.require_password_with_certificate;
    if both_factors {
        info!(
            "certificate clients must ALSO present a password for the certificate identity \
             (require_password_with_certificate)"
        );
    }
    Ok(Arc::new(
        mqtt_auth::chain::ChainAuthenticator::new(members)
            .requiring_password_with_certificate(both_factors),
    ))
}

/// OIDC-mode settings (ADR 0050), validated without touching the network: `None` when OIDC
/// is not configured. Errors on a non-https issuer (without the loud test override) or a
/// missing audience — fail closed at config time, and in `--check-config` (issue #671).
struct OidcSettings {
    config: mqtt_auth::oidc::OidcConfig,
    issuer: String,
    allow_http: bool,
    refresh: Duration,
}

impl OidcSettings {
    fn from_config(config: &Config) -> Result<Option<Self>, Box<dyn std::error::Error>> {
        let Some(issuer) = config.security.oidc.issuer.clone() else {
            return Ok(None);
        };
        let allow_http = config.security.oidc.allow_http;
        if !issuer.starts_with("https://") {
            if !allow_http {
                return Err(format!(
                    "MQTTD_OIDC_ISSUER must be https ({issuer}); MQTTD_OIDC_ALLOW_HTTP \
                     overrides for tests only"
                )
                .into());
            }
            warn!(%issuer, "INSECURE: OIDC issuer over plaintext http (MQTTD_OIDC_ALLOW_HTTP) — testing use only");
        }
        let Some(audience) = config.security.oidc.audience.clone() else {
            return Err(
                "MQTTD_OIDC_AUDIENCE is required with MQTTD_OIDC_ISSUER (ADR 0050: \
                 audience validation is not optional in OIDC mode)"
                    .into(),
            );
        };
        let mut oidc = mqtt_auth::oidc::OidcConfig::new(issuer.clone(), audience);
        if let Some(s) = config.security.oidc.max_stale_secs {
            oidc.max_stale = Duration::from_secs(s);
        }
        if let Some(c) = config.security.oidc.groups_claim.clone() {
            oidc.groups_claim = c;
        }
        oidc.require_at_jwt = config.security.oidc.require_at_jwt;
        let refresh =
            Duration::from_secs(config.security.oidc.jwks_refresh_secs.unwrap_or(300).max(5));
        Ok(Some(Self {
            config: oidc,
            issuer,
            allow_http,
            refresh,
        }))
    }
}

/// Build the OIDC-mode authenticator (ADR 0050) and spawn its JWKS fetch loop, once per
/// process. `None` when OIDC is not configured.
fn oidc_from_config(
    config: &Config,
    shutdown: tokio_util::sync::CancellationToken,
) -> Result<Option<Arc<mqtt_auth::oidc::OidcAuthenticator>>, Box<dyn std::error::Error>> {
    let Some(settings) = OidcSettings::from_config(config)? else {
        return Ok(None);
    };
    let (auth, hints) = mqtt_auth::oidc::OidcAuthenticator::new(settings.config);
    info!(issuer = %settings.issuer, refresh_s = settings.refresh.as_secs(), "OIDC token authentication enabled (ADR 0050); fail-closed until the first JWKS load");
    tokio::spawn(mqttd::oidc::run_fetch_loop(
        auth.clone(),
        settings.issuer,
        settings.allow_http,
        settings.refresh,
        hints,
        shutdown,
    ));
    Ok(Some(auth))
}

/// Assemble JWT validation options from the optional issuer/audience config.
fn jwt_config(config: &Config) -> mqtt_auth::token::TokenConfig {
    mqtt_auth::token::TokenConfig {
        issuer: config.security.jwt.issuer.clone(),
        audience: config.security.jwt.audience.clone(),
        ..Default::default()
    }
}

/// Per-session offline-queue bounds (ADR 0001 §6) from `MQTTD_MAX_QUEUED_MESSAGES`
/// and `MQTTD_QUEUE_OVERFLOW`. Bounded by default; an unparseable value is a
/// startup error rather than a silent fallback.
/// Build and spawn the routing hub with its session store, returning the command
/// sender. The store is the **durable, consensus-backed** backend by default
/// (ADR 0006/0007/0029): a lease group over the peer mesh replicates each persistent
/// session's log. `MQTTD_DURABLE_SESSIONS=0|false|off|no` opts out to the bounded
/// in-memory backend (ADR 0001 §6). The effective mode is loudly logged.
type HubHandle = (
    hub::HubTx,
    Arc<dyn SessionStore>,
    // The retained store the hub reads and writes, shared (not cloned) with the online
    // backup task so an export reads the live handle instead of opening a second one over
    // a locked data dir (ADR 0062 / ADR 0061).
    Option<Arc<dyn RetainedStore>>,
    Option<mqtt_cluster::durable_plane::DurablePlane>,
    // The lease-group driver task (durable mode only), so graceful shutdown can stop it
    // rather than leave it spinning against a shut-down raft (ADR 0019).
    Option<tokio::task::JoinHandle<()>>,
);

/// Log the durability posture at startup (#166). Ephemeral durability — durable ON with
/// no `MQTTD_DATA_DIR`, so the replicated state is only in RAM — is announced in the same
/// loud register as the other degraded modes (plaintext, unauthenticated gossip), because
/// logging it as a plain "DURABLE sessions enabled" line is a durability lie an operator
/// reads and trusts. Since issue #240 this branch only fires under the explicit opt-in
/// (`MQTTD_ALLOW_EPHEMERAL_DURABILITY`); without it the configuration refuses to start.
fn log_durability_mode(config: &Config, founder: bool, voter_cap: usize, failure_domains: usize) {
    if config.durability_is_ephemeral() {
        warn!(
            founder,
            voter_cap,
            "EPHEMERAL durability: durable sessions are ON but no MQTTD_DATA_DIR is set — \
             the replicated state lives only in MEMORY. A single node's loss is survived \
             (peers hold it), but a correlated restart of a quorum LOSES acknowledged \
             facts. Set MQTTD_DATA_DIR and mount a volume for real durability; this mode \
             is for development and tests (opted in via MQTTD_ALLOW_EPHEMERAL_DURABILITY \
             / [durable] allow_ephemeral, issue #240)."
        );
    } else {
        info!(
            founder,
            voter_cap,
            failure_domains,
            min_replicas = %config.durable.min_replicas,
            "DURABLE sessions enabled: consensus-backed replicated store (on disk)"
        );
    }
    // The write-floor posture, always stated (issue #239): it is ON by default now, so
    // silence would leave an operator guessing which of the two postures is live. Reached
    // only in durable mode (the sole caller is the `if durable` branch), which is also why
    // `resolve_write_floor` reports no floor at all with durable sessions off.
    match config.durable.min_replicas {
        MinReplicas::Majority => info!(
            floor = "majority",
            declared_members = config.runtime.ready_min_members,
            replication_factor = config.durable.replicas,
            "min-replicas write floor: DERIVED (issues #167, #239) — a placement group \
             holding fewer than a majority of the members this node knows about, CAPPED \
             at the replication factor, REFUSES durable writes (QoS>=1 acks withheld, \
             retained mutations queue) until capacity returns. That is no floor at all \
             while this node has never known a peer (a lone node stays fully operational) \
             and 2 copies once it knows it is part of a cluster of 2 or more — which the \
             write quorum already requires, so a one-at-a-time roll is unaffected. Because \
             of the cap it is 2 in a wider topology too: on 5 or 7 nodes a group down to 2 \
             copies still commits"
        ),
        MinReplicas::Count(1) => {
            if config.runtime.ready_min_members >= 2 {
                warn!(
                    declared_members = config.runtime.ready_min_members,
                    "min-replicas write floor DISABLED (durable.min_replicas = 1) on a \
                     node that declares it expects a mesh of \
                     {} members: a group degraded to one live member will ACK durable \
                     writes on a SINGLE copy, and one further node loss then loses \
                     acknowledged data. Remove the setting to restore the derived \
                     majority floor",
                    config.runtime.ready_min_members
                );
            } else {
                info!(
                    floor = 1,
                    "min-replicas write floor: OFF (durable.min_replicas = 1) — \
                     single-copy durable acks are accepted"
                );
            }
        }
        MinReplicas::Count(n) => info!(
            floor = n,
            "min-replicas write floor: ABSOLUTE — a placement group whose replica SET \
             shrinks below {n} members REFUSES durable writes (QoS>=1 acks withheld, \
             retained mutations queue) until capacity returns (issue #167). This bounds \
             the size of the set an append replicates over, NOT the number of copies the \
             commit waits for: the write quorum is len/2+1, so a floor of {n} over a \
             {n}-member set still acks once {} copies have the record",
            n / 2 + 1
        ),
    }
}

// One branch per durability mode, each a flat wiring block; long by mode count, not
// complexity (the same shape `start_client_listeners` carries).
#[allow(clippy::too_many_lines)]
async fn start_hub(
    config: &Config,
    node_id: &NodeId,
    placement: &Arc<RwLock<Placement>>,
    metrics: &Arc<mqtt_observability::metrics::Metrics>,
    brownout_status: &Arc<mqttd::health::BrownoutStatus>,
    session_quarantine: &Arc<mqttd::health::SessionQuarantine>,
    ingress: &Arc<mqttd::ingress::IngressCredit>,
) -> Result<HubHandle, Box<dyn std::error::Error>> {
    // Claim the data directory for this node (ADR 0018 phase 5): refuse to open another
    // node's persistent state, before any store touches disk.
    if let Some(dir) = &config.node.data_dir {
        mqtt_storage::data_dir::guard_data_dir(dir, &node_id.0)?;
    }
    // Durable is the **default** (ADR 0029): the consensus-backed replicated store is on
    // unless explicitly opted out. `0/false/off/no` selects the lightweight in-memory store.
    let durable = config.durable.enabled;
    // Cluster-configured = peer networking is set up. Told to the hub explicitly
    // (0043-P4 exhibit ②): a restarted cluster node sees a single-member ring for
    // its first moments, and judging "clustered" by live membership would switch
    // every cluster honesty gate off exactly while its view is most incomplete.
    let cluster_configured = config.cluster.peer_bind.is_some()
        || !config.cluster.peers.is_empty()
        || config.cluster.swim.bind.is_some()
        || !config.cluster.swim.seeds.is_empty();
    if durable {
        // A node started with no SWIM seeds is the cluster founder — only it
        // bootstraps the lease group (ADR 0007 §2). Exactly one founder per cluster.
        let founder = config.cluster.swim.seeds.is_empty();
        // Persist the lease store and follower replica copy on disk when a data dir
        // is set (ADR 0018 phases 2–3): the lease vote/assignments and the replicated
        // session log survive a restart (restoring Raft safety and full-cluster-restart
        // durability). Without it the durable plane is in-memory (rebuilds from peers) —
        // reachable only through the explicit MQTTD_ALLOW_EPHEMERAL_DURABILITY opt-in
        // since issue #240; `Config::validate()` refuses the combination otherwise.
        let data_dir = config.node.data_dir.clone();
        // Bound the lease-consensus voter set (ADR 0021): at most `N` members vote, the
        // rest join as learners that still receive the lease log. Default 5 (recommend
        // odd); decouples consensus cost from cluster size. `validate()` guarantees ≥ 1.
        let voter_cap = config.durable.lease_voters as usize;
        // Failure-domain topology (ADR 0016 T4): spread the bounded voter set across racks/zones.
        let domains: std::collections::BTreeMap<NodeId, String> = config
            .node
            .failure_domains
            .iter()
            .map(|(node, domain)| (NodeId(node.clone()), domain.clone()))
            .collect();
        log_durability_mode(config, founder, voter_cap, domains.len());
        // ADR 0073: the scale-out ownership flag, shared by the durable driver
        // (widens placement), the plane (readiness), and the hub (the capability
        // sweep that computes it). Starts false; the hub raises it only once every
        // member advertises peer proto >= 8 AND the operator kept the default
        // `durable.ownership_domain = "members"`.
        let ownership_domain_all = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // ADR 0076 T2 (amended): the replica store is ONE file unless an
        // operator explicitly pins `MQTTD_STORE_SHARDS`.
        //
        // The ADR proposed calibrating K at first boot and sharding by default.
        // Measurement rejected it: after ADR 0075 the group-commit writer turns
        // in-flight work into BATCH DEPTH, and sharding divides that depth by K
        // while the device multiplies its barrier rate by only P(K) — so
        // throughput scales by P(K)/K, which is < 1 on every volume measured
        // (P(2)≈1.7, P(4)≈2.3). Sharding pays only where a device serves K
        // genuinely independent queues. So the layout stays K=1 and the probe's
        // job is to SAY what this volume's P(K) is (below), not to act on it.
        let store_shards = data_dir.as_deref().map(Path::new).and_then(|dir| {
            let pin = std::env::var("MQTTD_STORE_SHARDS").ok()?;
            if !mqtt_cluster::cluster_log::ReplicaState::is_fresh(dir) {
                tracing::warn!(
                    "MQTTD_STORE_SHARDS is set but this data dir already holds a replica \
                     store — its committed layout stands (a reshard moves committed data \
                     and is never implicit, ADR 0076 T2)"
                );
                return None;
            }
            match pin
                .parse::<usize>()
                .ok()
                .filter(|k| (1..=mqtt_cluster::cluster_log::R_MAX_SHARDS).contains(k))
            {
                Some(1) => None,
                Some(k) => {
                    tracing::warn!(
                        shards = k,
                        "MQTTD_STORE_SHARDS pins this FRESH store to {k} shards. This is \
                         EXPERIMENTAL and measured SLOWER than the single-file default on \
                         every volume tested (throughput scales P(K)/K; see ADR 0076 T2). \
                         Take it only on a device that serves K independent queues, and \
                         only with your own A/B in hand. K is committed for the life of \
                         this data dir",
                    );
                    Some(k)
                }
                None => {
                    tracing::warn!(
                        value = %pin, max = mqtt_cluster::cluster_log::R_MAX_SHARDS,
                        "MQTTD_STORE_SHARDS is not a shard count in 1..=max — ignoring it; \
                         the store stays a single file"
                    );
                    None
                }
            }
        });
        // ADR 0078: the replica store's engine. Unset, a fresh data dir gets the
        // segment log and an existing store keeps its engine (1.3.0): an upgrade from
        // 1.2 changes nothing on disk. `MQTTD_REPLICA_STORE=log` imports an existing
        // redb store once, and there is no way back from it.
        let replica_store = if let Ok(v) = std::env::var("MQTTD_REPLICA_STORE") {
            let chosen = v
                .parse::<mqtt_cluster::cluster_log::StoreBackend>()
                .unwrap_or_else(|e| {
                    tracing::error!("MQTTD_REPLICA_STORE: {e}");
                    std::process::exit(2);
                });
            info!(store = ?chosen, "replica store set by MQTTD_REPLICA_STORE (ADR 0078)");
            chosen
        } else {
            let (chosen, why) = mqtt_cluster::cluster_log::StoreBackend::for_data_dir(
                data_dir.as_deref().map(Path::new),
            );
            info!(store = ?chosen, "replica store (ADR 0078): {why}");
            chosen
        };
        // ADR 0080: set while every member can apply the lease group's
        // replication-factor commands. The hub keeps it current; the lease leader
        // reads it before founding a fresh cluster's factor.
        let replication_capable = Arc::new(std::sync::atomic::AtomicBool::new(false));
        info!(
            replicas = config.durable.replicas,
            "replication factor: a NEW cluster this node founds keeps {} copies of each \
             durable group; every node follows the cluster's committed factor, and a \
             cluster founded before ADR 0080 runs at 3",
            config.durable.replicas
        );
        if config.durable.replicas > 2 && config.durable.replicas.is_multiple_of(2) {
            warn!(
                replicas = config.durable.replicas,
                "durable.replicas is even: {} copies need {} acks and still tolerate only {} \
                 failure(s), the same as {} copies — a copy's storage and replication for no \
                 added fault tolerance (ADR 0080 §2)",
                config.durable.replicas,
                config.durable.replicas / 2 + 1,
                (config.durable.replicas - 1) / 2,
                config.durable.replicas - 1
            );
        }
        let (store, durable_retained, plane, driver) =
            mqtt_cluster::durable_node::build_durable_node_with(
                node_id.clone(),
                placement.clone(),
                founder,
                voter_cap,
                &domains,
                data_dir.as_deref().map(Path::new),
                None, // no commit-latency fault injection in production (ADR 0026)
                config.durable.allow_relaxed_publish, // ADR 0072 operator opt-in
                ownership_domain_all.clone(),
                store_shards,  // ADR 0076 T2, fresh stores only
                replica_store, // ADR 0078
                Some(mqtt_cluster::lease_assign::Founding::new(
                    config.durable.replicas,
                    replication_capable.clone(),
                )),
            )
            .await;
        // Keep a plane clone for the health endpoint's lease-group readiness signal.
        let plane_for_health = plane.clone();
        let retained_handle: Option<Arc<dyn RetainedStore>> = match &data_dir {
            Some(dir) => Some(persistent_retained(dir)?), // ADR 0018 phase 4
            None => None,
        };
        // ADR 0093 Amendment 5: one retained cache for the node's shards, in memory when
        // there is no data dir.
        let shared_retained = shared_memory_retained(config, retained_handle.as_ref());
        let members = config.durable.ownership_domain == OwnershipDomain::Members;
        let read_back = backlog_read_back(config, true);
        let hub_tx = start_shards(
            config,
            cluster_configured,
            metrics,
            brownout_status,
            session_quarantine,
            ingress,
            || {
                hub::Hub::with_config_and_placement(
                    node_id.clone(),
                    store.clone(),
                    Some(placement.clone()),
                )
                .0
            },
            |hub| {
                hub.set_replication_capable(replication_capable.clone());
                hub.set_ownership_domain(ownership_domain_all.clone(), members);
                hub.attach_durable_plane(plane.clone());
                // The replicated log keeps a persistent session's messages: past the
                // backlog bound they are read back from it unless configured otherwise
                // (ADR 0041 decision 2, `limits.backlog_overflow`).
                hub.set_backlog_read_back(read_back);
                // Durable retained (ADR 0037): retained mutations also commit through the
                // topic's group lease-owner, so retained state converges instead of
                // diverging.
                hub.attach_durable_retained(durable_retained.clone());
                if let Some(retained) = retained_handle.as_ref().or(shared_retained.as_ref()) {
                    hub.attach_retained_store(retained.clone());
                }
            },
        )?;
        Ok((
            hub_tx,
            store,
            retained_handle,
            Some(plane_for_health),
            Some(driver),
        ))
    } else if let Some(dir) = config.node.data_dir.clone() {
        // Single-node **persistent** sessions (ADR 0018 phase 1): the session log is
        // backed by an on-disk redb database, so sessions, subscriptions, the QoS-2
        // dedup window and offline queues survive a restart. Not replicated — use
        // durable sessions for cluster (quorum) durability.
        let path = std::path::Path::new(&dir).join("sessions.redb");
        info!(
            path = %path.display(),
            "PERSISTENT sessions: on-disk durable store (ADR 0018; single-node, not replicated)"
        );
        let log = PersistentLog::open(&path)?;
        let store: Arc<dyn SessionStore> = Arc::new(ReplicatedSessionStore::with_limits(
            log,
            queue_limits_from_config(config)?,
        ));
        // #241's `wire_hub` does the metrics/brownout wiring for all three arms (it exists
        // precisely so a knob cannot be wired into two of the three); the local binding stays
        // because this arm returns the retained handle for the backup exporter (#249).
        let retained = persistent_retained(&dir)?; // ADR 0018 phase 4
        let read_back = backlog_read_back(config, true);
        let hub_tx = start_shards(
            config,
            cluster_configured,
            metrics,
            brownout_status,
            session_quarantine,
            ingress,
            || {
                hub::Hub::with_config_and_placement(
                    node_id.clone(),
                    store.clone(),
                    Some(placement.clone()),
                )
                .0
            },
            |hub| {
                hub.attach_retained_store(retained.clone());
                // The on-disk log keeps a persistent session's messages: past the backlog
                // bound they are read back from it unless configured otherwise (ADR 0041
                // decision 2, `limits.backlog_overflow`).
                hub.set_backlog_read_back(read_back);
            },
        )?;
        Ok((hub_tx, store, Some(retained), None, None))
    } else {
        let store: Arc<dyn SessionStore> = Arc::new(MemorySessionStore::with_limits(
            queue_limits_from_config(config)?,
        ));
        let shared_retained = shared_memory_retained(config, None);
        let read_back = backlog_read_back(config, false);
        let hub_tx = start_shards(
            config,
            cluster_configured,
            metrics,
            brownout_status,
            session_quarantine,
            ingress,
            || {
                hub::Hub::with_config_and_placement(
                    node_id.clone(),
                    store.clone(),
                    Some(placement.clone()),
                )
                .0
            },
            |hub| {
                if let Some(retained) = &shared_retained {
                    hub.attach_retained_store(retained.clone());
                }
                // The log is RAM here: drop-oldest unless `limits.backlog_overflow` asks
                // for read-back, which holds a slow subscriber's surplus in memory up to
                // `limits.max_queued_messages` per session (ADR 0041, 2026-12-14).
                hub.set_backlog_read_back(read_back);
            },
        )?;
        Ok((hub_tx, store, None, None, None))
    }
}

/// Apply a restore-from-backup before any client listener binds (ADR 0062).
///
/// The order is the safety property. The plan is parsed, digest-verified and
/// coverage-checked FIRST (so a bad set of files costs nothing), then the node waits for
/// the durable plane to converge — a cluster restore must place sessions by the CONVERGED
/// ring, not by the single-member view a node has in its first seconds — and only then
/// writes, through the ordinary store API. Any failure returns an error, which exits the
/// process non-zero: a broker serving a partial import is the state this refuses.
// A wiring seam with one call site and named handles, like `start_health`. Linear by design:
// verify, wait, import, stamp, report — the ORDER is the safety property, so it reads as one
// sequence rather than as helpers a reader has to reassemble.
#[allow(clippy::too_many_arguments, clippy::ref_option, clippy::too_many_lines)]
async fn run_restore(
    from: &str,
    config: &Config,
    store: &Arc<dyn SessionStore>,
    hub_tx: &hub::HubTx,
    status: &Arc<mqttd::backup::BackupStatus>,
    metrics: &Arc<mqtt_observability::metrics::Metrics>,
    plane: &Option<mqtt_cluster::durable_plane::DurablePlane>,
    placement: &Arc<RwLock<Placement>>,
) -> Result<(), Box<dyn std::error::Error>> {
    status.set_restore(1, Some(format!("importing from {from}")));
    metrics.set_restore_state(1);
    let fail =
        |status: &Arc<mqttd::backup::BackupStatus>, e: String| -> Box<dyn std::error::Error> {
            status.set_restore(3, Some(e.clone()));
            metrics.set_restore_state(3);
            e.into()
        };

    let coverage = if config.backup.restore_partial_accept_data_loss {
        warn!(
            "restore: backup.restore_partial_accept_data_loss is SET — a set missing a \
             cluster member's export will be imported anyway, FORFEITING that node's \
             sessions. Unset it unless a node's data and its export are both permanently gone"
        );
        mqttd::backup::Coverage::PartialAcceptDataLoss
    } else {
        mqttd::backup::Coverage::Complete
    };
    let plan = match mqttd::backup::load_with(std::path::Path::new(from), coverage) {
        Ok(plan) => plan,
        Err(e) => return Err(fail(status, e)),
    };
    info!(
        files = plan.files.len(),
        superseded = plan.superseded.len(),
        sessions = plan.sessions.len(),
        retained = plan.retained.len(),
        cleared = plan.cleared_topics.len(),
        partial = plan.is_partial(),
        set_sha256 = %plan.set_sha256,
        "restore: verified backup set (format, digest, one generation per node, single \
         cluster, coverage); waiting for the durable plane before importing (ADR 0062)"
    );

    // Wait for readiness: a durable restore that ran against an unconverged ring would
    // place sessions on this node that the settled ring owns elsewhere.
    let deadline =
        std::time::Instant::now() + Duration::from_secs(config.backup.restore_timeout_secs);
    if let Some(plane) = plane {
        loop {
            let members = placement
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .member_count();
            if plane.lease_group_ready() && members >= config.runtime.ready_min_members {
                break;
            }
            if std::time::Instant::now() >= deadline {
                return Err(fail(
                    status,
                    format!(
                        "restore: the durable plane did not become ready within {}s \
                         (backup.restore_timeout_secs) — lease_group_ready={}, members={} of \
                         the {} runtime.ready_min_members asks for; nothing was imported. A \
                         cluster restore needs every node up so sessions are placed by the \
                         settled ring",
                        config.backup.restore_timeout_secs,
                        plane.lease_group_ready(),
                        placement
                            .read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .member_count(),
                        config.runtime.ready_min_members,
                    ),
                ));
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    let sink = HubRetainedSink {
        hub: hub_tx.clone(),
        timeout: Duration::from_secs(config.backup.restore_timeout_secs),
        warn_every: RESTORE_RETAINED_WARN_EVERY,
    };
    let report = match mqttd::backup::apply(&plan, store, &sink).await {
        Ok(report) => report,
        Err(e) => return Err(fail(status, e)),
    };
    if let Some(dir) = &config.node.data_dir {
        // The stamp is also this node's licence to reboot: its next start reads it, sees the
        // import already happened, and starts normally instead of refusing (ADR 0062).
        if let Err(e) =
            mqttd::backup::write_restored_stamp(std::path::Path::new(dir), from, &plan, &report)
        {
            warn!(
                error = %e,
                "restore succeeded but the provenance stamp could not be written — WITHOUT it \
                 this node's next start will refuse (the data dir holds stores with nothing to \
                 explain them). Fix the volume's permissions before restarting"
            );
        }
    }
    info!(
        sessions = report.sessions,
        queued = report.queued,
        retained = report.retained,
        retained_cleared = plan.cleared_topics.len(),
        retained_expired = report.retained_expired,
        already_present = report.already_present,
        skipped_not_owner = report.skipped_not_owner,
        imported = ?report.imported_clients,
        skipped = ?report.skipped_clients,
        partial = plan.is_partial(),
        forfeited_nodes = ?plan.forfeited_nodes,
        forfeited_clients = ?plan.forfeited_clients,
        "restore complete (ADR 0062): sessions this node owns were imported; keys owned by \
         other nodes are imported by THEIR restore of the same files"
    );
    status.set_restore(
        2,
        Some(if plan.is_partial() {
            format!(
                "PARTIAL (data forfeited): {} sessions, {} queued, {} retained; missing nodes \
                 {:?}; forfeited sessions {}",
                report.sessions,
                report.queued,
                report.retained,
                plan.forfeited_nodes,
                plan.forfeited_clients.len()
            )
        } else {
            format!(
                "{} sessions, {} queued, {} retained",
                report.sessions, report.queued, report.retained
            )
        }),
    );
    metrics.set_restore_state(2);
    Ok(())
}

/// Write a restored retained value through the HUB as RETAINED STATE — never as a publish.
///
/// A retained mutation must commit through its topic's group lease-owner (ADR 0037) or it
/// would not converge across the cluster; that path lives in the hub, so the import uses it.
/// It goes through [`hub::HubCommand::RestoreRetained`] rather than `Publish { retain: true }`
/// because a publish also FANS OUT: it appends to every durable offline session whose
/// restored subscription matches the topic — no client listener need be bound for that — so
/// the restore would inject messages that were in no export, once per node, at whatever
/// `QoS` the subscription granted. Retained state is written as retained state; the only
/// outward traffic is the token-carrying fan-out to peer caches.
struct HubRetainedSink {
    hub: hub::HubTx,
    /// How long one retained write may wait for the hub's answer before the restore fails
    /// (`backup.restore_timeout_secs`, issue #799). Without it a stalled commit, like the
    /// retained-handoff deadlock of #739, left the node `in-progress` forever with nothing
    /// logged.
    timeout: Duration,
    /// How often a write that is still waiting logs a warning naming its topic.
    warn_every: Duration,
}

/// How often a retained write still waiting on the hub says so (issue #799).
const RESTORE_RETAINED_WARN_EVERY: Duration = Duration::from_secs(15);

#[async_trait::async_trait]
impl mqttd::backup::RetainedSink for HubRetainedSink {
    async fn publish(
        &self,
        record: &mqttd::backup::RetainedRecord,
        message_expiry: Option<u32>,
    ) -> Result<(), String> {
        let message = mqttd::backup::retained_message(record)?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.hub
            .send(hub::HubCommand::RestoreRetained {
                topic: message.topic.clone(),
                payload: message.payload.clone(),
                qos: message.qos,
                message_expiry,
                app: message.app.clone(),
                done: tx,
            })
            .map_err(|_| "restore: the hub is gone".to_string())?;
        // Bounded and visible (issue #799): warn while the write waits, fail at the deadline.
        let started = std::time::Instant::now();
        let deadline = tokio::time::Instant::now() + self.timeout;
        tokio::pin!(rx);
        let answer = loop {
            let tick = (tokio::time::Instant::now() + self.warn_every).min(deadline);
            match tokio::time::timeout_at(tick, &mut rx).await {
                Ok(answer) => break answer,
                Err(_) if tokio::time::Instant::now() >= deadline => {
                    return Err(format!(
                        "restore: retained topic {:?} got no answer from the hub within {}s \
                         (backup.restore_timeout_secs); the retained commit stalled, so the \
                         restore stops here rather than hang. Nothing after this topic was \
                         imported",
                        message.topic,
                        self.timeout.as_secs()
                    ));
                }
                Err(_) => warn!(
                    topic = %message.topic,
                    waited_secs = started.elapsed().as_secs(),
                    limit_secs = self.timeout.as_secs(),
                    "restore: a retained write is still waiting for its durable commit"
                ),
            }
        };
        match answer {
            Ok(mqttd::hub::PublishOutcome::Accepted) => Ok(()),
            Ok(mqttd::hub::PublishOutcome::Refused(r)) => Err(format!(
                "restore: retained topic {:?} was REFUSED ({r:?}) — nothing further was \
                 imported. A quota or watermark that refuses a restore must be raised \
                 before retrying, not worked around",
                message.topic
            )),
            Err(_) => Err(format!(
                "restore: retained topic {:?} was never answered by the hub — the retained \
                 write failed or its authority commit was dropped; nothing further was imported",
                message.topic
            )),
        }
    }
}

/// Read the retained set for an export through the HUB, so each value comes paired with the
/// `(epoch, offset)` convergence token that decides which of two nodes' exports of a topic
/// is the later one — and with live tombstones, which exist in no cache (ADR 0062).
///
/// The hub is a single-threaded actor, so the pair is an atomic cut. The timeout is the
/// honesty: a hub too busy to answer produces a failed run (the RPO alert fires) rather than
/// an export that quietly waits forever or ships values with no ordering evidence.
struct HubRetainedSource {
    hub: hub::HubTx,
}

/// How long the exporter waits for the hub's retained snapshot before failing the run.
const RETAINED_SNAPSHOT_TIMEOUT: Duration = Duration::from_mins(1);

#[async_trait::async_trait]
impl mqttd::backup::RetainedSource for HubRetainedSource {
    async fn snapshot(&self) -> Result<Vec<mqttd::backup::RetainedSnapshotEntry>, String> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.hub
            .send(hub::HubCommand::RetainedExportSnapshot { done: tx })
            .map_err(|_| "backup: the hub is gone; no retained snapshot".to_string())?;
        let entries = tokio::time::timeout(RETAINED_SNAPSHOT_TIMEOUT, rx)
            .await
            .map_err(|_| {
                format!(
                    "backup: the hub did not answer the retained snapshot within {}s; nothing \
                     was written",
                    RETAINED_SNAPSHOT_TIMEOUT.as_secs()
                )
            })?
            .map_err(|_| "backup: the hub dropped the retained snapshot request".to_string())??;
        Ok(entries
            .into_iter()
            .map(|(message, token)| mqttd::backup::RetainedSnapshotEntry { message, token })
            .collect())
    }
}

/// One in-memory retained store for the node's shards when there is more than one and
/// no other store (ADR 0093 Amendment 5): a subscriber on one shard replays what was
/// retained through another. `None` with one shard, which keeps its own, as it always
/// has, or with a store already given.
fn shared_memory_retained(
    config: &Config,
    given: Option<&Arc<dyn RetainedStore>>,
) -> Option<Arc<dyn RetainedStore>> {
    (config.node.hub_shards > 1 && given.is_none())
        .then(|| Arc::new(mqtt_storage::MemoryRetainedStore::new()) as Arc<dyn RetainedStore>)
}

/// Build the on-disk retained-message store at `<dir>/retained.redb` (ADR 0018 phase 4),
/// so retained messages survive a restart.
fn persistent_retained(dir: &str) -> Result<Arc<dyn RetainedStore>, Box<dyn std::error::Error>> {
    let path = Path::new(dir).join("retained.redb");
    Ok(Arc::new(PersistentRetainedStore::open(path)?))
}

/// Start the health endpoint server from `MQTTD_HEALTH_BIND` (no-op when unset).
/// `/livez` reports hub liveness; `/readyz` additionally requires the mesh to have
/// at least `MQTTD_READY_MIN_MEMBERS` members (default 1) and, when durable sessions
/// are on, the lease group to be ready (a leader exists and this node is a voter).
#[allow(clippy::too_many_arguments)] // a wiring seam: one call site, named handles
async fn start_health(
    config: &Config,
    hub_tx: &hub::HubTx,
    placement: &Arc<RwLock<Placement>>,
    durable_plane: Option<mqtt_cluster::durable_plane::DurablePlane>,
    metrics: Arc<mqtt_observability::metrics::Metrics>,
    node_id: &NodeId,
    cluster_identity: &Arc<mqtt_cluster::cluster_identity::ClusterIdentity>,
    brownout_status: &Arc<mqttd::health::BrownoutStatus>,
    session_quarantine: &Arc<mqttd::health::SessionQuarantine>,
    store_snapshot: &Arc<mqttd::store_watch::StoreSnapshot>,
    config_stamp: &Arc<mqttd::reload::ConfigStamp>,
    swim_key_fps: &Arc<std::sync::OnceLock<Vec<String>>>,
    backup_status: &Arc<mqttd::backup::BackupStatus>,
    startup_complete: &Arc<std::sync::atomic::AtomicBool>,
    refound_evidence: Option<Arc<std::sync::atomic::AtomicBool>>,
    swim_isolated: Option<Arc<std::sync::atomic::AtomicBool>>,
    store_probe: Arc<mqttd::store_probe::ProbeSlot>,
    writer_stats: Option<Arc<mqtt_cluster::durable_plane::WriterStats>>,
    store_shards: Option<usize>,
    cordon: Arc<std::sync::atomic::AtomicBool>,
) -> Result<
    (
        Arc<std::sync::atomic::AtomicBool>,
        Arc<std::sync::OnceLock<Arc<mqtt_cluster::decommission::DrainStatus>>>,
        mqttd::health::HealthState,
    ),
    Box<dyn std::error::Error>,
> {
    let health_bind = config.listeners.health_bind.clone();
    let metrics_bind = config.listeners.metrics_bind.clone();
    // `validate()` guarantees ready_min_members ≥ 1.
    let min_members = config.runtime.ready_min_members;
    // One state serves both binds: health endpoints plus `/metrics` (ADR 0020).
    let state = mqttd::health::HealthState::new(
        hub_tx.clone(),
        Some(placement.clone()),
        durable_plane,
        min_members,
    )
    .with_metrics(metrics)
    .with_write_elision_ms(config.durable.write_elision_ms)
    .with_startup_complete(startup_complete.clone())
    // /statusz (ADR 0054): the structured operator-facing state body; the cluster
    // identity fills its founder flag and (once known) cluster_id.
    .with_status(
        node_id.0.clone(),
        cluster_identity.clone(),
        brownout_status.clone(),
        config_stamp.clone(),
        swim_key_fps.clone(),
        config
            .node
            .data_dir
            .as_ref()
            .map(|_| store_snapshot.clone()),
    );
    // Re-found self-quarantine (issue #92 follow-up): a node that minted an identity
    // this boot AND then hears gossip from another cluster refuses to serve.
    // Online backup + restore (ADR 0062): the export's age on /statusz, and a NotReady
    // /readyz for as long as a restore is importing (its client listeners are not bound).
    let state = state.with_backup_status(backup_status.clone());
    let state = match refound_evidence {
        Some(evidence) => state.with_refound_guard(evidence),
        None => state,
    };
    let state = state.with_store_probe(store_probe, writer_stats);
    let state = match store_shards {
        Some(shards) => state.with_store_shards(shards),
        None => state,
    };
    let state = match swim_isolated {
        Some(flag) => state.with_swim_isolated(flag),
        None => state,
    };
    let state = state
        .with_cordon(cordon)
        .with_session_quarantine(session_quarantine.clone());
    // The state is built even with neither server bound: the admin API (ADR 0081)
    // answers `/admin/v1/node` from it, and the caller's shutdown path reads its handles.
    let draining = state.draining_handle();
    let decommission = state.decommission_slot();
    if let Some(bind) = &health_bind {
        let listener = TcpListener::bind(bind).await?;
        info!(%bind, min_members, "serving health endpoints (/livez, /readyz, /healthz, /metrics)");
        tokio::spawn(mqttd::health::serve(listener, state.clone()));
    }
    // An optional separate bind to isolate the metrics scrape from the health probes.
    if let Some(bind) = &metrics_bind {
        if Some(bind) != health_bind.as_ref() {
            let listener = TcpListener::bind(bind).await?;
            info!(%bind, "serving /metrics on a separate bind (ADR 0020)");
            tokio::spawn(mqttd::health::serve(listener, state.clone()));
        }
    }
    Ok((draining, decommission, state))
}

/// The admin plane's TLS material (ADR 0081), built from one config: the listener's
/// acceptor (its certificate, admitting the admin client CA and, on a cluster node, the
/// cluster CA), the cluster-CA check behind the `peer` role, and the connector this node
/// presents to its peers' admin listeners.
struct AdminTlsMaterial {
    acceptor: tokio_rustls::TlsAcceptor,
    cluster_ca: Option<tls::ChainCheck>,
    connector: Option<tokio_rustls::TlsConnector>,
}

fn admin_tls_material(config: &Config) -> Result<AdminTlsMaterial, String> {
    let admin = &config.admin;
    // `Config::validate` refuses a bind without these; this is the same refusal, typed.
    let (Some(cert), Some(key), Some(client_ca)) = (&admin.cert, &admin.key, &admin.client_ca)
    else {
        return Err("admin.bind needs admin.cert, admin.key and admin.client_ca".into());
    };
    let peer_tls = &config.cluster.peer_tls;
    let cluster_ca = peer_tls.ca.as_deref().map(Path::new);
    let mut cas = vec![Path::new(client_ca)];
    cas.extend(cluster_ca);
    let acceptor =
        tls::admin_acceptor(Path::new(cert), Path::new(key), &cas).map_err(|e| e.to_string())?;
    let cluster_ca = cluster_ca
        .map(tls::ChainCheck::new)
        .transpose()
        .map_err(|e| format!("cluster CA: {e}"))?;
    // The cluster view (ADR 0081 §2): ask peers' admin listeners, presenting this node's
    // cluster certificate (admitted there as the `peer` role), trusting whichever of the
    // admin or cluster CA issued their server certificates.
    let connector = match (&peer_tls.ca, &peer_tls.cert, &peer_tls.key) {
        (Some(ca), Some(node_cert), Some(node_key)) => Some(
            tls::client_connector_multi(
                &[Path::new(client_ca), Path::new(ca)],
                Path::new(node_cert),
                Path::new(node_key),
            )
            .map_err(|e| format!("peer connector: {e}"))?,
        ),
        _ => None,
    };
    Ok(AdminTlsMaterial {
        acceptor,
        cluster_ca,
        connector,
    })
}

/// The live admin TLS cells (ADR 0081 T18): read per handshake and per request, swapped by
/// a reload.
struct AdminTls {
    acceptor: tokio::sync::watch::Receiver<tokio_rustls::TlsAcceptor>,
    cluster_ca: mqttd::admin::ClusterCaSlot,
    connector: Option<mqttd::admin::cluster::ConnectorSlot>,
}

/// Build the admin TLS from `config` when `admin.bind` is set, and register its rebuild
/// with the reloader: a reload re-reads the certificate, key and CAs from the live config
/// and swaps them in only if every build of that reload succeeded. `None` without a bind.
fn prepare_admin_tls(
    config: &Config,
    live_config: &Arc<RwLock<Config>>,
    reloader: &mut mqttd::reload::Reloader,
) -> Result<Option<AdminTls>, Box<dyn std::error::Error>> {
    if config.admin.bind.is_none() {
        return Ok(None);
    }
    let same_file = |a: &Path, b: &Path| match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => a == b,
    };
    if let (Some(cluster_ca), Some(client_ca)) =
        (&config.cluster.peer_tls.ca, &config.admin.client_ca)
    {
        if same_file(Path::new(cluster_ca), Path::new(client_ca)) {
            warn!(
                "admin.client_ca is the cluster CA: every certificate it issued that is in no \
                 admin role list is admitted as the read-only peer role instead of refused. \
                 Use a dedicated admin CA (HARDENING H-7.7)"
            );
        }
    }
    let initial = admin_tls_material(config)?;
    let (acceptor_tx, acceptor) = tokio::sync::watch::channel(initial.acceptor);
    let cluster_ca: mqttd::admin::ClusterCaSlot =
        Arc::new(RwLock::new(initial.cluster_ca.map(Arc::new)));
    let connector = initial
        .connector
        .map(|c| Arc::new(RwLock::new(c)) as mqttd::admin::cluster::ConnectorSlot);
    let acceptor_tx = Arc::new(acceptor_tx);
    let (live, ca_slot, conn_slot) = (live_config.clone(), cluster_ca.clone(), connector.clone());
    reloader.attach_admin_tls(move || {
        let config = live
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let m = admin_tls_material(&config)?;
        let (tx, ca_slot, conn_slot) = (acceptor_tx.clone(), ca_slot.clone(), conn_slot.clone());
        Ok(Box::new(move || {
            let _ = tx.send(m.acceptor);
            *ca_slot
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = m.cluster_ca.map(Arc::new);
            // Whether this node reaches its peers at all is fixed at startup; a reload
            // rotates the certificate it presents.
            if let (Some(slot), Some(c)) = (conn_slot, m.connector) {
                *slot
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = c;
            }
        }) as Box<dyn FnOnce() + Send>)
    });
    Ok(Some(AdminTls {
        acceptor,
        cluster_ca,
        connector,
    }))
}

/// Start the admin API listener (ADR 0081) when `admin.bind` is set; a no-op otherwise.
/// Its TLS trusts the admin client CA and, on a cluster node, the cluster CA — the latter
/// only so peers can read each other's state (the `peer` role). The TLS material comes
/// from [`prepare_admin_tls`], so a reload rotates it.
#[allow(clippy::too_many_arguments)] // a wiring seam: one call site, named handles
async fn start_admin(
    config: &Config,
    admin_tls: Option<AdminTls>,
    node_id: &NodeId,
    health: mqttd::health::HealthState,
    live_config: &Arc<RwLock<Config>>,
    audit: Arc<dyn mqtt_observability::AuditSink>,
    sessions: mqttd::admin::sessions::SessionAccess,
    authz: mqttd::admin::authz::LiveAuthorizer,
    reload: mqttd::admin::config::ReloadAccess,
    cordon: Arc<std::sync::atomic::AtomicBool>,
    rules: Option<mqttd::admin::rules::RulesAccess>,
) -> Result<(), Box<dyn std::error::Error>> {
    let admin = &config.admin;
    let (Some(bind), Some(admin_tls)) = (&admin.bind, admin_tls) else {
        return Ok(());
    };
    let peers = admin_tls.connector.is_some();
    let mut state =
        mqttd::admin::AdminState::new(node_id.0.clone(), health, live_config.clone(), audit)
            .with_sessions(sessions)
            .with_authorizer(authz)
            .with_reload(reload)
            .with_cordon(cordon)
            .with_cluster_ca_slot(admin_tls.cluster_ca);
    if let Some(rules) = rules {
        state = state.with_rules(rules);
    }
    if let Some(connector) = admin_tls.connector {
        let port = match admin.peer_port {
            Some(port) => port,
            None => bind
                .rsplit_once(':')
                .and_then(|(_, p)| p.parse().ok())
                .ok_or_else(|| format!("admin.bind {bind} has no port"))?,
        };
        state = state.with_peers(mqttd::admin::cluster::PeerAccess::with_slot(
            connector,
            mqttd::admin::cluster::PeerAccess::same_host(port),
        ));
    }
    let listener = TcpListener::bind(bind).await?;
    info!(
        %bind,
        viewers = admin.viewers.len(),
        operators = admin.operators.len(),
        rules_writers = config.rules.admin_writers.len(),
        peers,
        "serving the admin API (mTLS; ADR 0081)"
    );
    // A writer configured for a file the broker cannot replace: say so now, not at the
    // first write (ADR 0084). A reload says it again (`apply_live_config`).
    if let Some(line) = mqttd::admin::rules::unwritable_warning(&config.rules) {
        warn!("{line}");
    }
    tokio::spawn(mqttd::admin::serve_reloadable(
        listener,
        admin_tls.acceptor,
        state,
    ));
    Ok(())
}

/// Whether a persistent session past its backlog bound reads back from its log
/// (`limits.backlog_overflow`, ADR 0041 0041-T19) on a store arm whose default is
/// `default`. `validate()` already constrains the value to drop-oldest|read-back.
fn backlog_read_back(config: &Config, default: bool) -> bool {
    let on = match config.limits.backlog_overflow.as_deref() {
        Some("read-back") => true,
        Some("drop-oldest") => false,
        _ => default,
    };
    info!(
        backlog_overflow = if on { "read-back" } else { "drop-oldest" },
        "persistent sessions past the flow-control backlog bound"
    );
    on
}

fn queue_limits_from_config(config: &Config) -> Result<QueueLimits, Box<dyn std::error::Error>> {
    let mut limits = QueueLimits::default();
    if let Some(max) = config.limits.max_queued_messages {
        limits.max_messages = usize::try_from(max)
            .map_err(|_| format!("limits.max_queued_messages is too large: {max}"))?;
    }
    // `validate()` already constrains the enum to drop-oldest|reject-newest; the fallthrough
    // stays as defence in depth.
    if let Some(raw) = &config.limits.queue_overflow {
        limits.overflow = match raw.as_str() {
            "drop-oldest" => OverflowPolicy::DropOldest,
            "reject-newest" => OverflowPolicy::RejectNewest,
            other => {
                return Err(format!(
                    "limits.queue_overflow must be drop-oldest or reject-newest, got {other:?}"
                )
                .into())
            }
        };
    }
    info!(
        max_queued_messages = limits.max_messages,
        overflow = ?limits.overflow,
        "offline session queues bounded"
    );
    Ok(limits)
}

/// The per-subscriber **in-memory** bounds (issue #241, ADR 0041 T10): the flow-control
/// backlog's two dimensions, the outbound channel's byte bound, and the in-flight-window
/// ceiling.
///
/// Ranges are refused in `Config::validate()` — which startup, `--check-config` and the
/// reload precheck all run — so what remains here is the width conversion, which can only
/// fail on a 32-bit target, and the operator-facing log line.
///
/// Nothing here bounds disk: the durable per-session queue is
/// [`queue_limits_from_config`]'s business (`MQTTD_MAX_QUEUED_MESSAGES` /
/// `MQTTD_QUEUE_OVERFLOW`), and the aggregate disk bound is the `MQTTD_STORE_MAX_BYTES`
/// watermark.
fn subscriber_limits_from_config(
    config: &Config,
) -> Result<hub::SubscriberLimits, Box<dyn std::error::Error>> {
    let mut limits = hub::SubscriberLimits::default();
    if let Some(n) = config.limits.max_backlog_messages {
        limits.max_backlog_messages = usize::try_from(n)
            .map_err(|_| format!("limits.max_backlog_messages is too large: {n}"))?;
    }
    for (field, raw, slot) in [
        (
            "limits.max_backlog_bytes",
            config.limits.max_backlog_bytes,
            &mut limits.max_backlog_bytes,
        ),
        (
            "limits.max_outbound_bytes",
            config.limits.max_outbound_bytes,
            &mut limits.max_outbound_bytes,
        ),
    ] {
        if let Some(n) = raw {
            *slot = Some(usize::try_from(n).map_err(|_| format!("{field} is too large: {n}"))?);
        }
    }
    // Guarded like its three siblings: an unset config must keep the struct default, not
    // overwrite it with None. No behaviour difference today (both are None), but the change's
    // load-bearing defaults argument is "unset == today's behaviour", and an unconditional
    // assignment quietly makes that depend on the two defaults staying equal forever.
    if let Some(n) = config.limits.max_inflight_messages {
        limits.max_inflight_messages = Some(n);
    }
    info!(
        max_backlog_messages = limits.max_backlog_messages,
        max_backlog_bytes = ?limits.max_backlog_bytes,
        max_outbound_bytes = ?limits.max_outbound_bytes,
        max_inflight_messages = ?limits.max_inflight_messages,
        "per-subscriber in-memory bounds (RAM per online subscriber; disk is bounded \
         separately by max_queued_messages and store_max_bytes)"
    );
    // A byte cap under one maximum-size message means ONE such message evicts the whole
    // backlog — already-acked messages, shed without telling the publisher. Legal, and
    // occasionally intended, but it must not be an accident: warn rather than refuse,
    // because the operator who wants a very small budget is entitled to it.
    //
    // The comparison MUST use the EFFECTIVE ceiling, not `config.limits.max_packet_size`:
    // that field is `None` unless the operator sets it, while the ceiling actually enforced
    // is `WireLimits::default().max_packet_size` (1 MiB). Gating on the raw Option meant this
    // warning could not fire in the DEFAULT configuration — i.e. in every deployment that had
    // not already thought about packet size — which is precisely the operator this warning
    // exists for, and six documents promised it as the mitigation for this change's sharpest
    // edge.
    let effective_packet_size = u64::from(conn::WireLimits::default().max_packet_size);
    let effective_packet_size = config
        .limits
        .max_packet_size
        .unwrap_or(effective_packet_size);
    if let Some(cap) = limits.max_backlog_bytes {
        if u64::try_from(cap).is_ok_and(|c| c < effective_packet_size) {
            warn!(
                max_backlog_bytes = cap,
                max_packet_size = effective_packet_size,
                max_packet_size_is_default = config.limits.max_packet_size.is_none(),
                "the backlog byte cap is smaller than one maximum-size packet: a single large \
                 message will evict the whole backlog, so already-acked messages will be shed \
                 routinely (MQTTD_MAX_INFLIGHT_MESSAGES bounds memory without dropping anything)"
            );
        }
    }
    Ok(limits)
}

/// The node's ingress credit from config (ADR 0082 T3): the pool (explicit, else 1/8 of
/// the memory watermark, else 256 MiB, then at most `MAX_SHARD_POOL_BYTES` a shard), the
/// per-connection cap and the overload mode.
fn ingress_from_config(config: &Config) -> Arc<mqttd::ingress::IngressCredit> {
    use mqttd::ingress::{IngressCredit, OverloadMode, DEFAULT_CONN_BYTES, MAX_SHARD_POOL_BYTES};
    let limits = &config.limits;
    // ADR 0093 D3: one pool per hub shard, so a shard behind parks only its own
    // publishers instead of holding the node's whole pool.
    let shards = usize::from(config.node.hub_shards.max(1));
    let pool =
        IngressCredit::pool_from_config(limits.hub_ingress_bytes, limits.memory_max_bytes, shards);
    if limits.hub_ingress_bytes.is_some() && pool / shards > MAX_SHARD_POOL_BYTES {
        warn!(
            pool_bytes = pool,
            shards,
            shard_cap = MAX_SHARD_POOL_BYTES,
            "the configured ingress pool holds more publishes a shard than the pending \
             table's floor: under a durable path that falls behind, its stall budget can \
             evict with the acks withheld before the pool parks the publishers (ADR 0093 \
             Amendment 2)"
        );
    }
    let conn = limits.conn_ingress_bytes.map_or(DEFAULT_CONN_BYTES, |b| {
        usize::try_from(b).unwrap_or(usize::MAX)
    });
    let mode = OverloadMode::from_config(limits.ingress_overload.as_deref());
    info!(
        pool_bytes = pool,
        conn_bytes = conn,
        mode = ?mode,
        shards,
        "ingress credit (ADR 0082 T3): client publishes wait at the socket past these bounds"
    );
    Arc::new(IngressCredit::sharded(pool, conn, mode, shards))
}

/// Everything every hub-construction arm must do before [`hub::Hub::run`] (issue #241).
///
/// It exists because there are three arms (durable / persistent single-node / in-memory)
/// and "wired into two of the three" is exactly the class of bug a documented knob cannot
/// survive: the knob would be inert on one deployment shape and nothing would say so.
/// One call site per arm, one body.
/// Place the hub loop where the configuration says (ADR 0092 D1): on an OS thread of its
/// own, pinned to `node.hub_core` when set, or as a task of the shared runtime with
/// `node.hub_thread = false`. The `mqttd_hub_thread_info` gauge and `/statusz` say which.
fn place_hub(
    hub: hub::Hub,
    shard: usize,
    config: &Config,
    metrics: &Arc<mqtt_observability::metrics::Metrics>,
) -> Result<(), Box<dyn std::error::Error>> {
    // ADR 0092 T5: shard `k` of a pinned node takes the core after the first's.
    let core = config
        .node
        .hub_core
        .map(|c| c.saturating_add(u32::try_from(shard).unwrap_or(u32::MAX)));
    let placed = if config.node.hub_thread {
        hub.spawn_dedicated(core)?
    } else {
        tokio::spawn(hub.run());
        hub::HubThread::SHARED
    };
    if shard == 0 {
        metrics.set_hub_thread(placed.dedicated, placed.core);
    }
    info!(
        shard,
        dedicated = placed.dedicated,
        core = ?placed.core,
        requested_core = ?core,
        "hub loop placed (ADR 0092 D1)"
    );
    Ok(())
}

/// Build the node's hub loops — one, or `node.hub_shards` data shards behind one
/// sender (ADR 0092 T5) — configure each the same way, wire and place them. A node with
/// peers runs them too (ADR 0093 Amendment 5): shard 0 is its face to the peers, and
/// tells the others what changed.
#[allow(clippy::too_many_arguments)] // the three construction arms' shared wiring
fn start_shards(
    config: &Config,
    cluster_configured: bool,
    metrics: &Arc<mqtt_observability::metrics::Metrics>,
    brownout_status: &Arc<mqttd::health::BrownoutStatus>,
    session_quarantine: &Arc<mqttd::health::SessionQuarantine>,
    ingress: &Arc<mqttd::ingress::IngressCredit>,
    make: impl Fn() -> hub::Hub,
    configure: impl Fn(&mut hub::Hub),
) -> Result<hub::HubTx, Box<dyn std::error::Error>> {
    let shards = usize::from(config.node.hub_shards.max(1));
    if shards > hub::MAX_SHARDS {
        return Err(format!(
            "node.hub_shards = {shards}: at most {} (ADR 0092 T5)",
            hub::MAX_SHARDS
        )
        .into());
    }
    // ADR 0093 D4: how a shard wakes another for a batch of hand-offs.
    let remote_wake = match config.node.hub_handoff_wake.as_str() {
        "local" => false,
        "remote" => true,
        other => {
            return Err(format!(
                "node.hub_handoff_wake = {other:?}: \"local\" or \"remote\" (ADR 0093 D4)"
            )
            .into());
        }
    };
    let mailboxes = (shards > 1 && remote_wake).then(|| {
        let boxes: Arc<[hub::ShardMailbox]> =
            (0..shards).map(|_| hub::ShardMailbox::default()).collect();
        let mailman = hub::spawn_mailman(boxes.clone());
        (boxes, mailman)
    });
    let mut hubs: Vec<hub::Hub> = (0..shards).map(|_| make()).collect();
    let txs: Vec<_> = hubs.iter().map(hub::Hub::sender).collect();
    // ADR 0093 Amendment 4: where each shard publishes its clients' routing.
    let board = hub::RoutingBoard::new(shards);
    for (k, hub) in hubs.iter_mut().enumerate() {
        hub.set_shards(
            u8::try_from(k).expect("at most MAX_SHARDS"),
            txs.clone(),
            &board,
        );
        hub.set_handoff_inflight_cap(config.node.hub_handoff_inflight);
        hub.set_hub_yield_deep(config.node.hub_yield_deep);
        if let Some((boxes, mailman)) = &mailboxes {
            hub.set_shard_mailboxes(boxes.clone(), mailman.clone());
        }
        if cluster_configured {
            hub.set_cluster_configured();
        }
        configure(hub);
        wire_hub(
            hub,
            config,
            metrics,
            brownout_status,
            session_quarantine,
            ingress,
        )?;
    }
    for (k, hub) in hubs.into_iter().enumerate() {
        place_hub(hub, k, config, metrics)?;
    }
    if shards > 1 {
        info!(
            shards,
            handoff_wake = %config.node.hub_handoff_wake,
            yield_deep = config.node.hub_yield_deep,
            "hub shards (ADR 0093): each owns the clients of its placement groups; a publish \
             matched on one is handed to the others for theirs, once per dispatch batch, \
             carrying its ingress credit; with peers, shard 0 speaks for the node \
             (Amendment 5)"
        );
    }
    Ok(hub::HubTx::sharded(txs))
}

fn wire_hub(
    hub: &mut hub::Hub,
    config: &Config,
    metrics: &Arc<mqtt_observability::metrics::Metrics>,
    brownout_status: &Arc<mqttd::health::BrownoutStatus>,
    session_quarantine: &Arc<mqttd::health::SessionQuarantine>,
    ingress: &Arc<mqttd::ingress::IngressCredit>,
) -> Result<(), Box<dyn std::error::Error>> {
    hub.attach_metrics(metrics.clone());
    hub.attach_ingress(ingress.clone());
    hub.attach_brownout_status(brownout_status.clone());
    hub.attach_session_quarantine(session_quarantine.clone());
    hub.set_subscriber_limits(subscriber_limits_from_config(config)?);
    // ADR 0072: per-message durability tiers, only under the operator's opt-in.
    hub.set_allow_relaxed_publish(config.durable.allow_relaxed_publish);
    // ADR 0089: write elision on the durable QoS 1 path (50 ms by default since 1.3.0;
    // 0 turns it off).
    hub.set_write_elision_ms(config.durable.write_elision_ms);
    if config.durable.write_elision_ms > 0 {
        info!(
            window_ms = config.durable.write_elision_ms,
            "durable write elision (ADR 0089): a QoS 1 delivery to an online persistent \
             subscriber is sent at once and written only if the subscriber does not \
             acknowledge it within the window; durable.write_elision_ms = 0 turns it off"
        );
    }
    hub.set_end_sessions_at_cert_expiry(config.tls.end_sessions_at_cert_expiry);
    hub.set_shared_prefer_local(config.cluster.shared_prefer_local);
    // Issue #613 item 3.4: the locality DIAL, not the switch. `effective_...` folds
    // MQTTD_SHARED_PREFER_LOCAL=0 in as bias 0, so the hub holds one number and the
    // two knobs cannot disagree. `wire_hub` is the single place all three
    // hub-construction arms pass through, which is exactly why a knob wired here
    // cannot be inert on one deployment shape (issue #241, see this function's own
    // doc comment).
    hub.set_shared_local_bias_permille(config.cluster.effective_shared_local_bias_permille());
    Ok(())
}

/// The reload half of the peer-bus TLS context (ADR 0040 T4): the `watch` senders
/// behind [`peer::PeerTls`]'s acceptor/connector plus the closure that re-reads the
/// PEM files — handed to [`reload::Reloader::attach_peer_tls`] once the reloader
/// exists, so a rotated cluster cert/key/CA is served on the next peer handshake.
struct PeerTlsReload {
    acceptor_tx: tokio::sync::watch::Sender<tokio_rustls::TlsAcceptor>,
    connector_tx: tokio::sync::watch::Sender<tokio_rustls::TlsConnector>,
    own_cert_end: peer::OwnCertEnd,
    build: Box<dyn Fn() -> reload::PeerTlsBuildResult + Send + Sync>,
}

/// Build the cluster-bus mTLS context from `MQTTD_PEER_TLS_{CA,CERT,KEY}`.
/// All three must be set together; none means a (loudly logged) plaintext mesh.
/// `MQTTD_PEER_TLS_CRL` (optional, requires the other three) loads a cluster-CA-signed
/// CRL checked on every inbound signed-gossip datagram (ADR 0022 T7).
fn peer_tls_from_config(
    config: &Config,
) -> Result<Option<(peer::PeerTls, PeerTlsReload)>, Box<dyn std::error::Error>> {
    let crl_path = config.cluster.peer_tls.crl.clone();
    match (
        config.cluster.peer_tls.ca.clone(),
        config.cluster.peer_tls.cert.clone(),
        config.cluster.peer_tls.key.clone(),
    ) {
        (Some(ca), Some(cert), Some(key)) => {
            // Named-variable readability check (see `tls_path_readable`). This is the FIRST
            // material an unedited `mqttd.env.example` install reaches, so this message is
            // the one the systemd README quotes as the fail-closed symptom.
            tls_path_readable("MQTTD_PEER_TLS_CA", &ca)?;
            tls_path_readable("MQTTD_PEER_TLS_CERT", &cert)?;
            tls_path_readable("MQTTD_PEER_TLS_KEY", &key)?;
            if let Some(p) = &crl_path {
                tls_path_readable("MQTTD_PEER_TLS_CRL", p)?;
            }
            let (ca, cert, key) = (Path::new(&ca), Path::new(&cert), Path::new(&key));
            let ca_der = tls::first_cert_der(ca)?;
            // Cluster-bus CRL (ADR 0022 T7): parsed and CA-verified up front — a bad CRL
            // is a startup error, not a silently-skipped revocation check.
            let crl_path = crl_path.map(std::path::PathBuf::from);
            let gossip_crl = match &crl_path {
                Some(p) => {
                    let list = load_gossip_crl(p, &ca_der)?;
                    info!(path = %p.display(), revoked = list.len(),
                        "cluster-bus CRL loaded: revoked certs are rejected on the gossip plane");
                    Some(list)
                }
                None => None,
            };
            // The acceptor/connector live behind `watch` channels (ADR 0040 T4): the
            // senders + rebuild closure go to the reloader once it exists, so a
            // rotated cluster cert is served on the next peer handshake.
            // The cluster bus's own builders (ADR 0088 D4, O3): no session resumption, so
            // every link verifies the certificate it runs on, and a minute of clock
            // difference on `notBefore`.
            // One reading of the files for both sides and the own end (issue #1016), so the
            // end recorded is the one of the certificate served.
            let material = tls::peer_tls(ca, cert, key)?;
            let (acceptor_tx, acceptor) = tokio::sync::watch::channel(material.acceptor);
            let (connector_tx, connector) = tokio::sync::watch::channel(material.connector);
            let cert_der = material.leaf_der;
            // A leaf whose end cannot be read is refused by every peer (`admit_peer_link`
            // fails closed on it), so it is refused here too, loudly, on the node that has
            // it — at startup, and by a reload, which then keeps what it serves (#1016).
            let own_cert_end = peer::unknown_cert_end();
            let end = mqtt_auth::mtls::not_after_from_cert(&cert_der).ok_or_else(|| {
                format!(
                    "MQTTD_PEER_TLS_CERT {}: the certificate's notAfter cannot be read, and \
                     peers refuse a certificate whose end they cannot read (ADR 0088 D3)",
                    cert.display()
                )
            })?;
            own_cert_end.store(end, std::sync::atomic::Ordering::Relaxed);
            let build = {
                let (ca, cert, key) = (ca.to_path_buf(), cert.to_path_buf(), key.to_path_buf());
                Box::new(move || {
                    let material = tls::peer_tls(&ca, &cert, &key).map_err(|e| e.to_string())?;
                    let end = mqtt_auth::mtls::not_after_from_cert(&material.leaf_der).ok_or_else(
                        || {
                            format!(
                                "peer certificate {}: notAfter cannot be read, and peers \
                                 refuse a certificate whose end they cannot read",
                                cert.display()
                            )
                        },
                    )?;
                    Ok((material.acceptor, material.connector, Some(end)))
                }) as Box<dyn Fn() -> reload::PeerTlsBuildResult + Send + Sync>
            };
            Ok(Some((
                peer::PeerTls {
                    acceptor,
                    connector,
                    // Raw DER kept for signed gossip (ADR 0022): the CA verifies inbound
                    // certs, and our leaf + key sign outbound datagrams.
                    cert_der,
                    key_der: tls::private_key_der(key)?,
                    ca_der,
                    gossip_crl: Arc::new(std::sync::RwLock::new(gossip_crl)),
                    crl_path,
                    own_cert_end: own_cert_end.clone(),
                },
                PeerTlsReload {
                    acceptor_tx,
                    connector_tx,
                    own_cert_end,
                    build,
                },
            )))
        }
        (None, None, None) if crl_path.is_none() => Ok(None),
        (None, None, None) => Err(
            "MQTTD_PEER_TLS_CRL requires MQTTD_PEER_TLS_CA/CERT/KEY: a CRL revokes \
             cluster-bus certificates, so there must be a cluster bus to revoke from"
                .into(),
        ),
        _ => Err(
            "MQTTD_PEER_TLS_CA, MQTTD_PEER_TLS_CERT and MQTTD_PEER_TLS_KEY \
             must be set together"
                .into(),
        ),
    }
}

/// Read + parse the client CRL's serials for the post-reload identity sweep (ADR 0040 T2) —
/// the same `MQTTD_TLS_CRL` file the TLS verifier enforces per handshake.
fn load_client_crl(path: &str) -> reload::ClientCrlBuildResult {
    let bytes = std::fs::read(path).map_err(|e| format!("read client crl {path}: {e}"))?;
    mqtt_auth::signed_gossip::RevocationList::from_bytes_unverified(&bytes)
        .map_err(|e| format!("parse client crl {path}: {e}"))
}

/// Read + parse + CA-verify the cluster-bus CRL (ADR 0022 T7). Used at startup and by the
/// reload closure, so a republished CRL takes effect without a restart.
fn load_gossip_crl(
    path: &Path,
    ca_der: &[u8],
) -> Result<mqtt_auth::signed_gossip::RevocationList, String> {
    let der = tls::first_crl_der(path).map_err(|e| format!("cluster-bus CRL: {e}"))?;
    mqtt_auth::signed_gossip::RevocationList::from_der(&der, ca_der)
        .map_err(|e| format!("cluster-bus CRL {}: {e}", path.display()))
}

/// Signs outgoing gossip with this node's cluster-bus key, embedding its leaf cert so
/// receivers can chain-verify it (ADR 0022).
struct NodeGossipSigner {
    cert_der: Vec<u8>,
    signer: mqtt_auth::signed_gossip::GossipSigner,
}

impl mqtt_cluster::swim_auth::GossipSign for NodeGossipSigner {
    fn cert_der(&self) -> &[u8] {
        &self.cert_der
    }
    fn sign(&self, payload: &[u8]) -> Vec<u8> {
        self.signer.sign(payload)
    }
}

/// Verifies an inbound gossip cert chains to the cluster CA and its signature is valid,
/// returning the authenticated Common Name (ADR 0022).
struct CaGossipVerifier {
    ca_der: Vec<u8>,
    /// The live revocation list (ADR 0022 T7), shared with the reloader so a republished
    /// CRL revokes a node's gossip on the very next datagram — no restart.
    crl: reload::SwimCrlSlot,
}

impl mqtt_cluster::swim_auth::GossipVerify for CaGossipVerifier {
    fn verify(
        &self,
        cert_der: &[u8],
        payload: &[u8],
        sig: &[u8],
    ) -> Result<mqtt_cluster::swim_auth::VerifiedIdentity, mqtt_cluster::swim_auth::OpenReject>
    {
        use mqtt_auth::signed_gossip::VerifyError;
        use mqtt_cluster::swim_auth::{OpenReject, VerifiedIdentity};
        // Real wall-clock time, like rustls' own validity checks on the TLS paths; an
        // unrepresentable clock fails closed inside `verify`.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX));
        let crl = self
            .crl
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match mqtt_auth::signed_gossip::verify(
            &self.ca_der,
            cert_der,
            payload,
            sig,
            now,
            crl.as_ref(),
        ) {
            Ok(v) => Ok(VerifiedIdentity {
                cn: v.cn,
                failure_domain: v.failure_domain,
            }),
            Err(VerifyError::Expired) => Err(OpenReject::Expired),
            Err(VerifyError::Revoked) => Err(OpenReject::Revoked),
            Err(_) => Err(OpenReject::Auth),
        }
    }
}

/// The gossip authentication `start_swim` wraps its datagrams in: the shared cluster key
/// (inline or by file), any rotation keys, and per-node signatures layered on top when
/// configured. Split out so `--check-config` reads the same key file and refuses the same
/// combinations (issue #671).
fn swim_auth_from_config(
    config: &Config,
    peer_tls: Option<&peer::PeerTls>,
) -> Result<(Option<SwimAuth>, SignedGossip), Box<dyn std::error::Error>> {
    // Gossip authentication (ADR 0003): keyed = membership claims require the
    // cluster key; unkeyed is possible but loudly insecure. The key is either inline
    // (`swim.key`) or read from a file (`swim.key_file`, ADR 0046 T5 secret-by-reference);
    // `validate()` guarantees at most one is set.
    let primary_key: Option<String> =
        match (&config.cluster.swim.key, &config.cluster.swim.key_file) {
            (Some(hex), _) => Some(hex.clone()),
            (None, Some(path)) => {
                // The error names the variable, same reason as `tls_path_readable`: a bare
                // `Os { code: 2 }` here is indistinguishable from an unreadable password or
                // ACL file, and the operator was just told to edit three secrets-by-path
                // lines (issue #254 round 3). One open: a probe then a read would open a
                // FIFO twice, and the second open can wait forever.
                let key = mqtt_core::read_secret_file(path)
                    .map_err(|e| format!("cannot read MQTTD_SWIM_KEY_FILE ({path}): {e}"))?;
                Some(String::from_utf8_lossy(&key).to_string())
            }
            (None, None) => None,
        };
    let auth = if let Some(hex) = &primary_key {
        let mut auth = SwimAuth::from_hex_key(hex)?;
        // Additional keys accepted (but not used to seal) during a rotation window (ADR
        // 0003): an old key still opens peers' datagrams while the cluster migrates to the
        // new primary, so the gossip key rotates without downtime.
        let mut rotation = 0;
        for k in config
            .cluster
            .swim
            .key_accept
            .iter()
            .filter(|k| !k.is_empty())
        {
            auth = auth.accept_also_hex(k)?;
            rotation += 1;
        }
        if rotation > 0 {
            info!(
                rotation_keys = rotation,
                "SWIM gossip accepts additional rotation keys (ADR 0003)"
            );
        }
        Some(auth)
    } else {
        if !config.cluster.swim.key_accept.is_empty() {
            return Err(
                "swim.key_accept requires swim.key (MQTTD_SWIM_KEY): rotation keys are \
                        accepted in addition to a primary key, not on their own"
                    .into(),
            );
        }
        warn!(
            "INSECURE: SWIM gossip is UNAUTHENTICATED (no MQTTD_SWIM_KEY) — \
             anyone reaching the gossip port can inject membership claims, \
             including Dead claims that tear down routing"
        );
        None
    };
    // Layer per-node signatures (ADR 0022) on top of the shared-key MAC when configured;
    // anti-replay sequencing (ADR 0023) goes on top of that in `start_swim`.
    let signed = signed_gossip_from_config(config, peer_tls.is_some(), auth.is_some())?;
    let auth = apply_signed_gossip(auth, peer_tls, signed)?;
    Ok((auth, signed))
}

/// Signed-gossip posture (ADR 0022), from `MQTTD_SWIM_SIGNED`. A strict on/off choice: a
/// signed node signs outgoing gossip and accepts only signed gossip (no mixed-version
/// coexistence — the pre-release rollout `prefer` mode was removed).
#[derive(Clone, Copy, PartialEq, Eq)]
enum SignedGossip {
    /// Shared-key MAC only (ADR 0003).
    Off,
    /// Sign outgoing and reject any unsigned v1 datagram.
    Require,
}

/// Resolve the signed-gossip mode. Defaults to `Require` when both the shared key and the
/// cluster-bus TLS material are present (the security win), else `Off`.
fn signed_gossip_from_config(
    config: &Config,
    has_tls: bool,
    has_key: bool,
) -> Result<SignedGossip, Box<dyn std::error::Error>> {
    Ok(match config.cluster.swim.signed.as_deref() {
        Some("require") => SignedGossip::Require,
        Some("off") => SignedGossip::Off,
        Some(other) => {
            return Err(
                format!("cluster.swim.signed must be one of require|off (got {other:?})").into(),
            );
        }
        None if has_tls && has_key => SignedGossip::Require,
        None => SignedGossip::Off,
    })
}

/// Layer per-node signatures (ADR 0022) onto the shared-key `auth` when configured. Signed
/// gossip needs both the shared key (the HMAC base) and cluster-bus TLS material (to sign
/// and verify); a requested mode without them is a startup error, not a silent downgrade.
fn apply_signed_gossip(
    auth: Option<SwimAuth>,
    peer_tls: Option<&peer::PeerTls>,
    mode: SignedGossip,
) -> Result<Option<SwimAuth>, Box<dyn std::error::Error>> {
    if mode == SignedGossip::Off {
        return Ok(auth);
    }
    let Some(base) = auth else {
        return Err(
            "MQTTD_SWIM_SIGNED requires MQTTD_SWIM_KEY: signed gossip layers a \
                    per-node signature on top of the shared-key MAC"
                .into(),
        );
    };
    let Some(tls) = peer_tls else {
        return Err("MQTTD_SWIM_SIGNED requires cluster-bus TLS material \
                    (MQTTD_PEER_TLS_CA/CERT/KEY) to sign and verify gossip"
            .into());
    };
    let signer = mqtt_auth::signed_gossip::GossipSigner::from_pkcs8_der(&tls.key_der)
        .map_err(|e| format!("signed gossip signing key: {e}"))?;
    let signer = Arc::new(NodeGossipSigner {
        cert_der: tls.cert_der.clone(),
        signer,
    });
    let verifier = Arc::new(CaGossipVerifier {
        ca_der: tls.ca_der.clone(),
        crl: tls.gossip_crl.clone(),
    });
    info!("SWIM gossip is SIGNED per-node (ADR 0022)");
    Ok(Some(base.with_signing(signer, verifier)))
}

/// How many gossip sequence numbers to reserve per fsync (ADR 0023). At gossip's
/// few-datagrams-per-second this is one durable write every several minutes.
const SEQ_BLOCK: u64 = 1024;

/// On-disk persistence for the gossip sequence high-water (ADR 0023): an 8-byte little-endian
/// counter in `<data dir>/gossip-seq`, fsync'd on every reservation so the sequence is never
/// reused across a restart. A persist failure is fatal — silently reusing a sequence would
/// reopen the replay window.
struct FileSeqStore {
    path: std::path::PathBuf,
    reserved: u64,
}

impl FileSeqStore {
    fn open(path: std::path::PathBuf) -> Result<Self, Box<dyn std::error::Error>> {
        let reserved = match std::fs::read(&path) {
            Ok(b) if b.len() == 8 => u64::from_le_bytes(b.try_into().unwrap()),
            Ok(b) if b.is_empty() => 0,
            Ok(_) => return Err(format!("corrupt gossip sequence file {}", path.display()).into()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(format!("reading {}: {e}", path.display()).into()),
        };
        Ok(Self { path, reserved })
    }
}

impl mqtt_cluster::replay::SeqStore for FileSeqStore {
    fn reserved(&self) -> u64 {
        self.reserved
    }
    fn persist(&mut self, reserved_until: u64) {
        use std::io::Write as _;
        // Fail-stop on any write/fsync error: continuing could reuse a sequence (ADR 0023).
        let result = std::fs::File::create(&self.path).and_then(|mut f| {
            f.write_all(&reserved_until.to_le_bytes())?;
            f.sync_all()
        });
        assert!(
            result.is_ok(),
            "persisting the gossip sequence to {} failed ({:?}); refusing to risk sequence reuse",
            self.path.display(),
            result.err()
        );
        self.reserved = reserved_until;
    }
}

/// Anti-replay posture (ADR 0023), from `MQTTD_SWIM_REPLAY`. A strict on/off choice: a
/// sequenced node sequences outgoing gossip and accepts only sequenced gossip (the
/// pre-release rollout `prefer` mode was removed).
#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplayMode {
    Off,
    Require,
}

/// The anti-replay posture's prerequisites (ADR 0023), without opening the sequence store:
/// `None` when anti-replay is off, else the data dir its counter will live in. Split out so
/// `--check-config --preflight` refuses the same combinations SWIM startup does (issue #671)
/// without creating `gossip-seq` as a side effect of a dry check.
fn replay_data_dir(
    config: &Config,
    has_key: bool,
    signed: SignedGossip,
) -> Result<Option<&str>, Box<dyn std::error::Error>> {
    let mode = match config.cluster.swim.replay.as_deref() {
        Some("require") => ReplayMode::Require,
        Some("off") | None => ReplayMode::Off,
        Some(other) => {
            return Err(
                format!("cluster.swim.replay must be one of require|off (got {other:?})").into(),
            );
        }
    };
    if mode == ReplayMode::Off {
        return Ok(None);
    }
    if !has_key {
        return Err("MQTTD_SWIM_REPLAY requires MQTTD_SWIM_KEY".into());
    }
    if signed == SignedGossip::Off {
        return Err(
            "cluster.swim.replay requires cluster.swim.signed=require: anti-replay binds the \
                    sequence to the per-node signature"
                .into(),
        );
    }
    let Some(dir) = &config.node.data_dir else {
        return Err(
            "cluster.swim.replay requires a data dir (node.data_dir) for the persisted, \
                    restart-safe sequence counter"
                .into(),
        );
    };
    Ok(Some(dir))
}

/// Layer anti-replay (ADR 0023) onto the signed `auth` when configured, returning the auth
/// plus the per-node sequence allocator the driver uses to sequence outgoing datagrams.
/// Anti-replay binds to the per-node signature, so it requires signed gossip; it persists a
/// sequence counter, so it requires a data dir. A requested mode without them is a startup
/// error. Defaults to `off` (opt-in).
fn apply_anti_replay(
    config: &Config,
    auth: Option<SwimAuth>,
    signed: SignedGossip,
) -> Result<(Option<SwimAuth>, Option<swim_driver::SeqAlloc>), Box<dyn std::error::Error>> {
    let Some(dir) = replay_data_dir(config, auth.is_some(), signed)? else {
        return Ok((auth, None));
    };
    let auth = auth.expect("replay_data_dir refuses anti-replay without a gossip key");
    let store = FileSeqStore::open(Path::new(dir).join("gossip-seq"))?;
    let alloc = mqtt_cluster::replay::SequenceAllocator::open(
        Box::new(store) as Box<dyn mqtt_cluster::replay::SeqStore>,
        SEQ_BLOCK,
    );
    info!("SWIM gossip anti-replay enabled (ADR 0023)");
    Ok((Some(auth.with_sequencing()), Some(alloc)))
}

/// Start SWIM membership from `MQTTD_SWIM_{BIND,SEEDS}` (no-op when unset) and
/// hand its events to the peer-link manager.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)] // one wiring seam
async fn start_swim(
    config: &Config,
    node_id: &NodeId,
    peer_bind: Option<String>,
    hub_tx: &hub::HubTx,
    peer_tls: Option<&peer::PeerTls>,
    placement: Arc<RwLock<Placement>>,
    shutdown: &tokio_util::sync::CancellationToken,
    metrics: Arc<mqtt_observability::metrics::Metrics>,
    plane: Option<mqtt_cluster::durable_plane::DurablePlane>,
    cluster_identity: Arc<mqtt_cluster::cluster_identity::ClusterIdentity>,
    swim_key_fps: Arc<std::sync::OnceLock<Vec<String>>>,
    // Set on the first FOREIGN-cluster datagram — the evidence the re-found
    // self-quarantine keys on (issue #92 follow-up).
    foreign_cluster_seen: Arc<std::sync::atomic::AtomicBool>,
    // Written by the driver while this node's own probes go unanswered (issue #368).
    swim_isolated: Arc<std::sync::atomic::AtomicBool>,
    // Attached when signed gossip is on (issue #269): the signing identity is rebuilt
    // from the re-read leaf/key in the same atomic reload as the peer TLS contexts.
    reloader: &mut reload::Reloader,
    // Charged by inbound peer `QoS` 0 publishes on every dialed link (ADR 0082 T4).
    ingress: Arc<mqttd::ingress::IngressCredit>,
    // The store whose `eventual` namespaces every dialed link carries (ADR 0085).
    rule_state: Option<Arc<mqttd::rule_state::Store>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(bind) = config.cluster.swim.bind.clone() else {
        return Ok(());
    };
    // `Config::validate()` already refuses this pairing; the guard unwraps the address.
    let Some(peer_addr) = peer_bind else {
        return Err(
            "swim.bind requires peer_bind (MQTTD_PEER_BIND): membership \
                    gossips the peer-link address so other nodes can dial us"
                .into(),
        );
    };
    // The address gossip ADVERTISES for this node's peer links (ADR 0044 P1):
    // defaults to the bind, overridable where the dialable address differs from
    // the bound one — NAT, container port mapping, or a fronting relay (the
    // out-of-process harness fronts each peer listener with one).
    let peer_addr = config.cluster.peer_advertise.clone().unwrap_or(peer_addr);
    let (auth, signed) = swim_auth_from_config(config, peer_tls)?;
    let (auth, seq_alloc) = apply_anti_replay(config, auth, signed)?;
    // Hot rotation of the gossip signing identity (issue #269): the signer was a startup
    // snapshot — after a leaf rotation the node kept signing with the OLD key and
    // embedding the OLD cert, which still chain-verified against the unchanged CA, so
    // nothing failed until the old cert's notAfter (up to LEAF_DAYS later) with no
    // correlating change to point at. The driver now reads a swappable slot per datagram;
    // the reloader rebuilds the signer from the re-read leaf + key in the same
    // validate-before-swap reload that rotates the peer TLS contexts.
    if let Some(slot) = auth.as_ref().and_then(SwimAuth::signer_slot) {
        if let (Some(cert), Some(key)) = (
            config.cluster.peer_tls.cert.clone(),
            config.cluster.peer_tls.key.clone(),
        ) {
            reloader.attach_gossip_signer(slot, move || {
                let cert_der = tls::first_cert_der(Path::new(&cert))
                    .map_err(|e| format!("peer cert {cert}: {e}"))?;
                let key_der = tls::private_key_der(Path::new(&key))
                    .map_err(|e| format!("peer key {key}: {e}"))?;
                let gossip_signer =
                    mqtt_auth::signed_gossip::GossipSigner::from_pkcs8_der(&key_der)
                        .map_err(|e| format!("gossip signing key {key}: {e}"))?;
                Ok(Arc::new(NodeGossipSigner {
                    cert_der,
                    signer: gossip_signer,
                })
                    as Arc<dyn mqtt_cluster::swim_auth::GossipSign>)
            });
        }
    }
    let socket = UdpSocket::bind(&bind).await?;
    let seeds: Vec<String> = config.cluster.swim.seeds.clone();
    // The address this node claims as its own in gossip (issue #396): the explicit
    // advertise when set (NAT, container port mapping), else the bind. An
    // unspecified-host claim cannot be dialed by peers — the state machine defends
    // against circulating it, and members still learn us from our datagram sources,
    // but that only works on symmetric networks; say so loudly rather than silently.
    let swim_advertise = config
        .cluster
        .swim
        .advertise
        .clone()
        .unwrap_or_else(|| bind.clone());
    {
        let host = swim_advertise
            .rsplit_once(':')
            .map_or(swim_advertise.as_str(), |(h, _)| h);
        if host.is_empty() || host == "0.0.0.0" || host == "[::]" || host == "::" {
            warn!(
                bind = %bind,
                "SWIM advertises the unspecified address: peers can only learn this \
                 node's gossip address from its datagram sources (correct on symmetric \
                 networks, wrong behind NAT) — set MQTTD_SWIM_ADVERTISE or bind a \
                 routable address (issue #396)"
            );
        }
    }
    info!(%bind, advertise = %swim_advertise, seeds = seeds.len(), authenticated = auth.is_some(), "starting SWIM gossip membership");
    // This process's gossip GENERATION (issue #92). A node id outlives the process
    // that holds it — a Kubernetes pod keeps its name across every restart — while
    // incarnation numbers do not survive a restart, so peers could not tell a
    // returning node from the one they had just buried: a `Dead` claim about the
    // previous life outranked the new process's `Alive` and killed it on a loop.
    // Wall-clock milliseconds at start orders the lives without any persisted state.
    // A clock that steps BACKWARDS across a restart would let the old life's claims
    // win again — no worse than the behaviour this replaces, and NTP-stepped hosts
    // do not do it between two pod starts.
    let generation = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    let swim = Swim::new(
        node_id.clone(),
        swim_advertise,
        peer_addr,
        // Advertise this node's own failure-domain label over gossip (ADR 0016 T5).
        config.node.failure_domain.clone(),
        generation,
        mqtt_cluster::swim::Config::default(),
        seeds,
    );
    let (event_tx, event_rx) = mpsc::unbounded_channel();
    // Count dropped gossip datagrams by reason on the metrics registry (ADR 0003-T6).
    let reject: swim_driver::RejectCounter = {
        let m = metrics.clone();
        let seen = foreign_cluster_seen.clone();
        Arc::new(move |reason: &'static str| {
            m.gossip_rejected(reason);
            // Foreign-cluster gossip is the evidence the self-quarantine keys on: another
            // cluster is answering for this address space. Log ONCE, on the transition —
            // this is the line that explains an otherwise inexplicable NotReady node.
            if reason == "cluster-mismatch" && !seen.swap(true, std::sync::atomic::Ordering::AcqRel)
            {
                warn!(
                    "gossip from a DIFFERENT cluster is arriving: if this node minted its \
                     own identity at boot it has re-founded beside a live cluster and will \
                     refuse to serve (see docs/OPERATIONS.md split-brain recovery); set \
                     MQTTD_REFOUND_GUARD=false only to re-bootstrap deliberately"
                );
            }
        })
    };
    // Rotation posture (ADR 0054 T3): the accepted-key fingerprints, for /statusz
    // and the swim_keys_accepted gauge (1 steady; 2 = a rotation window is open).
    let fps = auth
        .as_ref()
        .map(|a| a.key_fingerprints().to_vec())
        .unwrap_or_default();
    metrics.set_swim_keys_accepted(fps.len());
    let _ = swim_key_fps.set(fps);
    // On graceful shutdown (ADR 0019) the driver announces a SWIM leave so peers drop
    // this node from the ring immediately, instead of waiting out failure detection.
    // Count the certificate requests the driver sends when it drops a datagram as
    // cert-miss (issue #971): the healing half of that counter.
    let cert_requested: swim_driver::CertRequestCounter = {
        let m = metrics.clone();
        Arc::new(move || m.gossip_cert_requested())
    };
    // What becomes of the last direct probes this node sends before declaring a suspect
    // dead (ADR 0016): sent, spared (the suspect answered), silent (declared dead).
    let last_probe: swim_driver::LastProbeCounter = {
        let m = metrics.clone();
        Arc::new(move |outcome: &'static str, n: u64| m.swim_last_probes(outcome, n))
    };
    // The times the driver below found that it had not been scheduled, and for how
    // long; and the node's own local-health score (ADR 0016).
    let stalled: swim_driver::StallCounter = {
        let m = metrics.clone();
        Arc::new(move |stalled_ms: u64| m.swim_stalled(stalled_ms))
    };
    let awareness: swim_driver::AwarenessGauge = {
        let m = metrics.clone();
        Arc::new(move |awareness: u8| m.set_swim_awareness(awareness))
    };
    let gossip = swim_driver::Gossip::new(swim, auth, seq_alloc)
        .with_reject_counter(Some(reject))
        .with_cert_request_counter(Some(cert_requested))
        .with_last_probe_counter(Some(last_probe))
        .with_stall_counter(Some(stalled))
        .with_awareness_gauge(Some(awareness))
        .with_identity(Some(cluster_identity));
    // On the runtime the data path runs on: a saturated broker can keep this task off
    // the CPU. The driver does not turn that into a verdict about a peer
    // (`swim_driver::run_gossip`), and counts it (`mqttd_swim_stalls_total`,
    // `mqttd_swim_stalled_milliseconds_total`).
    tokio::spawn(swim_driver::run_gossip(
        socket,
        gossip,
        swim_driver::TICK,
        event_tx,
        Some(swim_isolated.clone()),
        shutdown.clone().cancelled_owned(),
    ));
    // Mirror the isolation flag into the swim_isolated gauge (issue #368) so the
    // scrape plane sees what /statusz sees. 5 s matches the durable-writer poller.
    tokio::spawn({
        let metrics = metrics.clone();
        let stop = shutdown.clone();
        async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(5));
            loop {
                tokio::select! {
                    () = stop.cancelled() => return,
                    _ = tick.tick() => metrics.set_swim_isolated(
                        swim_isolated.load(std::sync::atomic::Ordering::Relaxed),
                    ),
                }
            }
        }
    });
    tokio::spawn(cluster::maintain_peer_links_with_ingress(
        event_rx,
        node_id.clone(),
        hub_tx.clone(),
        peer_tls.cloned(),
        Some(placement),
        Some(metrics),
        plane,
        Some(ingress),
        rule_state,
    ));
    Ok(())
}

/// The shared accept loop behind every TCP-based client listener (TLS, plaintext,
/// WS, WSS): shutdown-select accept (ADR 0019), the admission gate BEFORE any
/// per-connection work (ADR 0041 T1), the accepted-connection metric under `label`,
/// `TCP_NODELAY`, and a tracked spawn that holds the admission permit for the
/// connection's lifetime. Everything protocol-specific — TLS/WebSocket handshakes,
/// mTLS identity extraction, the MQTT engine — happens in `per_conn`, which runs
/// inside the spawned task and returns `None` when the connection died before
/// reaching the engine (it logs/counts its own handshake failures). Auth-failure
/// bookkeeping happens HERE, once: an outcome with `auth_failed` feeds the gate's
/// penalty box (ADR 0041 T2), so no listener variant can forget it. QUIC keeps its
/// own loop below — quinn's accept/refuse handshake shape is not a `TcpListener` —
/// and must uphold this same contract by hand.
async fn serve_tcp_clients<F, Fut>(
    gate: admission::AdmissionGate,
    listener: TcpListener,
    label: &'static str,
    policy: Arc<conn::ConnPolicy>,
    shutdown: tokio_util::sync::CancellationToken,
    connections: tokio_util::task::TaskTracker,
    per_conn: F,
) where
    F: Fn(tokio::net::TcpStream, std::net::SocketAddr) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Option<conn::ConnOutcome>> + Send + 'static,
{
    loop {
        let (stream, peer) = tokio::select! {
            // Graceful shutdown (ADR 0019): stop accepting; refuse new connections fast.
            () = shutdown.cancelled() => return,
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(e) => {
                    // Issue #504: continue, never return. A dead listener is
                    // indistinguishable from a healthy idle one from outside —
                    // the process is up, /metrics answers — so an accept error
                    // that ended the loop was a silent, permanent outage.
                    let pause = accept_backoff(&e);
                    if pause.is_zero() {
                        // Routine (the peer went away before we accepted it);
                        // logging this at warn would drown the real thing.
                        debug!(error = %e, listener = label, "accept skipped a dead peer");
                    } else {
                        warn!(error = %e, listener = label,
                              backoff_ms = u64::try_from(pause.as_millis()).unwrap_or(u64::MAX),
                              "listener accept failed; pausing, listener stays up");
                    }
                    if let Some(m) = &policy.metrics {
                        m.connection_error("accept");
                    }
                    if !pause.is_zero() {
                        // Stay responsive to shutdown while paused (ADR 0019): a
                        // broker asked to drain during an fd squeeze must not
                        // wait out the backoff first.
                        tokio::select! {
                            () = shutdown.cancelled() => return,
                            () = tokio::time::sleep(pause) => {}
                        }
                    }
                    continue;
                }
            },
        };
        // Admission caps (ADR 0041 T1): refuse BEFORE any handshake or per-connection
        // work; dropping the stream closes it. Counted + logged by the gate.
        let Some(permit) = gate.try_admit(Some(peer.ip())) else {
            continue;
        };
        debug!(%peer, listener = label, "accepted connection");
        if let Some(m) = &policy.metrics {
            m.connection_accepted(label);
        }
        let _ = stream.set_nodelay(true);
        let conn_fut = per_conn(stream, peer);
        let gate = gate.clone();
        connections.spawn(async move {
            let _permit = permit; // slot freed when the connection task ends
            if let Some(outcome) = conn_fut.await {
                if outcome.auth_failed {
                    gate.record_auth_failure(Some(peer.ip()));
                }
            }
        });
    }
}

/// Accept TLS clients forever: per-connection handshake (off the accept loop so
/// a slow handshake cannot stall other clients), then normal MQTT handling.
async fn serve_tls_clients(
    gate: admission::AdmissionGate,
    listener: TcpListener,
    acceptor_rx: tokio::sync::watch::Receiver<TlsAcceptor>,
    hub_tx: hub::HubTx,
    policy: Arc<conn::ConnPolicy>,
    shutdown: tokio_util::sync::CancellationToken,
    connections: tokio_util::task::TaskTracker,
) {
    let per_conn_policy = policy.clone();
    serve_tcp_clients(
        gate,
        listener,
        "tls",
        policy,
        shutdown,
        connections,
        move |stream, peer| {
            // Read the *current* acceptor per accept, so a SIGHUP cert/key/CA reload is
            // served on the next handshake (ADR 0032 T6); in-flight sessions are undisturbed.
            let acceptor = acceptor_rx.borrow().clone();
            let hub = hub_tx.clone();
            let policy = per_conn_policy.clone();
            async move {
                // Built from the raw socket before TLS wraps it (#825).
                let watch = conn::PeerClosedWatch::new(&stream);
                let arrival = conn::Arrival {
                    sockname: stream.local_addr().ok(),
                    transport: mqtt_net::Transport::Tls,
                };
                match acceptor.accept(stream).await {
                    Ok(tls_stream) => {
                        // mTLS admission (ADR 0004/0040): the verified leaf cert's CN + serial.
                        let cert = conn::tls_admission(&tls_stream, policy.identity_source);
                        Some(
                            conn::handle_stream_watched(
                                tls_stream,
                                Some(peer),
                                arrival,
                                cert,
                                policy,
                                hub,
                                watch,
                            )
                            .await,
                        )
                    }
                    Err(e) => {
                        debug!(%peer, error = %e, "TLS handshake failed");
                        if let Some(m) = &policy.metrics {
                            m.connection_error("tls");
                        }
                        None
                    }
                }
            }
        },
    )
    .await;
}

/// Accept plaintext clients forever (insecure; explicitly opted into).
async fn serve_plaintext_clients(
    gate: admission::AdmissionGate,
    listener: TcpListener,
    hub_tx: hub::HubTx,
    policy: Arc<conn::ConnPolicy>,
    shutdown: tokio_util::sync::CancellationToken,
    connections: tokio_util::task::TaskTracker,
) {
    let per_conn_policy = policy.clone();
    serve_tcp_clients(
        gate,
        listener,
        "plaintext",
        policy,
        shutdown,
        connections,
        move |stream, peer| {
            let hub = hub_tx.clone();
            let policy = per_conn_policy.clone();
            async move {
                let watch = conn::PeerClosedWatch::new(&stream);
                let arrival = conn::Arrival {
                    sockname: stream.local_addr().ok(),
                    transport: mqtt_net::Transport::PlainTcp,
                };
                Some(
                    conn::handle_stream_watched(
                        stream,
                        Some(peer),
                        arrival,
                        None,
                        policy,
                        hub,
                        watch,
                    )
                    .await,
                )
            }
        },
    )
    .await;
}

/// Accept MQTT-over-WebSocket clients over plaintext (insecure; explicitly opted into).
/// The WebSocket handshake (per connection, off the accept loop) yields a byte stream that
/// the MQTT engine reads exactly like a TCP socket (ADR 0035).
async fn serve_ws_clients(
    gate: admission::AdmissionGate,
    listener: TcpListener,
    hub_tx: hub::HubTx,
    policy: Arc<conn::ConnPolicy>,
    shutdown: tokio_util::sync::CancellationToken,
    connections: tokio_util::task::TaskTracker,
) {
    let per_conn_policy = policy.clone();
    serve_tcp_clients(
        gate,
        listener,
        "ws",
        policy,
        shutdown,
        connections,
        move |stream, peer| {
            let hub = hub_tx.clone();
            let policy = per_conn_policy.clone();
            async move {
                // Built from the raw socket before WebSocket wraps it (#825).
                let watch = conn::PeerClosedWatch::new(&stream);
                let arrival = conn::Arrival {
                    sockname: stream.local_addr().ok(),
                    transport: mqtt_net::Transport::WebSocket,
                };
                match mqtt_net::ws::accept(stream).await {
                    Ok(ws) => Some(
                        conn::handle_stream_watched(
                            ws,
                            Some(peer),
                            arrival,
                            None,
                            policy,
                            hub,
                            watch,
                        )
                        .await,
                    ),
                    Err(e) => {
                        debug!(%peer, error = %e, "websocket handshake failed");
                        if let Some(m) = &policy.metrics {
                            m.connection_error("ws");
                        }
                        None
                    }
                }
            }
        },
    )
    .await;
}

/// Accept MQTT-over-WebSocket clients over TLS (`wss://`, ADR 0035). TLS is done first with
/// the (reloadable) ADR 0002 acceptor — so the mTLS client-cert **identity** is extracted from
/// the TLS stream exactly as for a TCP TLS client (ADR 0004) — then the WebSocket handshake
/// runs over the TLS stream.
async fn serve_wss_clients(
    gate: admission::AdmissionGate,
    listener: TcpListener,
    acceptor_rx: tokio::sync::watch::Receiver<TlsAcceptor>,
    hub_tx: hub::HubTx,
    policy: Arc<conn::ConnPolicy>,
    shutdown: tokio_util::sync::CancellationToken,
    connections: tokio_util::task::TaskTracker,
) {
    let per_conn_policy = policy.clone();
    serve_tcp_clients(
        gate,
        listener,
        "wss",
        policy,
        shutdown,
        connections,
        move |stream, peer| {
            // Read the current acceptor per accept so a SIGHUP cert reload is served
            // on the next handshake (ADR 0032 T6).
            let acceptor = acceptor_rx.borrow().clone();
            let hub = hub_tx.clone();
            let policy = per_conn_policy.clone();
            async move {
                // Built from the raw socket before TLS and WebSocket wrap it (#825).
                let watch = conn::PeerClosedWatch::new(&stream);
                let arrival = conn::Arrival {
                    sockname: stream.local_addr().ok(),
                    transport: mqtt_net::Transport::WebSocketTls,
                };
                match acceptor.accept(stream).await {
                    Ok(tls) => {
                        // mTLS admission (ADR 0004/0040): the verified leaf cert's CN + serial —
                        // read before the TLS stream is consumed by the WebSocket adapter.
                        let cert = conn::tls_admission(&tls, policy.identity_source);
                        match mqtt_net::ws::accept(tls).await {
                            Ok(ws) => Some(
                                conn::handle_stream_watched(
                                    ws,
                                    Some(peer),
                                    arrival,
                                    cert,
                                    policy,
                                    hub,
                                    watch,
                                )
                                .await,
                            ),
                            Err(e) => {
                                debug!(%peer, error = %e, "websocket handshake failed");
                                if let Some(m) = &policy.metrics {
                                    m.connection_error("ws");
                                }
                                None
                            }
                        }
                    }
                    Err(e) => {
                        debug!(%peer, error = %e, "TLS handshake failed");
                        if let Some(m) = &policy.metrics {
                            m.connection_error("tls");
                        }
                        None
                    }
                }
            }
        },
    )
    .await;
}

/// Accept MQTT-over-QUIC clients (ADR 0036). QUIC mandates TLS 1.3, so the mTLS **identity** is
/// the verified leaf-cert CN read from the connection (ADR 0004), exactly as for a TCP TLS
/// client. The MQTT session runs over the connection's first **bidirectional** stream (the
/// control stream) — multi-stream data streams layer on this foundation.
async fn serve_quic_clients(
    gate: admission::AdmissionGate,
    endpoint: quinn::Endpoint,
    hub_tx: hub::HubTx,
    policy: Arc<conn::ConnPolicy>,
    shutdown: tokio_util::sync::CancellationToken,
    connections: tokio_util::task::TaskTracker,
) {
    loop {
        let incoming = tokio::select! {
            () = shutdown.cancelled() => {
                endpoint.close(0u32.into(), b"shutdown");
                return;
            }
            inc = endpoint.accept() => match inc {
                Some(inc) => inc,
                None => return, // endpoint closed
            },
        };
        // Admission caps (ADR 0041 T1): refuse BEFORE the QUIC/TLS handshake —
        // the remote address is known from the initial datagram.
        let Some(permit) = gate.try_admit(Some(incoming.remote_address().ip())) else {
            incoming.refuse();
            continue;
        };
        let hub = hub_tx.clone();
        let policy = policy.clone();
        let gate = gate.clone();
        // The listener's address, the `sockname` rules see (ADR 0083).
        let sockname = endpoint.local_addr();
        connections.spawn(async move {
            let _permit = permit; // slot freed when the connection task ends
            let conn = match incoming.await {
                Ok(conn) => conn,
                Err(e) => {
                    debug!(error = %e, "QUIC handshake failed");
                    if let Some(m) = &policy.metrics {
                        m.connection_error("tls");
                    }
                    return;
                }
            };
            let peer = conn.remote_address();
            debug!(%peer, "accepted QUIC connection");
            if let Some(m) = &policy.metrics {
                m.connection_accepted("quic");
            }
            // mTLS admission (ADR 0004/0040): the verified leaf cert's CN + serial, from
            // the QUIC handshake.
            let cert = mqtt_net::quic::peer_leaf_cert(&conn)
                .and_then(|c| conn::cert_admission(&c, policy.identity_source));
            let identity = cert.as_ref().map(|c| c.identity.clone());
            // Connection-migration observation (ADR 0036 §3b): QUIC keeps a connection alive
            // across a client path change (Wi-Fi↔cellular, NAT rebind). Watch the remote address
            // on the *same* connection — a change is a migration, not a reconnect — and log +
            // count it. The session, streams, and identity are untouched.
            spawn_quic_migration_watch(conn.clone(), identity.clone(), policy.metrics.clone());
            // Multi-stream mux (ADR 0036): the control stream carries the session; any data
            // streams the client opens feed PUBLISH into the same session, no HoL blocking.
            // A paused session still sees the connection close (#825).
            let watch = conn::PeerClosedWatch::quic(&conn);
            let arrival = conn::Arrival {
                sockname: sockname.ok(),
                transport: mqtt_net::Transport::Quic,
            };
            match mqtt_net::quic::accept_mux(conn).await {
                Ok(mux) => {
                    let outcome = conn::handle_stream_watched(
                        mux,
                        Some(peer),
                        arrival,
                        cert,
                        policy,
                        hub,
                        Some(watch),
                    )
                    .await;
                    if outcome.auth_failed {
                        gate.record_auth_failure(Some(peer.ip()));
                    }
                }
                Err(e) => {
                    debug!(%peer, error = %e, "QUIC connection opened no control stream");
                }
            }
        });
    }
}

/// Watch one QUIC connection for **path migration** (ADR 0036 §3b). QUIC identifies a connection
/// by its connection ID, not the 4-tuple, so it survives a client address change (Wi-Fi↔cellular,
/// NAT rebind) on the *same* connection — no reconnect, no new handshake. Observing
/// `remote_address()` change is how the broker sees it: on a change we log `from → to` for the
/// identity and bump `mqttd_quic_path_migrations_total`. The session, streams, and mTLS identity
/// are untouched. One slow timer per QUIC connection; it does nothing until the path actually moves
/// and stops when the connection closes.
fn spawn_quic_migration_watch(
    conn: quinn::Connection,
    identity: Option<mqtt_auth::Identity>,
    metrics: Option<Arc<mqtt_observability::metrics::Metrics>>,
) {
    const POLL: Duration = Duration::from_millis(500);
    let subject = identity.map_or_else(|| "<anonymous>".to_string(), |i| i.subject);
    tokio::spawn(async move {
        let mut last = conn.remote_address();
        loop {
            tokio::select! {
                _ = conn.closed() => return,
                () = tokio::time::sleep(POLL) => {
                    let cur = conn.remote_address();
                    if cur != last {
                        info!(identity = %subject, from = %last, to = %cur,
                            "QUIC connection migrated to a new client path");
                        if let Some(m) = &metrics {
                            m.quic_path_migrated();
                        }
                        last = cur;
                    }
                }
            }
        }
    });
}

/// Convert a config `Option<u64>` cap into the `Option<usize>` the runtime uses, rejecting a
/// configured `0` (a zero cap is meaningless — unset it to mean "unbounded"). `field` names the
/// config key for the error message.
fn positive_cap(
    field: &str,
    value: Option<u64>,
) -> Result<Option<usize>, Box<dyn std::error::Error>> {
    match value {
        None => Ok(None),
        Some(0) => {
            Err(format!("{field} must be a positive integer (unset it for unbounded)").into())
        }
        Some(v) => Ok(Some(
            usize::try_from(v).map_err(|_| format!("{field} is too large: {v}"))?,
        )),
    }
}

/// The per-client / global state quotas (ADR 0041 T3/T4) from the config. Shared by startup and
/// the config-reload apply path (ADR 0046 T4), so both derive the same live-swappable quotas.
fn quotas_from_config(config: &Config) -> Result<hub::Quotas, Box<dyn std::error::Error>> {
    Ok(hub::Quotas {
        max_subscriptions_per_client: positive_cap(
            "limits.max_subscriptions_per_client",
            config.limits.max_subscriptions_per_client,
        )?,
        max_retained_messages: positive_cap(
            "limits.max_retained_messages",
            config.limits.max_retained_messages,
        )?,
        max_sessions: positive_cap("limits.max_sessions", config.limits.max_sessions)?,
    })
}

/// The runtime acceptance gate (ADR 0046 T4): can this config be built into every derived
/// runtime value the broker boots with? Runs the same fallible conversions startup does — wire
/// limits (packet-size fits u32, publish-rate positive), queue limits (queued-messages fits
/// usize, valid overflow enum), the state quotas, the admission caps, the disk watermark, and
/// the min-replicas write floor — so a config that could not start is rejected *before* it is
/// swapped in live. Returns a human-readable reason on the first failure.
fn runtime_precheck(config: &Config) -> Result<(), String> {
    fn ok<T>(r: Result<T, Box<dyn std::error::Error>>) -> Result<(), String> {
        r.map(|_| ()).map_err(|e| e.to_string())
    }
    ok(wire_limits_from_config(config))?;
    ok(queue_limits_from_config(config))?;
    ok(subscriber_limits_from_config(config))?;
    ok(quotas_from_config(config))?;
    ok(positive_cap(
        "limits.max_connections",
        config.limits.max_connections,
    ))?;
    ok(positive_cap(
        "limits.max_connections_per_ip",
        config.limits.max_connections_per_ip,
    ))?;
    if config.durable.store_max_bytes == Some(0) {
        return Err("durable.store_max_bytes must be a positive integer".to_string());
    }
    // The min-replicas write floor (issue #239). `durable` is restart-scoped, so a reload
    // that changes it is only reported by `apply_live_config` as a requires-RESTART section
    // — which is exactly why the check belongs here too: accepting an unsatisfiable floor
    // live would commit a config that bricks the NEXT boot (`resolve_write_floor` errors
    // out of `main`), hours later and detached from the reload that caused it.
    resolve_write_floor(config)?;
    // Ephemeral durability without the opt-in (issue #240). Already rejected by
    // `Config::validate()` — which every gate (startup, `--check-config`, the reload's
    // `Config::load`) runs by construction — so this is belt-and-braces through the
    // SAME helper, keeping the reload acceptance gate self-sufficient (#239 round 2)
    // and the message drift-proof. Last, so a more specific failure is reported first.
    config.refuse_unopted_ephemeral_durability()?;
    Ok(())
}

/// What the rules may call beyond the built-in functions on this node, and the rules
/// file loaded with it, at startup.
///
/// `jq`, where `rules.jq` switches it on (ADR 0086 D13), is read here, once. Nothing of
/// the WebAssembly runtime exists until a rules file that calls `jq` is loaded, so the
/// host is not asked here whether it could run it: a file that calls `jq` where it is
/// off, or cannot run, fails to load with the reason, and that refuses the boot.
///
/// So is the store the rules keep their state in (ADR 0085): one for the life of the
/// process, under `rules.state_max_bytes`, or none where that is `0`.
#[allow(clippy::type_complexity)]
fn rules_at_startup(
    live: &Arc<RwLock<Config>>,
) -> Result<
    (
        mqtt_rules::Functions,
        Option<Arc<mqttd::rule_state::Store>>,
        mqtt_rules::RuleSet,
    ),
    String,
> {
    let snap = live
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (functions, rule_state) = mqttd::rules::functions_and_state_from_config(&snap.rules);
    // Before the rules load: a write to an `eventual` namespace is stamped with this
    // node's clock and counted under its id (ADR 0085 D6).
    if let Some(store) = &rule_state {
        store.set_node(&snap.node.id);
    }
    match &functions.jq {
        mqtt_rules::JqSwitch::Off => {}
        mqtt_rules::JqSwitch::Unavailable(why) => {
            warn!("rules.jq is on, but {why}: a rules file that calls jq will not load (ADR 0086)");
        }
        mqtt_rules::JqSwitch::On(jq) => info!(
            default_timeout_ms = snap.rules.jq_default_timeout_ms,
            function_max_ms = snap.rules.function_max_ms,
            env = snap.rules.jq_env.len(),
            module_sha256 = mqtt_rules::Jq::module_sha256().unwrap_or("unknown"),
            loaded = jq.is_loaded(),
            "rules.jq is on: rules may call jq; its module is compiled when a rules file \
             first does (ADR 0086)"
        ),
    }
    let rules = mqttd::rules::load_with(snap.rules.file.as_deref(), &functions)
        .map_err(|e| format!("rules: {e}"))?;
    let namespaces: Vec<&str> = rules.state_namespaces().map(|(name, _)| name).collect();
    if !namespaces.is_empty() {
        info!(
            namespaces = namespaces.len(),
            max_bytes = snap.rules.state_max_bytes,
            "rules: the rules keep state between messages, in memory on this node (ADR 0085): \
             it starts empty and is bounded by rules.state_max_bytes"
        );
    }
    Ok((functions, rule_state, rules))
}

/// The config sections that changed between `old` and `new` **and are not live-swappable** — i.e.
/// changes that only take effect after a restart (ADR 0046 T4). The live-swappable fields are
/// masked out before comparing: the policy paths + `allow_anonymous` (rebuilt by the reloader)
/// and the state quotas (pushed to the hub). Everything else — listeners, cluster/SWIM, durable,
/// wire limits, observability, runtime, node identity, and the TLS *paths* — requires a restart.
fn requires_restart(old: &Config, new: &Config) -> Vec<&'static str> {
    // Blank the live-swappable fields so only restart-relevant differences remain.
    let mask = |c: &Config| {
        let mut c = c.clone();
        c.security.allow_anonymous = false;
        c.security.password_file = None;
        // Carried by the authenticator chain the reload rebuilds (issue #670).
        c.security.require_password_with_certificate = false;
        c.security.acl_file = None;
        c.security.jwt = Jwt::default();
        c.limits.max_subscriptions_per_client = None;
        c.limits.max_retained_messages = None;
        c.limits.max_sessions = None;
        // The admin role lists are read from the live config per request (ADR 0081 §1).
        c.admin.viewers = Vec::new();
        c.admin.operators = Vec::new();
        // The admin TLS material is rebuilt by the reloader (ADR 0081 T18).
        c.admin.cert = None;
        c.admin.key = None;
        c.admin.client_ca = None;
        // A changed replication factor is proposed to the running cluster (ADR 0080 §4).
        c.durable.replicas = 0;
        c
    };
    let (o, n) = (mask(old), mask(new));
    let mut changed = Vec::new();
    if o.node != n.node {
        changed.push("node");
    }
    if o.listeners != n.listeners {
        changed.push("listeners");
    }
    if o.tls != n.tls {
        changed.push("tls");
    }
    if o.security != n.security {
        changed.push("security");
    }
    if o.cluster != n.cluster {
        changed.push("cluster");
    }
    if o.durable != n.durable {
        changed.push("durable");
    }
    if o.limits != n.limits {
        changed.push("limits");
    }
    if o.observability != n.observability {
        changed.push("observability");
    }
    if o.runtime != n.runtime {
        changed.push("runtime");
    }
    // The backup task is wired at startup (its destination, schedule and store handles), so
    // a changed [backup] section is staged, not live (ADR 0062).
    if o.backup != n.backup {
        changed.push("backup");
    }
    // The admin listener's bind and peer port are bound at startup (ADR 0081); its
    // certificate, key and client CA are rebuilt by the reload (T18).
    if o.admin != n.admin {
        changed.push("admin");
    }
    // What `jq` is on this node is read at startup (ADR 0086 D13); every other
    // `[rules]` key is live.
    let jq = |c: &Config| {
        (
            c.rules.jq,
            c.rules.jq_default_timeout_ms,
            c.rules.jq_env.clone(),
        )
    };
    if jq(old) != jq(new) {
        changed.push("rules.jq");
    }
    // So is what a declared module may be shown of the environment (D9).
    if o.rules.functions_env != n.rules.functions_env {
        changed.push("rules.functions_env");
    }
    // And the ceiling on one call of `jq` or of a module's function: the instance
    // pools are made with it.
    if o.rules.function_max_ms != n.rules.function_max_ms {
        changed.push("rules.function_max_ms");
    }
    // The rule state's ceiling is the store's, which is made at startup (ADR 0085 D1).
    if o.rules.state_max_bytes != n.rules.state_max_bytes {
        changed.push("rules.state_max_bytes");
    }
    // So is the pace of its expiry events, which the store's task is started with (D7).
    if o.rules.state_expiry_per_sec != n.rules.state_expiry_per_sec {
        changed.push("rules.state_expiry_per_sec");
    }
    changed
}

/// Apply the live-swappable half of a committed config reload (ADR 0046 T4): push the (possibly
/// changed) state quotas to the hub, and log + audit every changed non-live section as
/// requires-restart so an operator knows those edits are staged but not yet in effect. The policy
/// half (ACL/auth/TLS/CRL) is applied by the reloader itself, before this runs.
fn apply_live_config(
    old: &Config,
    new: &Config,
    hub: &hub::HubTx,
    audit: &Arc<dyn AuditSink>,
    replica_change: Option<&mqtt_cluster::replica_change::ReplicaChangeControl>,
    rules: Option<&mqttd::rules::RulesObserve>,
) -> Vec<String> {
    // Quotas are live: push the new set (idempotent when unchanged). precheck guaranteed they
    // build, so this does not error.
    if let Ok(quotas) = quotas_from_config(new) {
        let _ = hub.send(hub::HubCommand::SetQuotas(quotas));
    }
    // Watching the rules is live (ADR 0084): applied here, from the committed config —
    // never from a candidate a reload may still reject.
    if let Some(observe) = rules {
        observe.apply(&new.rules, trace_exposure(new));
    }
    // Rules writers for a file the broker cannot replace (ADR 0084): said at boot, and
    // again on every reload while it lasts.
    if let Some(line) = mqttd::admin::rules::unwritable_warning(&new.rules) {
        warn!("{line}");
    }
    // A changed replication factor is a proposal to the running cluster (ADR 0080 §4): the
    // lease leader opens the change when the cluster can take it, and `/statusz` shows its
    // progress or why it was refused or held.
    if new.durable.replicas != old.durable.replicas {
        if let Some(control) = replica_change {
            info!(
                from = old.durable.replicas,
                to = new.durable.replicas,
                "config reload: durable.replicas changed; proposing the new replication \
                 factor to the cluster (ADR 0080)"
            );
            audit.record(
                "config.reload",
                None,
                &format!("durable.replicas proposed: {}", new.durable.replicas),
            );
            control.propose(new.durable.replicas);
        }
    }
    let restart = requires_restart(old, new);
    if !restart.is_empty() {
        let sections = restart.join(", ");
        warn!(
            sections = %sections,
            "config reload: settings changed that require a RESTART to take effect — the running \
             values are kept for now"
        );
        audit.record(
            "config.reload",
            None,
            &format!("requires-restart sections: {sections}"),
        );
    }
    restart.into_iter().map(String::from).collect()
}

/// Resolve the config-file path (`--config <path>` / `--config=<path>`, else `MQTTD_CONFIG`)
/// and load the layered configuration — defaults < TOML file < `MQTTD_*` env — then validate it
/// (ADR 0046 T2). The command-line flag wins over the env var.
///
/// # Errors
/// A `--config` flag with no value, an unreadable/malformed file, an unparseable env value, or a
/// config that fails validation.
fn load_config() -> Result<Config, Box<dyn std::error::Error>> {
    let path = config_path()?;
    if let Some(p) = &path {
        info!(path = %p.display(), "loading configuration file (ADR 0046)");
    }
    let cfg = Config::load(path.as_deref())?;
    // The warn posture (issue #230, ADR 0058 T4) ignores keys a NEWER config
    // carries — one loud line per key, every boot, so a long-forgotten skew
    // setting cannot silently eat a typo forever.
    for key in &cfg.ignored_keys {
        warn!(
            key = %key,
            "config key IGNORED (runtime.config_unknown_keys = \"warn\"): unknown \
             to this broker version — a config written for a newer broker, or a typo \
             this posture cannot catch (ADR 0058 T4)"
        );
    }
    Ok(cfg)
}

/// Every flag `mqttd` recognises (#169). A dash-prefixed argument not in this list is a
/// mistake, not a silent boot. Values (a `--config` path, a `--hash-password` username, a
/// `--probe` path) do not start with `-`, so they are never mistaken for flags.
const KNOWN_FLAGS: &[&str] = &[
    "--check-config",
    "--check-rules",
    "--rule-test",
    "--sql",
    "--topic",
    "--payload",
    "--clientid",
    "--username",
    "--qos",
    "--event",
    "--sequence",
    "--show-state",
    "--preflight",
    "--print-config",
    "--check-tls",
    "--config",
    "--hash-password",
    "--probe",
    "--url",
    "--decommission",
    "--backup",
    "--pid",
    "--timeout",
    "--version",
    "-V",
    "--help",
    "-h",
];

/// The dash-prefixed arguments `mqttd` does not recognise. Pure over the argument list so
/// it is unit-testable without spawning the binary (#169).
fn unknown_flags<I: IntoIterator<Item = String>>(args: I) -> Vec<String> {
    // A lone `-` is a value (`--sequence -`: standard input), never a flag.
    args.into_iter()
        .filter(|a| a.starts_with('-') && a != "-" && !KNOWN_FLAGS.contains(&a.as_str()))
        .collect()
}

/// Validate command shape as well as flag spelling (#544). No config, stdin,
/// network or process signals are touched here. Values must follow their option;
/// positional arguments are allowed only immediately after hash/probe commands.
fn validate_cli(args: &[String]) -> Result<(), String> {
    // `--admin <verb> …` (ADR 0081) owns everything after it; its own validator applies.
    if let Some(rest) = args.strip_prefix(&["--admin".to_string()]) {
        return mqttd::admin::cli::validate(rest);
    }
    let unknown = unknown_flags(args.iter().cloned());
    if !unknown.is_empty() {
        return Err(format!("unrecognised argument(s): {}", unknown.join(", ")));
    }
    let mut mode = None;
    let mut options = std::collections::BTreeSet::new();
    let mut preflight = false;
    let mut show_state = false;
    let mut tokens = args.iter().map(String::as_str).peekable();
    while let Some(arg) = tokens.next() {
        match arg {
            "--config" | "--url" | "--pid" | "--timeout" | "--sql" | "--topic" | "--payload"
            | "--clientid" | "--username" | "--qos" | "--event" | "--sequence" => {
                if !options.insert(arg) {
                    return Err(format!("repeated option: {arg}"));
                }
                // `--sequence -` reads the sequence from standard input.
                let value = tokens.next().filter(|value| {
                    !value.is_empty()
                        && (!value.starts_with('-') || (arg == "--sequence" && *value == "-"))
                });
                if value.is_none() {
                    return Err(format!("{arg} requires a value"));
                }
            }
            // A modifier, not a command: `--check-config --preflight` (issue #671).
            "--preflight" => {
                if std::mem::replace(&mut preflight, true) {
                    return Err("repeated option: --preflight".to_string());
                }
            }
            // A modifier of `--rule-test --sequence`: print the store at the end.
            "--show-state" => {
                if std::mem::replace(&mut show_state, true) {
                    return Err("repeated option: --show-state".to_string());
                }
            }
            "--check-config" | "--print-config" | "--check-tls" | "--hash-password" | "--probe"
            | "--decommission" | "--backup" | "--check-rules" | "--rule-test" | "--version"
            | "-V" | "--help" | "-h" => {
                if let Some(previous) = mode.replace(arg) {
                    return Err(format!("choose one command, not {previous} and {arg}"));
                }
                if matches!(arg, "--hash-password" | "--probe" | "--check-rules") {
                    if let Some(value) = tokens.next_if(|value| !value.starts_with('-')) {
                        if value.is_empty() || (arg == "--probe" && !value.starts_with('/')) {
                            return Err(format!(
                                "invalid positional argument for {arg}: {value:?}"
                            ));
                        }
                    }
                }
            }
            _ => return Err(format!("unexpected positional argument: {arg:?}")),
        }
    }
    let mode = mode.unwrap_or("start");
    if preflight && mode != "--check-config" {
        return Err(format!("--preflight is not valid with {mode}"));
    }
    if mode == "--rule-test" && !options.contains("--sql") && !options.contains("--sequence") {
        return Err(
            "--rule-test requires --sql <statement> (or --sequence <file>, to replay a \
             sequence through the configured rules file)"
                .to_string(),
        );
    }
    if show_state && !(mode == "--rule-test" && options.contains("--sequence")) {
        return Err("--show-state is valid only with --rule-test --sequence".to_string());
    }
    for option in options {
        let allowed = match option {
            "--config" => matches!(
                mode,
                "start"
                    | "--check-config"
                    | "--print-config"
                    | "--check-tls"
                    | "--probe"
                    | "--backup"
                    | "--check-rules"
                    | "--rule-test"
            ),
            "--sql" | "--topic" | "--payload" | "--clientid" | "--username" | "--qos"
            | "--event" | "--sequence" => mode == "--rule-test",
            "--url" => mode == "--probe",
            "--pid" | "--timeout" => matches!(mode, "--decommission" | "--backup"),
            _ => unreachable!("only value options enter this set"),
        };
        if !allowed {
            return Err(format!("{option} is not valid with {mode}"));
        }
    }
    Ok(())
}

/// Fail usage errors before any command dispatch, including help/version.
fn reject_invalid_cli() {
    let args = std::env::args_os()
        .skip(1)
        .map(|arg| {
            arg.into_string()
                .map_err(|_| "arguments must be valid UTF-8".to_string())
        })
        .collect::<Result<Vec<_>, _>>();
    if let Err(error) = args.and_then(|args| validate_cli(&args)) {
        eprintln!("mqttd: {error}");
        eprintln!("Try 'mqttd --help' for the list of flags.");
        std::process::exit(2);
    }
}

/// One-screen usage for `--help`.
fn print_usage() {
    // A raw string, laid out as printed: a `\` line continuation would strip the
    // indentation of every wrapped description line.
    outln!(
        r"mqttd {} — a security-first, cluster-native MQTT broker

USAGE:
  mqttd                     start the broker (configured by MQTTD_* env / --config)
  mqttd --config <path>     start with a TOML config file (env still overlays)
  mqttd --check-config      validate the effective config and exit (no ports bound)
  mqttd --check-config --preflight
                            ...and this host: open every referenced file as the
                            current user, resolve every bind
  mqttd --print-config      print the effective config (secrets fingerprinted)
  mqttd --check-tls         check every configured certificate, key, CA and CRL
  mqttd --check-rules [f]   validate a rules file and list its rules (default: the
                            rules.file of the effective config, which is checked too);
                            jq() is allowed where the effective config sets rules.jq
  mqttd --rule-test --sql <statement>
                            run one rule statement against a simulated publish
                            (--topic t --payload p --clientid c --username u --qos n)
                            or, for a $events statement, a sample event (--event e);
                            jq() runs where the effective config sets rules.jq
  mqttd --rule-test [--sql <statement>] --sequence <file> [--show-state]
                            replay a sequence of messages (one JSON object per line:
                            at or after, topic, payload, qos, retain, clientid,
                            username, event; - reads standard input) on a store of its
                            own and a clock the sequence drives; prints each step's
                            outputs and what it changed in the store, and with
                            --show-state the store at the end. Without --sql: through
                            every rule of the configured rules file, actions included
  mqttd --hash-password [u] print an Argon2id password-file line and exit
  mqttd --probe [/readyz]   query the running broker's health endpoint and exit
  mqttd --decommission      drain and gracefully stop the running broker
  mqttd --backup            take an online backup on the running broker and wait
  mqttd --admin <verb>      call a running broker's admin API (mqttd --admin help)
  mqttd --version           print the version and exit
  mqttd --help              print this help and exit

OPTIONS:
  --config <path>          config for startup, --check-config, --print-config,
                           --check-tls, --check-rules, --probe or --backup
  --url <host:port>        explicit endpoint for --probe
  --pid <n>                target process for --decommission or --backup
  --timeout <secs>         deadline for --decommission or --backup

Choose one command. Unexpected, repeated or misplaced arguments exit 2 before startup.
Configuration is via MQTTD_* environment variables and/or a --config TOML file;
see docs/mqttd.example.toml and the README.",
        env!("CARGO_PKG_VERSION")
    );
}

/// Validate the config the broker would boot with (file from `--config` / `MQTTD_CONFIG`,
/// layered under the `MQTTD_*` env), then exit — **without binding any port or starting the
/// hub** (ADR 0046 T3). For CI gates and pre-rollout operator checks: `mqttd --check-config`
/// (optionally with `--config <path>`). Exit `0` + `config OK` on success; exit `1` + a clear,
/// located error on failure; exit `2` if the invocation itself is malformed.
fn check_config() -> ! {
    match check_config_inner() {
        Ok((Some(path), jq, ceiling, tls)) => {
            outln!(
                "config OK: {} + MQTTD_* env overlay validates",
                path.display()
            );
            report_jq(jq, ceiling);
            report_tls_expiry(&tls);
            std::process::exit(0);
        }
        Ok((None, jq, ceiling, tls)) => {
            outln!("config OK: defaults + MQTTD_* env overlay validates (no config file set)");
            report_jq(jq, ceiling);
            report_tls_expiry(&tls);
            std::process::exit(0);
        }
        Err(CheckError::Usage(e)) => {
            eprintln!("error: {e}");
            std::process::exit(2);
        }
        Err(CheckError::Invalid { path, error }) => {
            match path {
                Some(p) => eprintln!("config INVALID ({}): {error}", p.display()),
                None => eprintln!("config INVALID: {error}"),
            }
            std::process::exit(1);
        }
    }
}

/// `mqttd --check-rules [<file>]` (ADR 0083): load a rules file exactly as startup and a
/// reload load it, print its warnings and a verdict, and exit. Without a file argument the
/// effective config's `rules.file` is checked. Exit `0` OK, `1` invalid, `2` usage.
fn check_rules_cli() -> ! {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let named = args
        .iter()
        .skip_while(|a| *a != "--check-rules")
        .nth(1)
        .filter(|v| !v.starts_with('-'))
        .cloned();
    // The effective config says which file (unless one is named) and whether the rules
    // may call `jq` (`rules.jq`, ADR 0086): the file is loaded as the broker with this
    // configuration, on this host, would load it.
    let rules = match &named {
        Some(_) => rules_config_or_default(),
        None => load_config_or_exit().rules,
    };
    let functions = mqttd::rules::functions_from_config(&rules);
    let Some(file) = named.or(rules.file) else {
        eprintln!(
            "error: no rules file — pass one (mqttd --check-rules <file>) or set rules.file / \
             MQTTD_RULES_FILE"
        );
        std::process::exit(2);
    };
    match mqtt_rules::RuleSet::load_with(Path::new(&file), &functions) {
        Ok(loaded) => {
            for w in &loaded.warnings {
                eprintln!("warning: {w}");
            }
            outln!(
                "rules OK: {file}: {} rule(s), {} enabled, sha256 {}",
                loaded.rules.len(),
                reload::enabled_rules(&loaded.rules),
                loaded.rules.digest()
            );
            // The modules the file declares (ADR 0086 D9), each as it was loaded.
            for module in loaded.rules.modules() {
                let functions: Vec<&str> = module.functions().iter().map(|f| &*f.name).collect();
                outln!(
                    "  module {} ({} {}, sha256 {}): {}",
                    module.name(),
                    module.described_name(),
                    module.version(),
                    module.sha256(),
                    functions.join(", ")
                );
            }
            // One line per rule, in the order they run (id order).
            for rule in loaded.rules.rules() {
                let from: Vec<String> = rule
                    .topics()
                    .iter()
                    .map(|t| format!("\"{t}\""))
                    .chain(
                        rule.events()
                            .iter()
                            .map(|k| format!("\"$events/{}\"", k.event_name().replace('.', "/"))),
                    )
                    .collect();
                outln!(
                    "  {} ({}): FROM {}, {} action(s)",
                    rule.id(),
                    if rule.enabled() {
                        "enabled"
                    } else {
                        "disabled"
                    },
                    from.join(", "),
                    rule.action_count()
                );
            }
            std::process::exit(0);
        }
        Err(e) => {
            eprintln!("rules INVALID ({file}): {e}");
            std::process::exit(1);
        }
    }
}

/// `mqttd --rule-test --sql <statement> …` (ADR 0083): EMQX's "SQL test" — run one
/// statement against a simulated publish, or a sample event for a `$events` statement,
/// and print each output as JSON, one per line.
fn rule_test_cli() -> ! {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let opt = |name: &str| args.iter().skip_while(|a| *a != name).nth(1).cloned();
    if let Some(sequence) = opt("--sequence") {
        rule_test_sequence(&sequence, &opt, args.iter().any(|a| a == "--show-state"));
    }
    let sql = opt("--sql").unwrap_or_default();
    let topic = opt("--topic").unwrap_or_else(|| "t/1".to_string());
    let payload = bytes::Bytes::from(opt("--payload").unwrap_or_else(|| "{}".to_string()));
    let clientid = opt("--clientid").unwrap_or_else(|| "test-client".to_string());
    let username = opt("--username");
    let qos = match opt("--qos").as_deref() {
        None | Some("0") => 0,
        Some("1") => 1,
        Some("2") => 2,
        Some(other) => {
            eprintln!("error: --qos takes 0, 1 or 2, not {other:?}");
            std::process::exit(2);
        }
    };
    let props = mqtt_core::AppProperties::default();
    let mut input = mqtt_rules::PublishInput::new(&clientid, &topic, &payload, qos, &props);
    input.username = username.as_deref();
    input.node = "rule-test";
    // `jq` is what the effective config makes it (`rules.jq`, ADR 0086): off unless
    // switched on, and then with the configured timeout and environment.
    let rules = rules_config_or_default();
    let functions = mqttd::rules::functions_from_config(&rules);
    // A statement may call the functions of the modules the configured rules file
    // declares (D9). A file that cannot be read, or whose modules do not load, leaves
    // the statement without them, and says so.
    let functions = match rules
        .file
        .as_deref()
        .map(|file| (file, std::fs::read_to_string(file)))
    {
        Some((file, Ok(text))) => functions.declaring(&text).unwrap_or_else(|e| {
            eprintln!("warning: {file}: {e}; its [functions] are not available to the statement");
            functions
        }),
        _ => functions,
    };
    // A statement that selects events runs against a sample of one: the one --event
    // names, else its first event when it selects no topic.
    let event = match (
        mqtt_rules::statement_sources_with(&sql, &functions),
        opt("--event"),
    ) {
        (Err(e), _) => {
            eprintln!("rule test FAILED: {e}");
            std::process::exit(1);
        }
        (Ok(_), Some(name)) => {
            let Some(kind) = mqtt_rules::EventKind::parse(&name) else {
                let names: Vec<&str> = mqtt_rules::EventKind::ALL
                    .iter()
                    .map(|k| k.event_name())
                    .collect();
                eprintln!(
                    "error: --event takes one of {}, not {name:?}",
                    names.join(", ")
                );
                std::process::exit(2);
            };
            Some(kind)
        }
        (Ok((topics, events)), None) if topics.is_empty() => events.first().copied(),
        (Ok(_), None) => None,
    };
    let sample;
    let input: &dyn mqtt_rules::Input = match event {
        Some(kind) => {
            // A client of the default plaintext listener, as a real event would show it.
            let client = mqtt_rules::ClientInfo {
                clientid: &clientid,
                username: username.as_deref(),
                peer: "127.0.0.1:52345".parse().ok(),
                sockname: "127.0.0.1:1883".parse().ok(),
                node: "rule-test",
            };
            sample = mqtt_rules::EventInput::sample_message(kind, &client, &topic, qos, &payload);
            eprintln!("(a sample {} event)", kind.event_name());
            &sample
        }
        None => &input,
    };
    match mqtt_rules::test_sql_with(&sql, input, &functions) {
        Ok(outputs) if outputs.is_empty() => {
            outln!("(no output: the statement's WHERE / INCASE did not match this message)");
            std::process::exit(0);
        }
        Ok(outputs) => {
            for o in outputs {
                outln!("{o}");
            }
            std::process::exit(0);
        }
        Err(e) => {
            eprintln!("rule test FAILED: {e}");
            std::process::exit(1);
        }
    }
}

/// `mqttd --rule-test [--sql <statement>] --sequence <file> [--show-state]` (ADR 0085
/// D11): replay a sequence of messages through one statement, or through every rule of
/// the configured rules file, on a store of its own and a clock the sequence drives
/// ([`mqttd::rule_replay`]). Prints each step's outputs and what it changed in the
/// store. Exit `0`; `1` when a rule failed in a step, when nothing in the sequence was
/// selected, or when the statement or the rules file does not load; `2` for a usage
/// error, a sequence that cannot be read included.
fn rule_test_sequence(sequence: &str, opt: &dyn Fn(&str) -> Option<String>, show_state: bool) -> ! {
    use mqttd::rule_replay::{parse_sequence, Defaults, Replay};
    let usage = |e: String| -> ! {
        eprintln!("error: {e}");
        std::process::exit(2);
    };
    let mut defaults = Defaults::default();
    if let Some(topic) = opt("--topic") {
        defaults.topic = topic;
    }
    if let Some(payload) = opt("--payload") {
        defaults.payload = bytes::Bytes::from(payload);
    }
    if let Some(clientid) = opt("--clientid") {
        defaults.clientid = clientid;
    }
    defaults.username = opt("--username");
    defaults.qos = match opt("--qos").as_deref() {
        None | Some("0") => 0,
        Some("1") => 1,
        Some("2") => 2,
        Some(other) => usage(format!("--qos takes 0, 1 or 2, not {other:?}")),
    };
    if let Some(name) = opt("--event") {
        let Some(kind) = mqtt_rules::EventKind::parse(&name) else {
            let names: Vec<&str> = mqtt_rules::EventKind::ALL
                .iter()
                .map(|k| k.event_name())
                .collect();
            usage(format!(
                "--event takes one of {}, not {name:?}",
                names.join(", ")
            ));
        };
        defaults.event = Some(kind);
    }
    let steps = if sequence == "-" {
        parse_sequence(std::io::stdin().lock(), &defaults)
    } else {
        std::fs::File::open(sequence)
            .map_err(|e| e.to_string())
            .and_then(|file| parse_sequence(std::io::BufReader::new(file), &defaults))
    };
    let steps = match steps {
        Ok(steps) => steps,
        Err(e) if sequence == "-" => usage(format!("the sequence on standard input: {e}")),
        Err(e) => usage(format!("{sequence}: {e}")),
    };
    // What the rules may call is what the effective config makes it, as for one
    // message. Their state is in the replay's own store whatever the config says; the
    // config gives only its ceiling (`rules.state_max_bytes`).
    let rules = rules_config_or_default();
    let functions = mqttd::rules::functions_from_config(&rules);
    let (replay, what) = match (opt("--sql"), rules.file.as_deref()) {
        (Some(sql), file) => {
            let functions = match file.map(|file| (file, std::fs::read_to_string(file))) {
                Some((file, Ok(text))) => functions.declaring(&text).unwrap_or_else(|e| {
                    eprintln!(
                        "warning: {file}: {e}; its [functions] are not available to the statement"
                    );
                    functions
                }),
                _ => functions,
            };
            match Replay::statement(&sql, &functions) {
                Ok(replay) => (replay, "the statement's FROM"),
                Err(e) => {
                    eprintln!("rule test FAILED: {e}");
                    std::process::exit(1);
                }
            }
        }
        (None, Some(file)) => match Replay::rules_file(Path::new(file), &functions) {
            Ok(replay) => (replay, "an enabled rule of the rules file"),
            Err(e) => {
                eprintln!("rules INVALID ({file}): {e}");
                std::process::exit(1);
            }
        },
        (None, None) => usage(
            "--rule-test --sequence without --sql replays the sequence through the configured \
             rules file, and none is set (rules.file / MQTTD_RULES_FILE)"
                .to_string(),
        ),
    };
    for w in replay.warnings() {
        eprintln!("warning: {w}");
    }
    let report = replay.run(&steps);
    out!("{}", report.text(show_state));
    let failed = report.failed();
    if failed > 0 {
        eprintln!(
            "rule test FAILED: {failed} of {} steps had a rule or an action fail",
            report.steps.len()
        );
        std::process::exit(1);
    }
    if !report.selected() {
        eprintln!("rule test FAILED: nothing in the sequence is selected by {what}");
        std::process::exit(1);
    }
    std::process::exit(0);
}

/// The effective config's `[rules]`, for the commands that are about a rules file or a
/// statement someone names and need the config only to know whether `jq` is switched
/// on (ADR 0086). Read without validating the rest: a rules file is checked, and a
/// statement tried, on machines where no broker could start. A config that cannot
/// even be read is said, and `jq` is then off, as it is by default.
fn rules_config_or_default() -> mqtt_config::Rules {
    let loaded = config_path()
        .map_err(|e| e.to_string())
        .and_then(|path| Config::load_unvalidated(path.as_deref()).map_err(|e| e.to_string()));
    match loaded {
        Ok(config) => config.rules,
        Err(e) => {
            eprintln!(
                "warning: the effective config cannot be read ({e}); jq() is taken as \
                 switched off (rules.jq)"
            );
            mqtt_config::Rules::default()
        }
    }
}

/// Load the config the broker would boot with, for the offline commands that read it
/// (ADR 0081 T11/T12). Exits `2` on a usage error and `1` on an invalid config, with the
/// same messages as `--check-config`.
fn load_config_or_exit() -> Config {
    let path = match config_path() {
        Ok(p) => p,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(2);
        }
    };
    match Config::load(path.as_deref()) {
        Ok(c) => c,
        Err(error) => {
            match path {
                Some(p) => eprintln!("config INVALID ({}): {error}", p.display()),
                None => eprintln!("config INVALID: {error}"),
            }
            std::process::exit(1);
        }
    }
}

/// `mqttd --print-config [--config <path>]` (ADR 0081 T11): print the effective config —
/// defaults < file < `MQTTD_*` env, validated exactly as at boot — as TOML, with every
/// secret replaced by its fingerprint, and exit. Binds nothing.
fn print_config() -> ! {
    let config = load_config_or_exit();
    for key in &config.ignored_keys {
        eprintln!("warning: config key IGNORED (runtime.config_unknown_keys = \"warn\"): {key}");
    }
    match mqttd::config_view::redacted_toml(&config) {
        Ok(toml) => {
            out!("{toml}");
            std::process::exit(0);
        }
        Err(e) => {
            eprintln!("error: cannot render the config: {e}");
            std::process::exit(1);
        }
    }
}

/// `mqttd --check-tls [--config <path>]` (ADR 0081 T12): check every TLS material set the
/// config names — files load, key matches, chain order, validity window, names, CA
/// bundle, CRL — one line per check, and exit `1` if any check failed.
fn check_tls() -> ! {
    let config = load_config_or_exit();
    let findings = mqttd::tls_check::check_config(&config, std::time::SystemTime::now());
    for f in &findings {
        outln!("{f}");
    }
    let count = |level| findings.iter().filter(|f| f.level == level).count();
    let (failed, warned) = (
        count(mqttd::tls_check::Level::Fail),
        count(mqttd::tls_check::Level::Warn),
    );
    if failed > 0 {
        outln!("TLS check FAILED: {failed} failure(s), {warned} warning(s)");
        std::process::exit(1);
    }
    outln!("TLS check OK: {warned} warning(s)");
    std::process::exit(0);
}

/// `mqttd --probe [/readyz|/livez] [--url <host:port>]`: ask this node's own health
/// endpoint and exit `0` only on `200 OK`.
///
/// The image is distroless — no shell, no `curl`, no `wget`. Kubernetes does not care
/// (an `httpGet` probe is performed by the kubelet, outside the container), but Docker
/// Compose, Podman and systemd all express health as *a command the container or unit
/// runs*, and there was no command to run. Compose files were therefore reduced to
/// health checks that could not fail — which is worse than none, because the orchestrator
/// then reports a wedged broker as healthy.
///
/// Defaults to `/readyz` on the configured `MQTTD_HEALTH_BIND`, with `0.0.0.0` rewritten
/// to `127.0.0.1` (you cannot connect *to* a wildcard). Speaks just enough HTTP/1.0 to
/// ask the question, using the same tokio runtime the broker already links.
async fn probe_health() -> ! {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let idx = args.iter().position(|a| a == "--probe").unwrap_or(0);
    // `--probe /livez` — a path argument, if the next token is one (not another flag).
    let path = args
        .get(idx + 1)
        .filter(|a| a.starts_with('/'))
        .cloned()
        .unwrap_or_else(|| "/readyz".to_string());
    let explicit_url = args
        .iter()
        .position(|a| a == "--url")
        .and_then(|i| args.get(i + 1))
        .cloned();

    let Some(target) = explicit_url.or_else(health_bind_from_config) else {
        eprintln!(
            "error: no health endpoint to probe. Set MQTTD_HEALTH_BIND (or pass \
             --url <host:port>) — the broker serves /livez and /readyz there."
        );
        std::process::exit(2);
    };
    // A wildcard bind is not an address you can dial.
    let target = target
        .replace("0.0.0.0:", "127.0.0.1:")
        .replace("[::]:", "[::1]:");

    // `serve` already runs on the process runtime, so this awaits on it rather
    // than building a nested one (which panics).
    match probe_once(&target, &path).await {
        Ok(200) => {
            outln!("{path} 200");
            std::process::exit(0);
        }
        Ok(status) => {
            eprintln!("{path} {status} (not ready)");
            std::process::exit(1);
        }
        Err(e) => {
            eprintln!("{path} unreachable at {target}: {e}");
            std::process::exit(1);
        }
    }
}

/// The `MQTTD_HEALTH_BIND` the broker would use, read through the ordinary config path so
/// a probe honours a config file exactly as the running broker does.
///
/// The probe is a **read-only diagnostic against an already-running broker**, so a config
/// that would refuse to BOOT (e.g. the issue #240 ephemeral-durability refusal, when the
/// probe's environment carries less than the broker's did) must not stop it asking the
/// running broker how it feels: on a failed load it falls back to defaults + the env
/// overlay without validation — the probe only needs the health bind.
fn health_bind_from_config() -> Option<String> {
    let path = config_path().ok()?;
    let config = Config::load(path.as_deref()).ok().or_else(|| {
        let mut c = Config::default();
        c.overlay_env().ok()?;
        Some(c)
    })?;
    config.listeners.health_bind
}

/// One HTTP/1.0 `GET`, returning the numeric status. Hand-rolled to match the equally
/// hand-rolled server (`health.rs`) and to add no dependency for a three-line request.
async fn probe_once(target: &str, path: &str) -> std::io::Result<u16> {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let connect = tokio::net::TcpStream::connect(target);
    let mut stream = tokio::time::timeout(std::time::Duration::from_secs(5), connect)
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timed out"))??;
    // HTTP/1.0: the server closes when done, so there is no keep-alive framing to parse.
    let request = format!("GET {path} HTTP/1.0\r\nHost: localhost\r\n\r\n");
    stream.write_all(request.as_bytes()).await?;

    let mut response = Vec::new();
    let read = stream.read_to_end(&mut response);
    tokio::time::timeout(std::time::Duration::from_secs(5), read)
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "read timed out"))??;

    // "HTTP/1.1 200 OK" -> 200
    let head = String::from_utf8_lossy(&response);
    head.split_whitespace()
        .nth(1)
        .and_then(|c| c.parse::<u16>().ok())
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "no HTTP status in the response: {:?}",
                    head.chars().take(60).collect::<String>()
                ),
            )
        })
}

/// `mqttd --hash-password [<username>]`: read a password from **stdin** and print the
/// Argon2id PHC hash the broker verifies against — a whole `username:hash` password-file
/// line when a username is given, the bare hash otherwise.
///
/// This exists because password authentication was documented but unreachable. The broker
/// verifies Argon2id hashes and `MQTTD_PASSWORD_FILE` wants `username:hash` lines, yet
/// nothing shipped could produce one, and `mosquitto_passwd` output is a different format
/// entirely. Setting up the broker's own auth required writing an Argon2id hasher first.
///
/// Reads stdin rather than taking the password as an argument on purpose: an argument
/// lands in the shell history, in `ps` output, and in any process-listing an unprivileged
/// user on the box can read.
fn hash_password_cli() -> ! {
    use std::io::Read as _;

    let mut args = std::env::args()
        .skip(1)
        .skip_while(|a| a != "--hash-password");
    args.next(); // the flag itself
    let username = args.next().filter(|a| !a.starts_with("--"));

    let mut password = String::new();
    if let Err(e) = std::io::stdin().read_to_string(&mut password) {
        eprintln!("error: failed to read the password from stdin: {e}");
        std::process::exit(2);
    }
    // One trailing newline is the shell adding it (`echo`, a heredoc, a pipe), not part of
    // the password. Anything else is left alone — a password may legitimately contain
    // spaces, and silently trimming them would make the hash fail to verify later.
    let password = password.strip_suffix('\n').unwrap_or(&password);
    let password = password.strip_suffix('\r').unwrap_or(password);
    if password.is_empty() {
        eprintln!(
            "error: refusing to hash an empty password. Pipe one in, e.g.:\n  \
             printf %s 'correct horse battery staple' | mqttd --hash-password alice"
        );
        std::process::exit(2);
    }

    match mqtt_auth::password::hash_password(password) {
        Ok(hash) => {
            if let Some(u) = username {
                outln!("{u}:{hash}");
            } else {
                outln!("{hash}");
            }
            std::process::exit(0);
        }
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(1);
        }
    }
}

/// What `--decommission` prints once the drain is complete (ADR 0088 D5). The drain hands
/// the node's data over; it does not end the node's credentials, and nothing else in the
/// procedure does unless the operator is told. Printed on every completed drain, because
/// this command cannot tell a node leaving for good from one being rolled (a Kubernetes
/// `preStop` runs it for both) — so it says which case the step belongs to.
#[cfg(unix)]
const DECOMMISSION_LAST_STEP: [&str; 9] = [
    "decommission: LAST STEP, if this node is leaving the cluster for good — revoke its certificate.",
    "decommission:   The drain moved its data. Its cluster certificate is still valid until it",
    "decommission:   expires, and whoever holds its key can still open a peer link with it.",
    "decommission:   On the machine that holds the cluster CA:",
    "decommission:     deploy/systemd/gen-certs.sh revoke <this node's id>",
    "decommission:   (or your own CA's equivalent), then put the revocation list on every REMAINING",
    "decommission:   node as cluster.peer_tls.crl (MQTTD_PEER_TLS_CRL). They reload it without a",
    "decommission:   restart and refuse the node from then on. See docs/OPERATIONS.md,",
    "decommission:   \"Removing a node for good\". A node that is only restarting needs none of this.",
];

/// `mqttd --decommission [--pid <n>] [--timeout <secs>]` (ADR 0047 T4): send `SIGUSR1` to the
/// running broker to begin the ADR 0043 decommission drain (hand every held key to its
/// post-departure replica set, verify, then leave gracefully), and **block until that process
/// exits** so a Kubernetes `preStop` holds the pod open for the whole drain. The broker image is
/// distroless (no shell, no `kill`), so this is how the `preStop` hook reaches it.
///
/// On a completed drain it ends by printing the step that is the operator's:
/// revoking the departed node's certificate ([`DECOMMISSION_LAST_STEP`]).
///
/// Target defaults to **PID 1** — the broker is the container entrypoint. Exit `0` when the
/// broker exits (drain complete), `1` on timeout (`preStop` then yields to the grace period /
/// `SIGTERM`), `2` on a usage or signal error.
#[cfg(unix)]
fn run_decommission() -> ! {
    use rustix::process::{kill_process, Pid, Signal};

    let (raw_pid, timeout) = match decommission_args() {
        Ok(v) => v,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(2);
        }
    };
    let Some(pid) = Pid::from_raw(raw_pid) else {
        eprintln!("error: --pid must be a positive pid, got {raw_pid}");
        std::process::exit(2);
    };
    if let Err(e) = kill_process(pid, Signal::USR1) {
        eprintln!("decommission: cannot signal pid {raw_pid}: {e}");
        std::process::exit(2);
    }
    outln!("decommission: sent SIGUSR1 to pid {raw_pid}; waiting for drain + graceful shutdown");
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if broker_exited(raw_pid) {
            outln!("decommission: pid {raw_pid} exited — drain complete");
            for line in DECOMMISSION_LAST_STEP {
                outln!("{line}");
            }
            std::process::exit(0);
        }
        if std::time::Instant::now() >= deadline {
            eprintln!(
                "decommission: timed out after {}s waiting for pid {raw_pid} to exit",
                timeout.as_secs()
            );
            std::process::exit(1);
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

/// `mqttd --backup [--pid <n>] [--timeout <secs>]` (ADR 0062): ask the RUNNING broker to
/// take an online backup, and wait for the file.
///
/// Two facts decide this shape. First, an export must be taken by the process that already
/// holds the stores: `redb` takes an exclusive `flock` per database, so a second process
/// (this one) cannot read them — the work has to happen over there, and a signal is how a
/// distroless image is reached. Second, a signal carries no payload, so the destination is
/// broker-side config; this side reads the same config only to know where to WATCH.
///
/// Exit `0` once a new export appears, `1` on timeout (default **300 s**, not
/// `--decommission`'s hour — a failed export writes no `.ndjson`, so the wait would otherwise
/// outlast the failure by 55 minutes), `2` on a usage/config/signal error.
#[cfg(unix)]
fn run_backup() -> ! {
    use rustix::process::{kill_process, Pid, Signal};

    // A DEFAULT SUITED TO THIS COMMAND, not inherited from --decommission. The completion
    // signal is a new `.ndjson` appearing, and a FAILED export produces none — only an
    // invisible `.partial`, or nothing — so with the one-hour drain default this CLI blocked
    // for 3600 s on a failure the broker had already recorded in milliseconds. Five minutes is
    // far longer than any export measured here and short enough that a failure is reported
    // while an operator is still watching; `--timeout` still overrides it.
    let (raw_pid, timeout) = match decommission_args() {
        Ok((pid, t)) => (
            pid,
            if std::env::args().any(|a| a == "--timeout") {
                t
            } else {
                Duration::from_mins(5)
            },
        ),
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(2);
        }
    };
    let config = match config_path().and_then(|p| Ok(Config::load(p.as_deref())?)) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("backup: cannot load the config to find [backup] dir: {e}");
            std::process::exit(2);
        }
    };
    let Some(dir) = config.backup.dir.clone() else {
        eprintln!(
            "backup: no [backup] dir configured (MQTTD_BACKUP_DIR) — the broker has nowhere to \
             write an export, so there is nothing to wait for"
        );
        std::process::exit(2);
    };
    let dir = std::path::PathBuf::from(dir);
    // What is already there, so a pre-existing file is never mistaken for this run's.
    let before = backup_files(&dir);
    let Some(pid) = Pid::from_raw(raw_pid) else {
        eprintln!("error: --pid must be a positive pid, got {raw_pid}");
        std::process::exit(2);
    };
    if let Err(e) = kill_process(pid, Signal::USR2) {
        eprintln!("backup: cannot signal pid {raw_pid}: {e}");
        std::process::exit(2);
    }
    outln!(
        "backup: sent SIGUSR2 to pid {raw_pid}; waiting for a new export under {}",
        dir.display()
    );
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if let Some(new) = backup_files(&dir).into_iter().find(|f| !before.contains(f)) {
            outln!("backup: wrote {}", new.display());
            outln!(
                "backup: this is ONE NODE's readable state, not a cluster snapshot — back up \
                 every node (see docs/OPERATIONS.md)"
            );
            std::process::exit(0);
        }
        if std::time::Instant::now() >= deadline {
            eprintln!(
                "backup: timed out after {}s waiting for an export under {}; check the broker's \
                 log and mqttd_backup_runs_total{{outcome=\"error\"}}",
                timeout.as_secs(),
                dir.display()
            );
            std::process::exit(1);
        }
        std::thread::sleep(Duration::from_millis(300));
    }
}

/// The completed export files in `dir` (`.partial` files are deliberately invisible).
#[cfg(unix)]
fn backup_files(dir: &std::path::Path) -> std::collections::BTreeSet<std::path::PathBuf> {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with(mqttd::backup::FORMAT) && n.ends_with(".ndjson"))
        })
        .collect()
}

#[cfg(not(unix))]
fn run_backup() -> ! {
    eprintln!("error: --backup is only supported on Unix");
    std::process::exit(2);
}

/// Has the broker process exited (drain complete)? On Linux we read `/proc/<pid>/stat` and treat
/// a **zombie** (`Z`) or dead (`X`) state — or a missing entry — as exited; a bare `kill(pid, 0)`
/// would call a not-yet-reaped zombie "alive" and never return. macOS answers the same question
/// through `sysctl(KERN_PROC_PID)` (issue #217); the remaining unixes keep the signal-0 probe.
#[cfg(target_os = "linux")]
fn broker_exited(pid: i32) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Err(_) => true, // no /proc entry — reaped / gone
        // `stat` is `pid (comm) state …`; comm may contain spaces/parens, so the state char is the
        // first non-space after the LAST ')'.
        Ok(s) => s
            .rsplit_once(')')
            .and_then(|(_, rest)| rest.trim_start().chars().next())
            .is_none_or(|st| st == 'Z' || st == 'X' || st == 'x'),
    }
}

/// No `/proc` off Linux. A bare `kill(pid, 0)` calls a not-yet-reaped ZOMBIE
/// "alive", so `--decommission` timed out AFTER the drain had actually completed
/// whenever the supervisor was slow to reap (issue #217; `preStop`-shaped
/// supervisors reap on their own schedule). Ask `ps` for the process state and
/// treat `Z…` (exited, awaiting reap) — or no row at all — as exited. The
/// workspace forbids `unsafe`, which rules the `sysctl(KERN_PROC_PID)` answer
/// out; this path is dev-box only (production containers are Linux and use the
/// `/proc` check above) and polls twice a second from a CLI tool, so a `ps`
/// spawn is proportionate. If `ps` itself cannot run, fall back to the signal-0
/// probe rather than inventing an exit.
#[cfg(all(unix, not(target_os = "linux")))]
fn broker_exited(pid: i32) -> bool {
    use rustix::process::{test_kill_process, Pid};
    match std::process::Command::new("ps")
        .args(["-o", "stat=", "-p", &pid.to_string()])
        .output()
    {
        Ok(out) if out.status.success() => {
            let stat = String::from_utf8_lossy(&out.stdout);
            let stat = stat.trim();
            stat.is_empty() || stat.starts_with('Z')
        }
        // `ps` ran and found no such process: reaped / gone.
        Ok(_) => true,
        Err(_) => Pid::from_raw(pid).is_none_or(|p| test_kill_process(p).is_err()),
    }
}

#[cfg(not(unix))]
fn run_decommission() -> ! {
    eprintln!("error: --decommission is only supported on Unix");
    std::process::exit(2);
}

/// Parse `--pid <n>` (default 1, the container entrypoint) and `--timeout <secs>` (default 3600;
/// the effective bound is the pod's `terminationGracePeriodSeconds`) from `--decommission`.
#[cfg(unix)]
fn decommission_args() -> Result<(i32, Duration), String> {
    let mut pid: i32 = 1;
    let mut timeout = Duration::from_hours(1);
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--pid" => {
                let v = args.next().ok_or("--pid requires a value")?;
                pid = v.parse().map_err(|_| format!("--pid: not a pid: {v:?}"))?;
            }
            "--timeout" => {
                let v = args.next().ok_or("--timeout requires a value")?;
                let secs: u64 = v
                    .parse()
                    .map_err(|_| format!("--timeout: not seconds: {v:?}"))?;
                timeout = Duration::from_secs(secs);
            }
            _ => {}
        }
    }
    Ok((pid, timeout))
}

/// Distinguishes a malformed *invocation* (exit 2) from a well-formed one that produced an
/// *invalid config* (exit 1) — CI can tell "you called me wrong" from "the config is bad".
enum CheckError {
    Usage(Box<dyn std::error::Error>),
    Invalid {
        path: Option<std::path::PathBuf>,
        error: ConfigError,
    },
}

/// The testable core of [`check_config`]: resolve the path and load+validate, returning the
/// resolved path on success (so the caller can report it) or a classified error.
/// What `--check-config` says about `rules.jq = true` on the host it runs on (ADR 0086
/// D13): whether compiled code may run here. A report, not a verdict — the config is
/// valid either way, and the check may be running where the broker will not; a rules
/// file that calls `jq` on a host that refuses is what fails, at `--preflight`,
/// `--check-rules` and startup.
///
/// After it, the ceiling every call of a sandboxed function runs under
/// (`rules.function_max_ms`), where the configuration can have such calls.
fn report_jq(report: Option<Result<String, String>>, ceiling: Option<String>) {
    match report {
        Some(Ok(line)) => outln!("{line}"),
        Some(Err(line)) => outln!("warning: {line}"),
        None => {}
    }
    if let Some(line) = ceiling {
        outln!("{line}");
    }
}

/// What `--check-config` says about the TLS material the config would load (ADR 0088 D2):
/// the fraction of a lifetime past which the broker warns, then a `warning:` line for each
/// certificate, CA or revocation list this host holds that is past it or expired. A
/// report, not a verdict: the config is valid either way, and the exit status is unchanged.
fn report_tls_expiry(lines: &[String]) {
    for line in lines {
        outln!("{line}");
    }
}

/// The config file checked, what `rules.jq` means on this host, the ceiling on a
/// sandboxed call ([`report_jq`]), and the TLS expiry lines ([`report_tls_expiry`]).
type Checked = (
    Option<std::path::PathBuf>,
    Option<Result<String, String>>,
    Option<String>,
    Vec<String>,
);

fn check_config_inner() -> Result<Checked, CheckError> {
    let path = config_path().map_err(CheckError::Usage)?;
    let config = match Config::load(path.as_deref()) {
        Ok(c) => c,
        Err(error) => return Err(CheckError::Invalid { path, error }),
    };
    // Startup's own checks past `Config::load` (issue #671). The builders log as they go
    // (INSECURE warnings, "loaded" lines); the gate's output is its one verdict line, so
    // they run with logging silenced.
    let preflight = std::env::args().any(|a| a == "--preflight");
    let checked =
        tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
            static_checks(&config)?;
            if preflight {
                host_checks(&config)?;
            }
            Ok::<(), String>(())
        });
    if let Err(message) = checked {
        return Err(CheckError::Invalid {
            path,
            error: ConfigError::Invalid(message),
        });
    }
    let jq = mqttd::rules::jq_host_report(&mqttd::rules::functions_from_config(&config.rules));
    Ok((
        path,
        jq,
        mqttd::rules::function_ceiling_report(&config.rules),
        mqttd::tls_expiry::check_config_lines(&config, std::time::SystemTime::now()),
    ))
}

/// What `--check-config` runs beyond `Config::load` (issue #671): the checks startup makes
/// before binding that need nothing from the host — through the SAME functions startup and
/// the reload use, so the two cannot drift. Deliberately host-independent: the gate runs
/// where configs are written (a deploy pipeline, the chart's CI) with none of the secrets or
/// the network the broker will have, and must not refuse a config for their absence.
fn static_checks(config: &Config) -> Result<(), String> {
    let text = |e: Box<dyn std::error::Error>| e.to_string();
    // Assembly-time checks that need constants the config layer does not know — the
    // min-replicas floor (issue #239) among them. The same gate a reload applies.
    runtime_precheck(config)?;
    check_bind_syntax(config)?;
    ClientTls::from_config(config).map_err(text)?;
    QuicTls::from_config(config)?;
    OidcSettings::from_config(config).map_err(text)?;
    Ok(())
}

/// `--check-config --preflight` (issue #671): additionally, everything startup reads from
/// THIS host before it binds — every bind resolved, every referenced file opened and parsed
/// — as the user running the check. Run it as the broker's service account on the target
/// host (an installer, an init container with the broker's mounts): a `0600 root:root`
/// password file passes a check run as root and fails the broker's own start.
///
/// Nothing is bound, spawned or fetched. Not covered, because only the running broker can
/// answer them: whether a port is free, and the OIDC issuer's reachability (its settings
/// are checked; the first JWKS fetch is not attempted).
fn host_checks(config: &Config) -> Result<(), String> {
    let text = |e: Box<dyn std::error::Error>| e.to_string();
    resolve_binds(config)?;
    if let Some(client_tls) = ClientTls::from_config(config).map_err(text)? {
        client_tls.check_readable()?;
        client_tls.acceptor().map_err(|e| e.to_string())?;
    }
    if let Some(crl) = &config.tls.crl {
        load_client_crl(crl)?;
    }
    if let Some(quic) = QuicTls::from_config(config)? {
        tls::server_acceptor(
            Path::new(&quic.cert),
            Path::new(&quic.key),
            quic.client_ca.as_deref().map(Path::new),
        )
        .map_err(|e| e.to_string())?;
    }
    authorizer_from_config(config).map_err(text)?;
    authenticator_from_config(config, None, None).map_err(text)?;
    // The rules file (ADR 0083), loaded exactly as startup and a reload load it: with
    // `jq` as `[rules]` switches it, on this host (ADR 0086).
    mqttd::rules::load_with(
        config.rules.file.as_deref(),
        &mqttd::rules::functions_from_config(&config.rules),
    )
    .map_err(|e| format!("rules: {e}"))?;
    let peer_tls = peer_tls_from_config(config).map_err(text)?;
    if config.cluster.swim.bind.is_some() {
        let (auth, signed) =
            swim_auth_from_config(config, peer_tls.as_ref().map(|(tls, _)| tls)).map_err(text)?;
        replay_data_dir(config, auth.is_some(), signed).map_err(text)?;
    }
    Ok(())
}

/// Every configured bind, with its config key and env var for the refusal.
fn configured_binds(config: &Config) -> [(&'static str, Option<&String>); 8] {
    let l = &config.listeners;
    [
        ("listeners.tls_bind (MQTTD_TLS_BIND)", l.tls_bind.as_ref()),
        (
            "listeners.plaintext_bind (MQTTD_PLAINTEXT_BIND)",
            l.plaintext_bind.as_ref(),
        ),
        ("listeners.ws_bind (MQTTD_WS_BIND)", l.ws_bind.as_ref()),
        ("listeners.wss_bind (MQTTD_WSS_BIND)", l.wss_bind.as_ref()),
        (
            "listeners.health_bind (MQTTD_HEALTH_BIND)",
            l.health_bind.as_ref(),
        ),
        (
            "listeners.metrics_bind (MQTTD_METRICS_BIND)",
            l.metrics_bind.as_ref(),
        ),
        (
            "cluster.peer_bind (MQTTD_PEER_BIND)",
            config.cluster.peer_bind.as_ref(),
        ),
        (
            "cluster.swim.bind (MQTTD_SWIM_BIND)",
            config.cluster.swim.bind.as_ref(),
        ),
    ]
}

/// Every bind must have the shape `bind` accepts — a socket address, or `host:port` with a
/// DNS-shaped host and a numeric port — checked WITHOUT resolving, so a host name that only
/// resolves inside the target cluster still passes in CI (issue #671). QUIC's stricter
/// literal-address parse is part of `QuicTls::from_config`.
fn check_bind_syntax(config: &Config) -> Result<(), String> {
    for (name, bind) in configured_binds(config) {
        let Some(bind) = bind else { continue };
        if bind.parse::<std::net::SocketAddr>().is_ok() {
            continue;
        }
        let well_formed = bind.rsplit_once(':').is_some_and(|(host, port)| {
            !host.is_empty()
                && host
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '.' | '_'))
                && port.parse::<u16>().is_ok()
        });
        if !well_formed {
            return Err(format!(
                "{name} = {bind:?} is not a bindable address (expected host:port or ip:port)"
            ));
        }
    }
    Ok(())
}

/// `--preflight`: every bind resolves on this host through `ToSocketAddrs`, as tokio's
/// `bind` does. Resolution only — nothing is bound.
fn resolve_binds(config: &Config) -> Result<(), String> {
    use std::net::ToSocketAddrs as _;
    for (name, bind) in configured_binds(config) {
        let Some(bind) = bind else { continue };
        match bind.to_socket_addrs().map(|mut addrs| addrs.next()) {
            Ok(Some(_)) => {}
            Ok(None) => return Err(format!("{name} = {bind:?} resolves to no address")),
            Err(e) => return Err(format!("{name} = {bind:?} does not resolve here: {e}")),
        }
    }
    Ok(())
}

/// The config-file path from `--config <path>` / `--config=<path>` (highest precedence) or the
/// `MQTTD_CONFIG` env var, or `None`. A `--config` without a value is a startup error.
fn config_path() -> Result<Option<std::path::PathBuf>, Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if let Some(inline) = arg.strip_prefix("--config=") {
            return Ok(Some(std::path::PathBuf::from(inline)));
        }
        if arg == "--config" {
            let value = args
                .next()
                .ok_or("--config requires a file path argument")?;
            return Ok(Some(std::path::PathBuf::from(value)));
        }
    }
    Ok(std::env::var("MQTTD_CONFIG")
        .ok()
        .filter(|v| !v.is_empty())
        .map(std::path::PathBuf::from))
}

/// Log the effective configuration at startup (ADR 0046 T2) with secret material replaced by
/// fingerprints: the inline gossip keys (`swim.key`, `swim.key_accept`) and URL credentials
/// never reach the logs. File *paths* are safe to log and are retained for operability.
fn log_effective_config(config: &Config) {
    // The same redaction `--print-config` and the admin API use (ADR 0081), so the log
    // cannot show a secret they hide — URL credentials included.
    let redacted = mqttd::config_view::redacted(config);
    info!(config = ?redacted, "effective configuration (ADR 0046; secrets redacted)");
}

/// Resolve `durable.min_replicas` into the placement write-floor policy (issues #167,
/// #239), rejecting an unsatisfiable configuration.
///
/// An explicit integer above the replication factor can never be met and would refuse
/// every durable write forever, so it fails fast like any other invalid configuration —
/// and, since this runs from `--check-config` too, it fails *before* a rollout rather
/// than on the first write of a booted broker. The derived `majority` posture caps its
/// witness at R, so it is satisfiable by construction: `declared` is carried through as
/// the operator's floor on the witness (`runtime.ready_min_members`), which is the one
/// restart-surviving, operator-declared cluster-size number every deploy path renders.
///
/// With durable sessions OFF there is no durable plane to gate, and yet the placement ring
/// is still built and still reported (`HealthState` and both non-durable hub branches carry
/// it): resolving to `Fixed(1)` there keeps `/statusz`'s `write_floor` and the
/// `replication_write_floor` gauge honest, so the documented page rule
/// (`min_actual < write_floor`) cannot fire on a node that refuses nothing. The bound check
/// still runs first, so `--check-config` rejects an unsatisfiable floor whichever mode the
/// config names — a config that is invalid the moment durable sessions come back on is
/// invalid now.
fn resolve_write_floor(config: &Config) -> Result<WriteFloor, String> {
    let floor = match config.durable.min_replicas {
        MinReplicas::Count(n) => {
            let n = n as usize;
            // ADR 0080: bounded by the configured factor (what a cluster this node
            // founds runs at). A joined cluster's committed factor can differ; the
            // durable driver warns when one it adopts sits below this floor.
            let replicas = usize::from(config.durable.replicas);
            if n > replicas {
                return Err(format!(
                    "durable.min_replicas ({n}) exceeds the replication factor \
                     (durable.replicas = {replicas}) — no group can ever satisfy that floor"
                ));
            }
            WriteFloor::Fixed(n.max(1))
        }
        MinReplicas::Majority => WriteFloor::Majority {
            declared: config.runtime.ready_min_members,
        },
    };
    Ok(if config.durable.enabled {
        floor
    } else {
        // No durable plane: the gate can never fire, and /statusz must not report this
        // as an operator-chosen floor of 1 (issue #239 round 2).
        WriteFloor::DurableOff
    })
}

/// Build the server-wide MQTT 5 wire limits from env (ADR 0011/0012/0013), each with a
/// spec-sensible default. `MQTTD_TOPIC_ALIAS_MAX` (default 16; `0` disables inbound
/// aliases), `MQTTD_RECEIVE_MAXIMUM` (default 256; floored at 1 — a Receive Maximum of 0
/// is a Protocol Error), `MQTTD_AUTH_TIMEOUT` seconds (default 10; floored at 1).
fn wire_limits_from_config(
    config: &Config,
) -> Result<conn::WireLimits, Box<dyn std::error::Error>> {
    let d = conn::WireLimits::default();
    let l = &config.limits;
    // The config carries these as serialization-friendly widths; convert to the transport's
    // internal widths, preserving the historical floors (a Receive Maximum of 0 is a Protocol
    // Error; a sub-1 KiB packet ceiling would refuse CONNECT itself).
    let max_packet_size = match l.max_packet_size {
        None => d.max_packet_size,
        Some(v) => u32::try_from(v)
            .map_err(|_| format!("limits.max_packet_size is too large for u32: {v}"))?,
    }
    .max(1024);
    let publish_rate = match l.max_publish_rate {
        None => None,
        Some(0) => return Err("limits.max_publish_rate must be a positive integer".into()),
        Some(v) => Some(
            u32::try_from(v)
                .map_err(|_| format!("limits.max_publish_rate is too large for u32: {v}"))?,
        ),
    };
    Ok(conn::WireLimits {
        topic_alias_max: l.topic_alias_max.unwrap_or(d.topic_alias_max),
        receive_maximum: l.receive_maximum.unwrap_or(d.receive_maximum).max(1),
        auth_round_timeout: Duration::from_secs(
            config
                .security
                .auth_timeout_secs
                .unwrap_or(d.auth_round_timeout.as_secs())
                .max(1),
        ),
        // The inbound packet ceiling (ADR 0041 T4), advertised as the MQTT 5 Maximum Packet
        // Size; installed into the transport below. Floor 1 KiB.
        max_packet_size,
        // Per-connection publish-rate throttle (ADR 0041 T3); unset = unlimited.
        publish_rate,
        // The hub's outbound in-flight cap, for the `receive_maximum` rules see.
        max_inflight_messages: l.max_inflight_messages,
        // The write-stall bound (issue #1117); `validate` refuses 0 for both.
        write_stall_keepalives: l.write_stall_keepalives.unwrap_or(d.write_stall_keepalives),
        write_stall_timeout: l
            .write_stall_timeout_secs
            .map_or(d.write_stall_timeout, Duration::from_secs),
    })
}

/// Run until a shutdown signal, then drain gracefully (ADR 0019): fail readiness, stop
/// accepting and drain live connections, all bounded by the grace deadline (or a second
/// signal), then stop the lease consensus core cleanly.
///
/// `SIGUSR1` instead begins a **decommission** (ADR 0043 P3): readiness fails
/// immediately, the drain hands every held key to its group's post-departure
/// replica set and verifies it landed, and only then does the ordinary graceful
/// shutdown (whose SWIM leave moves ownership and triggers voter demotion) run.
/// A `SIGTERM`/`SIGINT` during the drain escalates to a plain shutdown — a
/// crash mid-decommission is just a crash, handled by the survivors.
#[allow(clippy::too_many_arguments)]
async fn graceful_shutdown(
    stop: &mut StopSignals,
    decommission: &mut DecommissionSignal,
    grace: Duration,
    shutdown: &tokio_util::sync::CancellationToken,
    connections: &tokio_util::task::TaskTracker,
    hub: &hub::HubTx,
    draining: &std::sync::atomic::AtomicBool,
    plane: Option<mqtt_cluster::durable_plane::DurablePlane>,
    lease_driver: Option<tokio::task::JoinHandle<()>>,
    node_id: NodeId,
    decommission_slot: Arc<std::sync::OnceLock<Arc<mqtt_cluster::decommission::DrainStatus>>>,
    metrics: Option<Arc<mqtt_observability::metrics::Metrics>>,
    audit: Arc<dyn mqtt_observability::AuditSink>,
) {
    connections.close(); // no more spawns once the accept loops stop
    tokio::select! {
        () = stop.recv() => {}
        () = decommission.recv() => {
            // Fail readiness for the whole drain: orchestrators steer new
            // traffic elsewhere while this node hands its data off.
            draining.store(true, std::sync::atomic::Ordering::Release);
            if let Some(plane) = &plane {
                warn!("SIGUSR1: decommission requested; draining data to the post-departure replica sets (ADR 0043 P3)");
                let drain = plane.decommission_drain(node_id);
                let _ = decommission_slot.set(drain.status());
                // ADR 0054: mirror the drain into the decommission gauges so a
                // scrape-only observer (operator, alert rule) sees it too — the
                // /readyz|/statusz bodies alone require a direct probe.
                if let (Some(m), Some(status)) = (&metrics, decommission_slot.get()) {
                    let (m, status) = (m.clone(), status.clone());
                    tokio::spawn(async move {
                        use std::sync::atomic::Ordering::Acquire;
                        loop {
                            let complete = status.complete.load(Acquire);
                            let state = if complete { 2 } else { 1 };
                            m.set_decommission(state, status.pending.load(Acquire));
                            if complete {
                                return;
                            }
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                    });
                }
                tokio::select! {
                    () = drain.run() => {
                        warn!("decommission drain complete; proceeding with the graceful leave");
                    }
                    () = stop.recv() => {
                        warn!("shutdown signal during decommission drain; leaving with crash semantics (survivors recover)");
                    }
                }
            } else {
                warn!("SIGUSR1: decommission requested without a durable plane; proceeding as a plain graceful shutdown");
            }
        }
    }
    warn!(
        grace_secs = grace.as_secs(),
        "shutdown signal received; draining"
    );

    // 1. Fail readiness so orchestrators stop routing new traffic (liveness stays up).
    draining.store(true, std::sync::atomic::Ordering::Release);
    // 2. Stop accepting and tell live connections to finish their current packet and
    //    close (without firing wills — the client is not gone, its session is retained).
    //    The hub hears first, so what rules derive from those closes is forwarded to
    //    peers acked, and the barrier in 3b waits for the peers' answers (ADR 0083).
    let _ = hub.send(hub::HubCommand::Draining);
    shutdown.cancel();
    // 3. Wait for connections to drain, bounded by the grace deadline; a second signal
    //    escalates to immediate exit.
    let drain_started = tokio::time::Instant::now();
    let drain_outcome = tokio::select! {
        () = connections.wait() => {
            info!("all client connections drained");
            "drained"
        }
        () = tokio::time::sleep(grace) => {
            warn!("drain grace elapsed; forcing shutdown with connections still open");
            "grace-elapsed"
        }
        () = stop.recv() => {
            warn!("second signal; forcing immediate shutdown");
            "second-signal"
        }
    };
    // 3b. What the connections sent last — the messages rules derived from their
    //     disconnects among it (ADR 0083) — is routed, stored, and answered by the peers
    //     it was forwarded to before the process exits; within what is left of the grace.
    if drain_outcome == "drained" {
        let (reply, drained) = tokio::sync::oneshot::channel();
        if hub.send(hub::HubCommand::Drained { reply }).is_ok() {
            let left = grace.saturating_sub(drain_started.elapsed());
            tokio::select! {
                answered = tokio::time::timeout(left, drained) => match answered {
                    Err(_) => warn!("drain grace elapsed with durable appends or peer answers still outstanding; what they owed is lost"),
                    Ok(Ok(evicted)) if evicted > 0 => warn!(
                        evicted,
                        "the pending-publish bound evicted messages derived during the drain before their peers answered; the drain did not wait for them"
                    ),
                    Ok(_) => {}
                },
                () = stop.recv() => warn!("second signal; forcing immediate shutdown"),
            }
        }
    }
    // 4. Stop the lease-group driver loop, then the consensus core, cleanly (in-flight
    //    durable writes are already fsync'd). Stopping the driver first avoids it issuing
    //    lease RPCs against a raft that is shutting down.
    if let Some(driver) = lease_driver {
        driver.abort();
        let _ = driver.await;
    }
    if let Some(plane) = plane {
        let _ = plane.raft().shutdown().await;
    }
    // 5. Close the audit chain (ADR 0066 T3): the LAST record of a graceful stop,
    //    carrying the closing head. The SIEM-side invariant this enables: every
    //    chain ends with `audit.shutdown`, and every genesis follows one — a chain
    //    that just stops is a crash or a suppression, and either is worth an alert.
    //    Nothing records after this: connections are drained (or abandoned to the
    //    process exit) and the plane is stopped.
    audit.record(
        "audit.shutdown",
        None,
        &format!("graceful shutdown ({drain_outcome}); this record closes the chain"),
    );
    // Give a configured export the chance to deliver the closing record before
    // the process exits (no-op without an exporter).
    audit.flush(Duration::from_secs(3));
    info!("shutdown complete");
}

/// `SIGHUP`, the reload request (ADR 0032), registered once at startup with the stop signals
/// (see [`StopSignals`]): its default action ends the process, and a signal that arrives
/// before the reloader is built is kept for it.
struct ReloadSignal {
    #[cfg(unix)]
    hup: Option<tokio::signal::unix::Signal>,
}

impl ReloadSignal {
    fn install() -> Self {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let hup = signal(SignalKind::hangup())
                .inspect_err(|e| {
                    warn!(error = %e, "cannot install SIGHUP handler; security reload disabled");
                })
                .ok();
            Self { hup }
        }
        #[cfg(not(unix))]
        Self {}
    }
}

/// `SIGUSR1`, the decommission request (ADR 0043 P3), registered once at startup (see
/// [`StopSignals`]). Its default action ends the process, so it is registered with the
/// stop signals.
struct DecommissionSignal {
    #[cfg(unix)]
    usr1: Option<tokio::signal::unix::Signal>,
}

impl DecommissionSignal {
    fn install() -> Self {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let usr1 = signal(SignalKind::user_defined1())
                .inspect_err(|e| {
                    warn!(error = %e, "cannot install SIGUSR1 handler; decommission unavailable");
                })
                .ok();
            Self { usr1 }
        }
        #[cfg(not(unix))]
        Self {}
    }

    /// Resolve once a decommission is requested. Pends forever on platforms without
    /// `SIGUSR1` (or if the handler could not install): plain shutdown signals still work.
    async fn recv(&mut self) {
        #[cfg(unix)]
        if let Some(usr1) = &mut self.usr1 {
            let _ = usr1.recv().await;
            return;
        }
        std::future::pending::<()>().await;
    }
}

/// The shutdown signals, `SIGTERM` (the orchestrator stop) and `SIGINT` (Ctrl-C),
/// registered once, before the client listeners bind. A signal that arrives before
/// [`recv`](Self::recv) is first awaited is kept, not lost and not left to the default
/// action that ends the process. Received again during the drain, a second signal
/// escalates to an immediate exit.
struct StopSignals {
    #[cfg(unix)]
    term: Option<tokio::signal::unix::Signal>,
    #[cfg(unix)]
    int: Option<tokio::signal::unix::Signal>,
}

impl StopSignals {
    fn install() -> Self {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let term = signal(SignalKind::terminate())
                .inspect_err(|e| {
                    warn!(error = %e, "cannot install SIGTERM handler; only Ctrl-C stops the broker");
                })
                .ok();
            let int = signal(SignalKind::interrupt())
                .inspect_err(|e| warn!(error = %e, "cannot install SIGINT handler"))
                .ok();
            Self { term, int }
        }
        #[cfg(not(unix))]
        Self {}
    }

    /// Resolve once a shutdown signal has arrived (since registration, or since the last
    /// call).
    async fn recv(&mut self) {
        #[cfg(unix)]
        {
            async fn next(s: &mut Option<tokio::signal::unix::Signal>) {
                match s {
                    Some(s) => {
                        let _ = s.recv().await;
                    }
                    None => std::future::pending::<()>().await,
                }
            }
            tokio::select! {
                () = next(&mut self.term) => {}
                () = next(&mut self.int) => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        accept_backoff, backlog_read_back, hub, identity_source_from_config, positive_cap,
        queue_limits_from_config, requires_restart, resolve_write_floor, runtime_precheck,
        subscriber_limits_from_config, unknown_flags, watched_policy_paths,
        wire_limits_from_config, WriteFloor,
    };
    use mqtt_config::{Config, MinReplicas};
    use mqtt_storage::OverflowPolicy;
    use std::time::Duration;

    /// Issue #799: a retained write in a restore waits for the hub's answer for at most
    /// `backup.restore_timeout_secs`, then fails the restore naming the topic, instead of
    /// hanging silently as the #739 deadlock did. An answered write still succeeds. Paused
    /// time: the 300 s deadline costs nothing.
    #[tokio::test(start_paused = true)]
    async fn a_restore_retained_write_fails_at_its_deadline_instead_of_hanging() {
        use mqttd::backup::RetainedSink;
        let record = mqttd::backup::RetainedRecord {
            kind: "retained".into(),
            topic: "cfg/1/desired".into(),
            payload_b64: "b24=".into(),
            qos: 1,
            expires_at: None,
            props: mqttd::backup::PropsRecord::default(),
            token: None,
            tombstone: false,
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sink = super::HubRetainedSink {
            hub: tx.into(),
            timeout: Duration::from_mins(5),
            warn_every: Duration::from_secs(15),
        };

        // The hub takes the command and never answers (the shape of the #739 stall).
        let held = tokio::spawn(async move {
            let mut kept = Vec::new();
            while let Some(cmd) = rx.recv().await {
                match cmd {
                    hub::HubCommand::RestoreRetained { done, .. } => kept.push(done),
                    _ => unreachable!("only restore commands are sent"),
                }
            }
            kept
        });
        let started = tokio::time::Instant::now();
        let err = sink.publish(&record, None).await.unwrap_err();
        assert!(
            err.contains("\"cfg/1/desired\"") && err.contains("within 300s"),
            "{err}"
        );
        assert_eq!(
            started.elapsed(),
            Duration::from_mins(5),
            "fails AT the deadline"
        );
        drop(sink);
        assert_eq!(held.await.unwrap().len(), 1);

        // An answered write succeeds, well inside the deadline.
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(hub::HubCommand::RestoreRetained { done, .. }) = rx.recv().await {
                let _ = done.send(mqttd::hub::PublishOutcome::Accepted);
            }
        });
        let sink = super::HubRetainedSink {
            hub: tx.into(),
            timeout: Duration::from_mins(5),
            warn_every: Duration::from_secs(15),
        };
        sink.publish(&record, None)
            .await
            .expect("an answered write is accepted");
    }

    /// Issue #269: the peer-bus CA/cert/key are IN the file-watch scope. Before this,
    /// only the peer CRL was watched — with a full bus configured, a rotated leaf sat
    /// inert on disk (and with nothing else configured the watcher logged itself idle)
    /// until an operator manufactured a SIGHUP.
    #[test]
    fn the_peer_bus_tls_material_is_file_watched() {
        let mut config = Config::default();
        config.cluster.peer_tls.ca = Some("/pki/ca.crt".into());
        config.cluster.peer_tls.cert = Some("/pki/node.crt".into());
        config.cluster.peer_tls.key = Some("/pki/node.key".into());
        config.cluster.peer_tls.crl = Some("/pki/bus.crl".into());
        let paths = watched_policy_paths(&config);
        for p in [
            "/pki/ca.crt",
            "/pki/node.crt",
            "/pki/node.key",
            "/pki/bus.crl",
        ] {
            assert!(
                paths.contains(&std::path::PathBuf::from(p)),
                "{p} must be in the watch scope (got {paths:?})"
            );
        }
    }

    /// ADR 0083: a reload rebuilds the rules, so the watcher must stat the rules file or an
    /// edit to it waits for a SIGHUP while an ACL edit beside it lands on its own.
    #[test]
    fn the_rules_file_is_file_watched() {
        let mut config = Config::default();
        config.rules.file = Some("/etc/mqttd/rules.toml".into());
        let paths = watched_policy_paths(&config);
        assert!(
            paths.contains(&std::path::PathBuf::from("/etc/mqttd/rules.toml")),
            "the rules file must be in the watch scope (got {paths:?})"
        );
    }

    /// #169 self-guard: every double-dash flag this source compares against must be in
    /// `KNOWN_FLAGS`, or the strict-rejection check would refuse a flag the code accepts.
    /// A new subcommand flag added without listing it here fails this test — which is
    /// exactly how a missing `--pid`/`--timeout` was caught in CI the first time.
    #[test]
    fn every_flag_the_code_compares_is_in_the_known_set() {
        let src = include_str!("main.rs");
        let mut missing = Vec::new();
        // Each occurrence of `== "` opens a compared string literal; keep the ones that
        // start with `--` (the double-dash flags) and check membership.
        for (i, _) in src.match_indices("== \"") {
            let rest = &src[i + 4..];
            let Some(end) = rest.find('"') else { continue };
            let tok = &rest[..end];
            if tok.starts_with("--")
                && !super::KNOWN_FLAGS.contains(&tok)
                && !missing.contains(&tok.to_string())
            {
                missing.push(tok.to_string());
            }
        }
        assert!(
            missing.is_empty(),
            "these flags are compared in main.rs but absent from KNOWN_FLAGS, so the strict \
             check would reject them: {missing:?}"
        );
    }

    /// #544: every documented command shape retains its positive control.
    #[test]
    fn cli_shape_accepts_documented_invocations() {
        for args in [
            vec![],
            vec!["--version"],
            vec!["-V"],
            vec!["--help"],
            vec!["-h"],
            vec!["--config", "broker.toml"],
            vec!["--check-config", "--config", "broker.toml"],
            vec!["--config", "broker.toml", "--check-config"],
            vec!["--check-config", "--preflight"],
            vec!["--preflight", "--config", "broker.toml", "--check-config"],
            vec!["--hash-password"],
            vec!["--hash-password", "alice"],
            vec!["--probe"],
            vec!["--probe", "/livez", "--url", "127.0.0.1:8080"],
            vec!["--url", "127.0.0.1:8080", "--probe", "/readyz"],
            vec!["--probe", "--config", "broker.toml"],
            vec!["--print-config"],
            vec!["--print-config", "--config", "broker.toml"],
            vec!["--config", "broker.toml", "--check-tls"],
            vec!["--decommission", "--pid", "123", "--timeout", "10"],
            vec![
                "--backup",
                "--config",
                "broker.toml",
                "--pid",
                "123",
                "--timeout",
                "10",
            ],
            vec!["--admin", "node"],
            vec![
                "--admin",
                "whoami",
                "--json",
                "--url",
                "https://127.0.0.1:9443",
            ],
            vec!["--admin", "help"],
            vec!["--rule-test", "--sql", "SELECT 1 FROM \"t\""],
            vec![
                "--rule-test",
                "--sql",
                "SELECT 1 FROM \"t\"",
                "--config",
                "broker.toml",
            ],
            vec![
                "--rule-test",
                "--sql",
                "SELECT 1 FROM \"t\"",
                "--sequence",
                "steps.jsonl",
            ],
            // Without --sql: the configured rules file; `-` is standard input.
            vec!["--rule-test", "--sequence", "-", "--show-state"],
        ] {
            let values: Vec<_> = args.iter().map(ToString::to_string).collect();
            assert!(
                super::validate_cli(&values).is_ok(),
                "valid invocation: {args:?}"
            );
        }
    }

    #[test]
    fn cli_shape_rejects_ignored_arguments_and_conflicting_commands() {
        for args in [
            vec!["start"],
            vec!["--check-confg"],
            vec!["--check-config", "stray"],
            vec!["--config"],
            vec!["--config", "--help"],
            vec!["--config", ""],
            vec!["--config", "one", "--config", "two"],
            vec!["--config=broker.toml"],
            vec!["--pid", "123"],
            vec!["--timeout", "10"],
            vec!["--url", "localhost:8080"],
            vec!["--hash-password", "alice", "stray"],
            vec!["--hash-password", ""],
            vec!["--hash-password", "--config", "broker.toml"],
            vec!["--probe", "readyz"],
            vec!["--probe", "/readyz", "stray"],
            vec!["--probe", "--url"],
            vec!["--probe", "--pid", "123"],
            vec!["--check-config", "--decommission"],
            vec!["--backup", "--decommission"],
            vec!["--check-config", "--check-config"],
            vec!["--print-config", "--check-tls"],
            vec!["--print-config", "stray"],
            vec!["--check-tls", "--pid", "123"],
            vec!["--check-tls", "--preflight"],
            vec!["--preflight"],
            vec!["--preflight", "--config", "broker.toml"],
            vec!["--check-config", "--preflight", "--preflight"],
            vec!["--probe", "--preflight"],
            vec!["--version", "--unknown"],
            vec!["--help", "--unknown"],
            vec!["--version", "--backup"],
            vec!["--help", "--version"],
            vec!["--help", "stray"],
            vec!["--admin"],
            vec!["--admin", "nope"],
            vec!["--admin", "node", "stray"],
            vec!["--admin", "node", "--pid", "1"],
            // `--admin` is the command word: it must come first.
            vec!["node", "--admin"],
            vec!["--probe", "--admin", "node"],
            vec!["--rule-test"],
            vec!["--rule-test", "--sequence"],
            vec!["--rule-test", "--sequence", "--show-state"],
            vec![
                "--rule-test",
                "--sql",
                "SELECT 1 FROM \"t\"",
                "--show-state",
            ],
            vec!["--rule-test", "--sql", "SELECT 1 FROM \"t\"", "-"],
            vec!["--rule-test", "--topic", "-"],
            vec!["--check-rules", "--sequence", "steps.jsonl"],
            vec!["--check-rules", "--show-state"],
            vec![
                "--rule-test",
                "--sequence",
                "steps.jsonl",
                "--show-state",
                "--show-state",
            ],
        ] {
            let values: Vec<_> = args.iter().map(ToString::to_string).collect();
            assert!(
                super::validate_cli(&values).is_err(),
                "must reject: {args:?}"
            );
        }
    }

    #[test]
    fn unknown_flags_are_caught_and_known_ones_pass() {
        let v = |a: &[&str]| unknown_flags(a.iter().map(|s| (*s).to_string()));

        assert_eq!(v(&["--verison"]), vec!["--verison"], "a typo is caught");
        assert_eq!(v(&["--nope", "-x"]), vec!["--nope", "-x"], "both reported");
        // Known flags and their values are clean — no false positives.
        assert!(v(&["--config", "/etc/mqttd.toml"]).is_empty());
        assert!(v(&["--check-config"]).is_empty());
        assert!(v(&["--probe", "/readyz", "--url", "http://x:8080"]).is_empty());
        assert!(v(&["--version"]).is_empty() && v(&["-V"]).is_empty());
        assert!(v(&["--hash-password", "alice"]).is_empty());
        // No flags at all (normal boot): nothing rejected.
        assert!(v(&[]).is_empty());
    }

    #[test]
    fn positive_cap_rejects_zero_and_converts() {
        assert_eq!(positive_cap("x", None).unwrap(), None);
        assert_eq!(positive_cap("x", Some(7)).unwrap(), Some(7));
        assert!(positive_cap("x", Some(0)).is_err());
    }

    #[test]
    fn wire_limits_default_config_matches_the_spec_floors() {
        // Durable is on by default, so validate() is satisfied by the default config.
        let cfg = Config::default();
        let d = super::conn::WireLimits::default();
        let w = wire_limits_from_config(&cfg).unwrap();
        // Unset limits fall back to the transport defaults (no drift from the env path).
        assert_eq!(w.topic_alias_max, d.topic_alias_max);
        assert_eq!(w.receive_maximum, d.receive_maximum);
        assert_eq!(w.max_packet_size, d.max_packet_size.max(1024));
        assert_eq!(w.publish_rate, None);
    }

    #[test]
    fn wire_limits_apply_config_and_preserve_floors() {
        let mut cfg = Config::default();
        cfg.limits.receive_maximum = Some(0); // floored to 1 (0 is a Protocol Error)
        cfg.limits.max_packet_size = Some(10); // floored to 1024
        cfg.security.auth_timeout_secs = Some(0); // floored to 1
        let w = wire_limits_from_config(&cfg).unwrap();
        assert_eq!(w.receive_maximum, 1);
        assert_eq!(w.max_packet_size, 1024);
        assert_eq!(w.auth_round_timeout.as_secs(), 1);
        // A zero publish rate is a hard error, not a silent unlimited.
        cfg.limits.max_publish_rate = Some(0);
        assert!(wire_limits_from_config(&cfg).is_err());
    }

    /// The maintainer's 2026-12-14 decision: read-back or drop-oldest is a choice, and
    /// each store arm has its own default (read-back where the log is on disk or
    /// replicated, drop-oldest where it is RAM).
    #[test]
    fn backlog_overflow_defaults_per_store_arm_and_an_explicit_value_wins() {
        let mut cfg = Config::default();
        assert!(
            backlog_read_back(&cfg, true),
            "durable and data-directory default"
        );
        assert!(!backlog_read_back(&cfg, false), "in-memory default");
        cfg.limits.backlog_overflow = Some("read-back".to_string());
        assert!(backlog_read_back(&cfg, false));
        cfg.limits.backlog_overflow = Some("drop-oldest".to_string());
        assert!(!backlog_read_back(&cfg, true));
    }

    #[test]
    fn queue_limits_read_overflow_policy_from_config() {
        let mut cfg = Config::default();
        cfg.limits.max_queued_messages = Some(42);
        cfg.limits.queue_overflow = Some("reject-newest".to_string());
        let q = queue_limits_from_config(&cfg).unwrap();
        assert_eq!(q.max_messages, 42);
        assert_eq!(q.overflow, OverflowPolicy::RejectNewest);
    }

    /// Issue #241: every one of the four knobs must reach the hub. A knob that is
    /// documented and inert is worse than an absent one — the operator's arithmetic would
    /// be wrong and nothing would say so.
    #[test]
    fn subscriber_limits_from_config_maps_every_knob() {
        // Unset config = today's behaviour, exactly.
        let cfg = Config::default();
        assert_eq!(
            subscriber_limits_from_config(&cfg).unwrap(),
            hub::SubscriberLimits::default(),
            "an unset config must produce the pre-#241 bounds"
        );

        let mut cfg = Config::default();
        cfg.limits.max_backlog_messages = Some(4242);
        cfg.limits.max_backlog_bytes = Some(64 * 1024 * 1024);
        cfg.limits.max_outbound_bytes = Some(32 * 1024 * 1024);
        cfg.limits.max_inflight_messages = Some(77);
        let l = subscriber_limits_from_config(&cfg).unwrap();
        assert_eq!(l.max_backlog_messages, 4242);
        assert_eq!(l.max_backlog_bytes, Some(64 * 1024 * 1024));
        assert_eq!(l.max_outbound_bytes, Some(32 * 1024 * 1024));
        assert_eq!(l.max_inflight_messages, Some(77));

        // A value past usize is a startup error, not a silent truncation (32-bit path).
        let mut cfg = Config::default();
        cfg.limits.max_backlog_bytes = Some(u64::MAX);
        assert_eq!(
            subscriber_limits_from_config(&cfg).is_err(),
            usize::try_from(u64::MAX).is_err()
        );

        // The reload gate runs the same conversion, so a config that could not start is
        // not swapped in live.
        let mut cfg = Config::default();
        cfg.node.data_dir = Some("/tmp/mqttd-precheck".into());
        assert!(runtime_precheck(&cfg).is_ok());

        // And a changed bound reports `limits` as requires-restart: the fields are
        // deliberately NOT in the live-swap mask (ADR 0041 §6).
        let base = Config::default();
        for mutate in [
            (|c: &mut Config| c.limits.max_backlog_messages = Some(5)) as fn(&mut Config),
            |c: &mut Config| c.limits.max_backlog_bytes = Some(8192),
            |c: &mut Config| c.limits.max_outbound_bytes = Some(8192),
            |c: &mut Config| c.limits.max_inflight_messages = Some(8),
        ] {
            let mut changed = base.clone();
            mutate(&mut changed);
            assert!(
                requires_restart(&base, &changed).contains(&"limits"),
                "a per-subscriber bound edit must be reported as requires-restart"
            );
        }
    }

    #[test]
    fn requires_restart_masks_the_live_swappable_fields() {
        let base = Config::default();
        // No change → nothing requires a restart.
        assert!(requires_restart(&base, &base).is_empty());

        // Live-swappable edits (ADR 0046 T4) report NO restart: quotas, allow_anonymous, and the
        // policy file paths are applied in place by the reloader.
        let mut live = base.clone();
        live.security.allow_anonymous = true;
        live.security.acl_file = Some("/etc/acl.toml".into());
        live.security.require_password_with_certificate = true;
        live.limits.max_sessions = Some(1000);
        live.admin.viewers = vec!["CN=oncall".into()];
        live.admin.operators = vec!["CN=root".into()];
        live.admin.cert = Some("/etc/mqttd/admin/renewed.pem".into());
        live.admin.client_ca = Some("/etc/mqttd/admin/new-ca.pem".into());
        // A changed replication factor is proposed to the cluster (ADR 0080 §4).
        live.durable.replicas = base.durable.replicas + 1;
        assert!(
            requires_restart(&base, &live).is_empty(),
            "quotas / allow_anonymous / ACL path / both-factors / admin roles and TLS / replicas are live"
        );

        // Non-live edits DO require a restart, reported by section.
        let mut restart = base.clone();
        restart.listeners.tls_bind = Some("0.0.0.0:8883".into());
        restart.cluster.peer_bind = Some("127.0.0.1:7001".into());
        restart.durable.lease_voters = 7;
        restart.admin.bind = Some("0.0.0.0:9443".into());
        // The ceiling on a jq or module call is what the instance pools were made with.
        restart.rules.function_max_ms = 500;
        let sections = requires_restart(&base, &restart);
        assert!(sections.contains(&"rules.function_max_ms"));
        assert!(!sections.contains(&"rules.jq"));
        assert!(sections.contains(&"admin"));
        assert!(sections.contains(&"listeners"));
        assert!(sections.contains(&"cluster"));
        assert!(sections.contains(&"durable"));
        assert!(!sections.contains(&"security"));
    }

    /// ADR 0080 §4: a reload that changes `durable.replicas` hands the new factor to the
    /// cluster as a proposal; one that leaves it alone proposes nothing.
    #[test]
    fn a_reload_proposes_a_changed_replication_factor() {
        let base = Config::default();
        let (hub, _rx) = tokio::sync::mpsc::unbounded_channel();
        let recorder = std::sync::Arc::new(mqtt_observability::RecordingAuditSink::new());
        let audit: std::sync::Arc<dyn mqtt_observability::AuditSink> = recorder.clone();
        let control = mqtt_cluster::replica_change::ReplicaChangeControl::new();
        super::apply_live_config(
            &base,
            &base,
            &hub::HubTx::from(hub.clone()),
            &audit,
            Some(&control),
            None,
        );
        assert_eq!(control.proposed(), None);
        let mut changed = base.clone();
        changed.durable.replicas = 3;
        super::apply_live_config(
            &base,
            &changed,
            &hub::HubTx::from(hub.clone()),
            &audit,
            Some(&control),
            None,
        );
        assert_eq!(control.proposed(), Some(3));
        assert_eq!(recorder.kinds(), vec!["config.reload".to_string()]);
    }

    /// ADR 0084: the `INSECURE:` line names why any client may read the rule trace — no
    /// ACL file, or an ACL whose default is allow — and is not said when the ACL denies by
    /// default, whether it says so or leaves `default` out.
    #[test]
    fn the_trace_exposure_names_why_the_trace_is_readable() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        assert_eq!(
            super::trace_exposure(&config),
            Some("no MQTTD_ACL_FILE is configured")
        );
        let grant =
            "\n[[rules]]\nactions = [\"subscribe\"]\ntopics = [\"$SYS/brokers/+/rules/#\"]\n";
        for (name, default, want) in [
            (
                "allow.toml",
                "default = \"allow\"\n",
                Some("the ACL's default is allow"),
            ),
            ("deny.toml", "default = \"deny\"\n", None),
            ("omitted.toml", "", None),
        ] {
            let path = dir.path().join(name);
            std::fs::write(&path, format!("{default}{grant}")).unwrap();
            config.security.acl_file = Some(path.display().to_string());
            assert_eq!(super::trace_exposure(&config), want, "{name}");
        }
    }

    /// The config crate validates the spelling; `mqtt_auth` decides what it means. The two
    /// lists live in different crates on purpose (mqtt-config has no broker dependencies),
    /// so this is where they are pinned together: a value the config accepts must parse,
    /// and one it rejects must not.
    #[test]
    fn the_config_and_the_authenticator_agree_on_identity_source_spellings() {
        use mqtt_auth::mtls::IdentitySource;
        for good in ["cn", "san-dns", "san-uri", "san-email"] {
            // The ephemeral opt-in (#240) keeps validation green; the subject here is
            // the identity-source spelling.
            let toml = format!(
                "[security]\nmtls_identity_source = \"{good}\"\n\
                 [durable]\nallow_ephemeral = true\n"
            );
            let cfg = Config::from_toml(&toml).expect("config accepts it");
            assert_eq!(
                IdentitySource::parse(good)
                    .expect("mqtt-auth accepts it")
                    .as_str(),
                good,
                "spelling must round-trip"
            );
            // ...and the broker reads back exactly that source, never the default.
            assert_eq!(
                identity_source_from_config(&cfg),
                IdentitySource::parse(good).unwrap()
            );
        }
        for bad in ["san", "dns", "common-name", "san_dns", ""] {
            assert!(
                Config::from_toml(&format!("[security]\nmtls_identity_source = \"{bad}\"\n"))
                    .is_err(),
                "config must reject {bad:?}"
            );
            assert!(
                IdentitySource::parse(bad).is_err(),
                "mqtt-auth must reject {bad:?}"
            );
        }
        // Unset means the historical Common Name, with no logging noise.
        assert_eq!(
            identity_source_from_config(&Config::default()),
            IdentitySource::CommonName
        );
    }

    /// Re-keying every ACL under live sessions is not a hot-swap: an edit to the identity
    /// source must be reported as requires-restart, not half-applied (ADR 0046 T4).
    #[test]
    fn changing_the_identity_source_requires_a_restart() {
        let base = Config::default();
        let mut changed = base.clone();
        changed.security.mtls_identity_source = Some("san-dns".into());
        assert!(requires_restart(&base, &changed).contains(&"security"));
    }

    #[test]
    fn runtime_precheck_rejects_what_startup_would_reject() {
        // Issue #240: bare defaults are ephemeral durability (durable ON, no data dir)
        // — the precheck now refuses them exactly as startup does, naming both remedies.
        let err = runtime_precheck(&Config::default())
            .expect_err("ephemeral durability without the opt-in must not be swapped in");
        for remedy in ["MQTTD_DATA_DIR", "MQTTD_ALLOW_EPHEMERAL_DURABILITY"] {
            assert!(
                err.contains(remedy),
                "must name {remedy}; reason was: {err}"
            );
        }
        // And each remedy unblocks it: the opt-in, a data dir, or durable off.
        let mut c = Config::default();
        c.durable.allow_ephemeral = true;
        assert!(runtime_precheck(&c).is_ok());
        let mut c = Config::default();
        c.node.data_dir = Some("/var/lib/mqttd".into());
        assert!(runtime_precheck(&c).is_ok());
        let mut c = Config::default();
        c.durable.enabled = false;
        assert!(runtime_precheck(&c).is_ok());

        // A zero publish rate / zero quota / zero watermark are all rejected before a live swap.
        let mut c = Config::default();
        c.limits.max_publish_rate = Some(0);
        assert!(runtime_precheck(&c).is_err());
        let mut c = Config::default();
        c.limits.max_sessions = Some(0);
        assert!(runtime_precheck(&c).is_err());
        let mut c = Config::default();
        c.durable.store_max_bytes = Some(0);
        assert!(runtime_precheck(&c).is_err());
        // Issue #239: an unsatisfiable min-replicas floor. `durable` is restart-scoped, so
        // a reload of this is only reported as a requires-RESTART section — and would then
        // brick the next boot. The reload gate must refuse it, as startup does. The
        // ephemeral opt-in is set so the failure is the FLOOR's (asserted on the text),
        // not #240's.
        let mut c = Config::default();
        c.durable.allow_ephemeral = true;
        c.durable.min_replicas = MinReplicas::Count(9);
        let err = runtime_precheck(&c).expect_err("a floor above R must not be swapped in");
        assert!(
            err.contains("exceeds the replication factor"),
            "reason was: {err}"
        );
        // The satisfiable spellings both pass, in both durability modes.
        for enabled in [true, false] {
            for floor in [MinReplicas::Majority, MinReplicas::Count(1)] {
                let mut c = Config::default();
                c.durable.allow_ephemeral = true;
                c.durable.enabled = enabled;
                c.durable.min_replicas = floor;
                assert!(runtime_precheck(&c).is_ok(), "{floor} / durable={enabled}");
            }
        }
    }

    /// Issue #239: with durable sessions OFF there is no durable plane to gate, but the
    /// placement ring is still built and still reported on `/statusz` and the
    /// `replication_write_floor` gauge. The resolved floor must be 1 there, or the
    /// documented page rule (`min_actual < write_floor`) fires on a non-durable cluster
    /// that drops to one live member — where every write is in fact accepted.
    ///
    /// It resolves to `DurableOff`, not `Fixed(1)`: both gate identically, but `/statusz`
    /// renders `Fixed` as `write_floor_source: "configured"`, which would tell an operator
    /// running the DEFAULT `min_replicas = "majority"` that they had chosen a floor of 1.
    /// That mislabel was found by the round-2 review of this change.
    #[test]
    fn a_non_durable_node_resolves_no_write_floor() {
        let mut c = Config::default();
        c.durable.enabled = false;
        assert_eq!(resolve_write_floor(&c).unwrap(), WriteFloor::DurableOff);
        // Even with the derived posture named, and even with an explicit floor set.
        c.durable.min_replicas = MinReplicas::Majority;
        c.runtime.ready_min_members = 3;
        assert_eq!(resolve_write_floor(&c).unwrap(), WriteFloor::DurableOff);
        c.durable.min_replicas = MinReplicas::Count(2);
        assert_eq!(resolve_write_floor(&c).unwrap(), WriteFloor::DurableOff);
        // And it still gates as a floor of 1 — the gate behaviour is unchanged.
        assert_eq!(
            crate::Placement::new(mqtt_cluster::NodeId("n".into()), 3)
                .with_write_floor(WriteFloor::DurableOff)
                .min_replicas(),
            1
        );
        // But the bound is still enforced: a config that is invalid the moment durable
        // sessions come back on is invalid now.
        c.durable.min_replicas = MinReplicas::Count(9);
        assert!(resolve_write_floor(&c).is_err());

        // With durable ON (the default) the derived posture is what boots.
        let mut on = Config::default();
        on.runtime.ready_min_members = 2;
        assert_eq!(
            resolve_write_floor(&on).unwrap(),
            WriteFloor::Majority { declared: 2 }
        );
    }

    // ---- accept-loop resilience (issue #504) -------------------------------
    //
    // The defect these pin was not that the backoff was wrong — there was no
    // backoff. `serve_tcp_clients` returned on any accept error, so ONE failure
    // ended that listener for the life of the process while the broker went on
    // looking healthy from outside. The contract is therefore about what the
    // loop does NOT do: it never stops accepting.

    #[test]
    fn a_vanished_peer_is_retried_immediately_not_paused() {
        // ECONNABORTED: the client sent SYN then went away before we accepted it.
        // Routine on any public listener, and under the old code sufficient on its
        // own to kill the listener — no overload required.
        let e = std::io::Error::from(std::io::ErrorKind::ConnectionAborted);
        assert_eq!(
            accept_backoff(&e),
            Duration::ZERO,
            "a dead peer must not delay the clients queued behind it"
        );
        let e = std::io::Error::from(std::io::ErrorKind::Interrupted);
        assert_eq!(accept_backoff(&e), Duration::ZERO, "EINTR is not a fault");
    }

    #[test]
    fn fd_exhaustion_pauses_so_the_listener_can_recover_instead_of_spinning() {
        // EMFILE (24) / ENFILE (23) are what an overloaded broker actually hits;
        // #504 froze accepts at ~38k connections. Retrying a full fd table in a
        // tight loop burns a core and frees nothing, so these must pause — and
        // must pause a BOUNDED amount, because the fds come back when the
        // existing connections drain, which they did in the #504 run.
        for raw in [24, 23, 105] {
            let e = std::io::Error::from_raw_os_error(raw);
            let pause = accept_backoff(&e);
            assert!(
                !pause.is_zero(),
                "errno {raw} must back off rather than spin"
            );
            assert!(
                pause <= Duration::from_secs(1),
                "errno {raw} backed off {pause:?}; recovery must stay prompt once fds free"
            );
        }
    }

    #[test]
    fn every_accept_error_still_leaves_the_listener_accepting() {
        // The regression that matters: no error classification may be a stop.
        // `accept_backoff` is total and returns a Duration — there is no "fatal"
        // value it can return — so this asserts the property across a spread of
        // kinds rather than trusting the match arms to stay exhaustive by eye.
        for kind in [
            std::io::ErrorKind::ConnectionAborted,
            std::io::ErrorKind::Interrupted,
            std::io::ErrorKind::PermissionDenied,
            std::io::ErrorKind::InvalidInput,
            std::io::ErrorKind::OutOfMemory,
            std::io::ErrorKind::Other,
        ] {
            let pause = accept_backoff(&std::io::Error::from(kind));
            assert!(
                pause <= Duration::from_secs(1),
                "{kind:?} must yield a bounded pause, never an exit"
            );
        }
    }
}

#[cfg(test)]
mod runtime_workers_tests {
    use super::{cpu_list, physical_cores_in, workers_from};

    #[test]
    fn an_explicit_count_wins_as_given() {
        assert_eq!(
            workers_from(Some(3), Some(8), Some(16), 32),
            (3, "MQTTD_WORKERS")
        );
        assert_eq!(
            workers_from(None, Some(8), Some(16), 32),
            (8, "TOKIO_WORKER_THREADS")
        );
        assert_eq!(
            workers_from(Some(48), None, Some(16), 32),
            (48, "MQTTD_WORKERS")
        );
    }

    #[test]
    fn the_physical_cores_are_the_default_clamped_to_the_available_parallelism() {
        assert_eq!(
            workers_from(None, None, Some(16), 32),
            (16, "the physical cores")
        );
        assert_eq!(
            workers_from(None, None, Some(16), 4),
            (4, "the physical cores")
        );
        assert_eq!(
            workers_from(None, None, None, 32),
            (32, "the available parallelism")
        );
    }

    #[test]
    fn a_sysfs_cpu_list_names_its_cpus() {
        assert_eq!(cpu_list("0-3,8,10-11"), vec![0, 1, 2, 3, 8, 10, 11]);
        assert_eq!(cpu_list("0"), vec![0]);
        assert_eq!(cpu_list(""), Vec::<usize>::new());
        assert_eq!(cpu_list("x,2-1,4"), vec![4]);
    }

    #[test]
    fn physical_cores_are_the_distinct_package_core_pairs_of_the_online_cpus() {
        let root = std::env::temp_dir().join(format!("mqttd-sysfs-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        // Four online CPUs on one package, two cores with a sibling each; CPU 4 is a
        // third core but offline, so it does not count.
        std::fs::write(root.join("online"), "0-3\n").unwrap();
        for (cpu, core) in [(0, 0), (1, 1), (2, 0), (3, 1), (4, 2)] {
            let dir = root.join(format!("cpu{cpu}/topology"));
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("physical_package_id"), "0\n").unwrap();
            std::fs::write(dir.join("core_id"), format!("{core}\n")).unwrap();
        }
        assert_eq!(physical_cores_in(&root), Some(2));
        assert_eq!(physical_cores_in(&root.join("missing")), None);
        let _ = std::fs::remove_dir_all(&root);
    }
}
