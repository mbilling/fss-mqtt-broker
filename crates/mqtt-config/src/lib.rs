//! Typed broker configuration with **secure defaults** (ADR 0046).
//!
//! This is the strict TOML schema for `mqttd`: one struct per concern, mirroring the
//! `MQTTD_*` environment surface documented in `mqttd`'s `main.rs`. It is
//! **deserialize-strict by default** — unknown keys fail the load, ALL of them listed
//! at once, so a typo fails loudly instead of being silently ignored — with one
//! deliberate escape hatch (`runtime.config_unknown_keys = "warn"`, issue #230 /
//! ADR 0058 T4): a config written for a NEWER broker must be able to boot an older
//! binary during a rollback or mixed-version window, unknown keys ignored LOUDLY
//! instead of crash-looping the fleet. Every default encodes the project's security
//! posture (TLS-only, anonymous off, deny-by-default authz, mTLS on). Insecure
//! options exist but must be turned on deliberately.
//!
//! The schema is the *shape*; how a file layers under env vars and flags
//! (defaults < file < env < flags) is ADR 0046 T2. Secret material is referenced **by path
//! only** (T5) — this struct carries file paths, never inlined keys.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Top-level broker configuration. Every section defaults to a secure, minimal posture;
/// `#[serde(default)]` lets a file set only what it overrides.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    /// Node identity and on-disk location.
    pub node: Node,
    /// Network listener bind addresses (all opt-in; unset = that listener is off).
    pub listeners: Listeners,
    /// TLS material for the client listeners (paths).
    pub tls: Tls,
    /// Authentication / authorization policy.
    pub security: Security,
    /// Cluster transport + membership.
    pub cluster: Cluster,
    /// Durable (consensus-backed) session storage.
    pub durable: Durable,
    /// Resource-governance caps and quotas (ADR 0041).
    pub limits: Limits,
    /// Metrics export (ADR 0020).
    pub observability: Observability,
    /// Runtime behaviour (shutdown, readiness, reload).
    pub runtime: Runtime,
    /// Online backup + restore (ADR 0062).
    pub backup: Backup,
    /// Audit-trail export (ADR 0066 T3).
    pub audit: Audit,
    /// The authenticated admin API (ADR 0081).
    pub admin: Admin,
    /// The rule engine (ADR 0083).
    pub rules: Rules,
    /// The unknown key paths the last parse IGNORED under
    /// [`UnknownConfigKeys::Warn`] (issue #230) — carried here so the caller can
    /// log them loudly without a signature change. Never serialized; empty under
    /// `refuse` (the load fails instead).
    #[serde(skip)]
    pub ignored_keys: Vec<String>,
}

/// Node identity and data directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Node {
    /// Stable node id (`MQTTD_NODE_ID`). Default `node-local`.
    pub id: String,
    /// Durable-plane data directory (`MQTTD_DATA_DIR`). Unset with durable ON (the
    /// default) is refused at validation unless `durable.allow_ephemeral` opts in
    /// (issue #240); unset with durable off is simply the in-memory store.
    pub data_dir: Option<String>,
    /// This node's self-advertised failure-domain label (`MQTTD_FAILURE_DOMAIN`, ADR 0016).
    pub failure_domain: Option<String>,
    /// Static `node-id → domain` failure-domain topology (`MQTTD_FAILURE_DOMAINS`).
    pub failure_domains: BTreeMap<String, String>,
    /// Run the hub loop on an OS thread of its own (`MQTTD_HUB_THREAD`, ADR 0092 D1,
    /// withdrawn by its Amendment 1). Default `false`: measured on the rig, the thread
    /// made every hand-off out of the hub a remote wake and cost a lone m6i.8xlarge 23%
    /// of its durable `QoS` 1 knee. `true` keeps the experiment available. Restart-scoped.
    pub hub_thread: bool,
    /// Pin the hub's thread to this CPU (`MQTTD_HUB_CORE`, ADR 0092 D1; Linux only, a
    /// warning elsewhere). Unset = not pinned. The runtime's workers are not kept off that
    /// CPU: for a core of the hub's own, keep the rest of the process off it too (a
    /// `taskset`, a cpuset). Ignored with `hub_thread = false`. Restart-scoped.
    pub hub_core: Option<u32>,
    /// How many hub loops ("data shards") the node runs (`MQTTD_HUB_SHARDS`, ADR 0093):
    /// each owns the clients of disjoint placement groups, and a publish matched on one
    /// shard is handed to the others for the subscribers they own. Default `1`, the one
    /// loop; `2` to `8` (ADR 0093 Amendment 3), on a node alone or with peers (Amendment
    /// 5). With `hub_thread = true`, shard `k` is pinned to `hub_core + k`.
    /// Restart-scoped.
    pub hub_shards: u8,
    /// ADR 0093 D4: how a shard wakes another for a batch of hand-offs
    /// (`MQTTD_HUB_HANDOFF_WAKE`). `"local"` (the default): the batch goes on the other
    /// shard's channel and the wake is this worker's, which on this runtime puts the
    /// woken shard in the sender's worker's LIFO slot, to run next on it. `"remote"`: the
    /// batch is posted to the shard's mailbox and a thread of the node's own wakes it,
    /// through the runtime's injection queue, for an idle worker to take. The arm the
    /// ADR measures; nothing with one shard. Restart-scoped.
    pub hub_handoff_wake: String,
    /// ADR 0093 D3, the per-pair credit (`MQTTD_HUB_HANDOFF_INFLIGHT`): how many
    /// acknowledged publishes one shard may have handed to another and not yet been
    /// answered for before it stops taking its own publishers' commands until an answer
    /// comes — the ingress credit then parks those publishers. A time in ADR 0091 D6's
    /// form: 16,384 (the default) is about 0.16 s of the target's queue at 10 µs a
    /// dispatch, well inside the 1 s stall budget that evicts a pending publish. `0`
    /// removes the cap (the prototype's behaviour: the pair collapses above its knee).
    /// Nothing with one shard. Restart-scoped.
    pub hub_handoff_inflight: u32,
    /// ADR 0093 Amendment 3 (`MQTTD_HUB_YIELD_DEEP`): the queue depth, in commands, from
    /// which a hub loop keeps its worker for 1,024 commands between yields instead of 64.
    /// Below it the loop yields every 64 commands, so a command that reaches a quiet loop
    /// waits at most a batch; from it the queue is the latency, and a yield buys nothing
    /// but the wake that brings the loop back (22–27% of a loop's time at the four-shard
    /// knee). 1,024 (the default) is one ingest batch. `0` turns the rule off: every 64
    /// commands, always. The rule applies on the shared multi-thread runtime; a loop on a
    /// thread of its own (`hub_thread`) yields every 64 commands regardless.
    /// Restart-scoped.
    pub hub_yield_deep: u32,
}

/// The node id a broker uses when the operator sets none.
///
/// Fine for a single node; **wrong for every node in a cluster**, since they would
/// all answer to it. Exposed so startup can warn when clustering is configured and
/// this is still the value.
pub const DEFAULT_NODE_ID: &str = "node-local";

impl Default for Node {
    fn default() -> Self {
        Self {
            id: DEFAULT_NODE_ID.to_string(),
            data_dir: None,
            failure_domain: None,
            failure_domains: BTreeMap::new(),
            hub_thread: false,
            hub_core: None,
            hub_shards: 1,
            hub_handoff_wake: "local".to_string(),
            hub_handoff_inflight: 16_384,
            hub_yield_deep: 1024,
        }
    }
}

/// Listener bind addresses. Every listener is **opt-in**: `None` means that transport is
/// not served. TLS is the intended default; plaintext/WS are for local testing or a fronted
/// deployment and are loudly logged as insecure when enabled.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Listeners {
    /// TLS client listener (`MQTTD_TLS_BIND`), e.g. `0.0.0.0:8883`. Needs [`Tls::cert`]/[`Tls::key`].
    pub tls_bind: Option<String>,
    /// Insecure plaintext client listener (`MQTTD_PLAINTEXT_BIND`), e.g. `127.0.0.1:1883`.
    pub plaintext_bind: Option<String>,
    /// MQTT-over-WebSocket (`ws://`) listener (`MQTTD_WS_BIND`).
    pub ws_bind: Option<String>,
    /// MQTT-over-WebSocket-Secure (`wss://`) listener (`MQTTD_WSS_BIND`); shares the TLS material.
    pub wss_bind: Option<String>,
    /// MQTT-over-QUIC (UDP) listener (`MQTTD_QUIC_BIND`).
    pub quic_bind: Option<String>,
    /// HTTP health/probe listener (`MQTTD_HEALTH_BIND`): `/livez`, `/readyz`, `/metrics`.
    pub health_bind: Option<String>,
    /// Optional separate `/metrics` listener (`MQTTD_METRICS_BIND`), to isolate the scrape.
    pub metrics_bind: Option<String>,
    /// Per-listener anonymous access (issue #669): each overrides
    /// [`Security::allow_anonymous`] for its listener alone, and unset inherits it — so a
    /// plaintext listener on a trusted segment can admit anonymous clients while the TLS
    /// listener requires credentials. Env `MQTTD_<LISTENER>_ALLOW_ANONYMOUS` takes
    /// `1/true/on/yes` or `0/false/off/no`. Restart-scoped, like the binds.
    pub tls_allow_anonymous: Option<bool>,
    /// See [`Listeners::tls_allow_anonymous`] (`MQTTD_PLAINTEXT_ALLOW_ANONYMOUS`).
    pub plaintext_allow_anonymous: Option<bool>,
    /// See [`Listeners::tls_allow_anonymous`] (`MQTTD_WS_ALLOW_ANONYMOUS`).
    pub ws_allow_anonymous: Option<bool>,
    /// See [`Listeners::tls_allow_anonymous`] (`MQTTD_WSS_ALLOW_ANONYMOUS`).
    pub wss_allow_anonymous: Option<bool>,
    /// See [`Listeners::tls_allow_anonymous`] (`MQTTD_QUIC_ALLOW_ANONYMOUS`).
    pub quic_allow_anonymous: Option<bool>,
}

/// The default of [`Tls::expiry_warn_permille`]: two thirds of a lifetime (ADR 0088 O8),
/// rounded up to the next thousandth.
pub const DEFAULT_TLS_EXPIRY_WARN_PERMILLE: u16 = 667;

/// TLS material for the client listeners. Paths, never inlined key bytes (ADR 0046 T5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Tls {
    /// Server certificate chain PEM (`MQTTD_TLS_CERT`).
    pub cert: Option<String>,
    /// Server private key PEM (`MQTTD_TLS_KEY`).
    pub key: Option<String>,
    /// Client-CA bundle PEM (`MQTTD_TLS_CLIENT_CA`); when set, clients must present a cert
    /// it issued (mTLS).
    pub client_ca: Option<String>,
    /// Client-certificate revocation list PEM (`MQTTD_TLS_CRL`); requires [`Tls::client_ca`].
    pub crl: Option<String>,
    /// TLS 1.3 session-resumption cache size per listener (`MQTTD_TLS_SESSION_CACHE`).
    /// `None` uses the broker default (32k entries — rustls' own 256 is no resumption at
    /// fleet scale); `0` disables resumption so every connection is fully re-verified.
    pub session_cache: Option<usize>,
    /// Admit TLS 1.2 clients on the client-facing TLS listener
    /// (`MQTTD_TLS_ALLOW_TLS12`). **Off by default and loudly logged when on** — a
    /// reduced posture for fleets whose device firmware cannot negotiate 1.3. Never
    /// affects the cluster bus or QUIC (1.3 by protocol). Even when on, 1.2 is
    /// HARDENED: ECDHE+AEAD suites only, and Extended Master Secret (RFC 7627)
    /// required — see [`Tls::allow_unsafe_tls12_features`].
    pub allow_tls12: bool,
    /// Relax the hardened TLS 1.2 posture (`MQTTD_TLS_ALLOW_UNSAFE_TLS12_FEATURES`):
    /// admits legacy clients that cannot do Extended Master Secret, reopening the
    /// triple-handshake surface for exactly those clients. **Off by default**, loudly
    /// logged when on, and a configuration ERROR without [`Tls::allow_tls12`] — a
    /// relaxation of something that is off cannot mean anything.
    pub allow_unsafe_tls12_features: bool,
    /// How much of its lifetime a certificate, CA or revocation list may spend before the
    /// broker warns about it (`MQTTD_TLS_EXPIRY_WARN_PERMILLE`, ADR 0088 D2), in
    /// thousandths: `1..=1000`, default `667` (two thirds). It applies to every TLS
    /// material the broker loads, the cluster bus's and the admin listener's included,
    /// and is the threshold of the log warning, of `mqttd_tls_expiry_warn_ratio` (which
    /// the shipped alert compares against) and of `--check-tls` and `--check-config`.
    /// Per mille and not a fraction because this struct derives `Eq`; `1000` warns only
    /// at expiry. Read at startup.
    pub expiry_warn_permille: u16,
    /// End a client session when the certificate it was admitted with passes `notAfter`
    /// (`MQTTD_TLS_END_SESSIONS_AT_CERT_EXPIRY`, `1`/`0`; ADR 0088 O2). **Off by
    /// default**: devices with long sessions and short certificates exist, and a
    /// certificate is otherwise checked at the handshake only. On, the session is ended
    /// within a second of its leaf's end as a revoked one is (v5: DISCONNECT `0x87`),
    /// counted as `mqttd_revocation_evictions_total{reason="cert-expired"}`, and the
    /// client must reconnect with a valid certificate. Applies to the TLS, WSS and QUIC
    /// listeners' client certificates; a session relayed to another node (ADR 0005) is
    /// not covered. Cluster peer links are always ended at expiry and have no setting.
    /// Read at startup.
    pub end_sessions_at_cert_expiry: bool,
}

impl Default for Tls {
    fn default() -> Self {
        Self {
            cert: None,
            key: None,
            client_ca: None,
            crl: None,
            session_cache: None,
            allow_tls12: false,
            allow_unsafe_tls12_features: false,
            expiry_warn_permille: DEFAULT_TLS_EXPIRY_WARN_PERMILLE,
            end_sessions_at_cert_expiry: false,
        }
    }
}

/// Authentication + authorization policy. Secure by default: no anonymous access, mTLS
/// required, deny-by-default authorization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Security {
    /// Permit clients presenting no credentials (`MQTTD_ALLOW_ANONYMOUS`). Default `false`.
    pub allow_anonymous: bool,
    /// Require a client certificate (mTLS) on TLS listeners. Default `true`.
    pub require_client_cert: bool,
    /// Which field of a verified client certificate is the identity
    /// (`MQTTD_MTLS_IDENTITY_SOURCE`, ADR 0004 T11): `"cn"` (default), `"san-dns"`,
    /// `"san-uri"`, or `"san-email"`. `None` means `"cn"`. Applies to client listeners
    /// only — the cluster bus binds peer node ids to the Common Name by definition
    /// (ADR 0004 T7).
    pub mtls_identity_source: Option<String>,
    /// Argon2id `username:phc-hash` password file (`MQTTD_PASSWORD_FILE`).
    pub password_file: Option<String>,
    /// Require BOTH factors from a client that presents a verified certificate
    /// (`MQTTD_REQUIRE_PASSWORD_WITH_CERTIFICATE`, issue #670): its CONNECT must also carry
    /// a username equal to the certificate identity and a password that verifies for it.
    /// Default `false`: the certificate alone admits the client and any wire credential is
    /// ignored (ADR 0004). Needs `tls.client_ca` and a password verifier
    /// (`password_file` or `http_auth`). Certificate-less clients are not affected — on a
    /// TLS listener with a client CA the handshake already refuses them. Hot-reloadable; a
    /// change applies to new CONNECTs — established sessions are not re-authenticated.
    pub require_password_with_certificate: bool,
    /// Topic-ACL TOML policy file (`MQTTD_ACL_FILE`); without it authorization is not
    /// enforced and loudly logged.
    pub acl_file: Option<String>,
    /// JWT verification (ADR 0013).
    pub jwt: Jwt,
    /// OIDC-mode token verification (ADR 0050).
    pub oidc: Oidc,
    /// Remote HTTP authentication hook (ADR 0004 T16).
    pub http_auth: HttpAuth,
    /// Seconds a client may take to authenticate before the connection is dropped
    /// (`MQTTD_AUTH_TIMEOUT`).
    pub auth_timeout_secs: Option<u64>,
    /// Repeated-auth-failure penalty box (`MQTTD_AUTH_PENALTY_*`, ADR 0041 T2).
    pub auth_penalty: AuthPenalty,
}

impl Default for Security {
    fn default() -> Self {
        Self {
            allow_anonymous: false,
            require_client_cert: true,
            mtls_identity_source: None,
            password_file: None,
            require_password_with_certificate: false,
            acl_file: None,
            jwt: Jwt::default(),
            oidc: Oidc::default(),
            http_auth: HttpAuth::default(),
            auth_timeout_secs: None,
            auth_penalty: AuthPenalty::default(),
        }
    }
}

/// JWT verification key + optional claim constraints (`MQTTD_JWT_*`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Jwt {
    /// Path to a file holding the HS256 shared secret (`MQTTD_JWT_HS256_SECRET_FILE`, ADR 0046
    /// T5): secret-by-reference, so the HMAC key is mounted from a Secret, never inlined.
    /// Whitespace around the secret is trimmed. What remains must be at least 32 bytes
    /// (256 bits, RFC 7518 §3.2): a shorter secret can be guessed offline from one captured
    /// token, and an empty one lets anyone sign a token. A shorter or empty secret is
    /// refused: the broker does not start, `--check-config --preflight` fails, and a reload
    /// keeps the running verifier.
    pub hs256_secret_file: Option<String>,
    /// RS256 public-key PEM (`MQTTD_JWT_RS256_PEM`).
    pub rs256_pem_file: Option<String>,
    /// The `iss` claim a token must carry (`MQTTD_JWT_ISSUER`): a token without it, or with
    /// another value, is refused.
    pub issuer: Option<String>,
    /// The `aud` claim a token must carry (`MQTTD_JWT_AUDIENCE`): a token without it, or
    /// with another value, is refused.
    pub audience: Option<String>,
}

/// OIDC-mode token verification (`MQTTD_OIDC_*`, ADR 0050): issuer-URL discovery,
/// JWKS rotation followed live. Distinct from the static-key `Jwt` section — the two
/// are separate authenticators and are not mixed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Oidc {
    /// Issuer URL (`MQTTD_OIDC_ISSUER`); enables OIDC mode. Must be https unless
    /// `allow_http` (testing) is set. Also the `iss` claim every token must carry.
    pub issuer: Option<String>,
    /// The `aud` claim every token must carry (`MQTTD_OIDC_AUDIENCE`); mandatory in OIDC
    /// mode. A token without `aud`, or without this value in it, is refused.
    pub audience: Option<String>,
    /// JWKS background-refresh interval in seconds (`MQTTD_OIDC_JWKS_REFRESH`, default 300).
    pub jwks_refresh_secs: Option<u64>,
    /// Staleness window in seconds before fail-closed (`MQTTD_OIDC_MAX_STALE`, default 86400).
    pub max_stale_secs: Option<u64>,
    /// Permit an http:// issuer (`MQTTD_OIDC_ALLOW_HTTP` — INSECURE, loudly logged; tests).
    pub allow_http: bool,
    /// Claim to read group memberships from (`MQTTD_OIDC_GROUPS_CLAIM`, default `groups`).
    pub groups_claim: Option<String>,
    /// Accept only JWT access tokens as RFC 9068 types them, header `typ` `at+jwt`
    /// (`MQTTD_OIDC_REQUIRE_AT_JWT`, `1`/`0`), so an ID token cannot stand in for an access
    /// token. **Off by default**: most providers do not type their access tokens that way;
    /// turn it on where yours does.
    pub require_at_jwt: bool,
}

/// Remote HTTP authentication hook (`MQTTD_HTTP_AUTH_*`, ADR 0004 T16).
///
/// One hook reaches every backend the broker will never implement natively — LDAP,
/// `OAuth2` introspection, a bespoke user table. The broker `POST`s the credential to `url`
/// and reads the **HTTP status** as the verdict.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HttpAuth {
    /// Endpoint to POST credentials to (`MQTTD_HTTP_AUTH_URL`); enables the hook.
    /// Must be `https` unless [`allow_http`](Self::allow_http) is set.
    pub url: Option<String>,
    /// Per-request timeout in seconds (`MQTTD_HTTP_AUTH_TIMEOUT`, default 5).
    ///
    /// The broker applies no timeout of its own around an authenticator, so this is the
    /// only bound on how long a CONNECT can wait. It expires **closed**.
    pub timeout_secs: Option<u64>,
    /// Seconds to cache an ACCEPTED credential (`MQTTD_HTTP_AUTH_CACHE_SECS`, default 0
    /// = no caching). Rejections are never cached: a fixed password must take effect at
    /// once, and caching denials would turn a hook outage into a lasting one.
    pub cache_secs: Option<u64>,
    /// Most accepted credentials to hold in the cache (`MQTTD_HTTP_AUTH_CACHE_MAX`,
    /// default 10000). The cache sits on an attacker-reachable path, so it is bounded.
    pub cache_max: Option<u64>,
    /// Permit an `http://` hook URL (`MQTTD_HTTP_AUTH_ALLOW_HTTP` — INSECURE, loudly
    /// logged; tests only). Credentials cross this link.
    pub allow_http: bool,
}

/// Auth-failure penalty box (`MQTTD_AUTH_PENALTY_*`, ADR 0041 T2).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthPenalty {
    /// Failures from one IP before it is penalty-boxed (`MQTTD_AUTH_PENALTY_THRESHOLD`).
    pub threshold: Option<u32>,
    /// Seconds a penalty decays over (`MQTTD_AUTH_PENALTY_DECAY_SECS`).
    pub decay_secs: Option<u64>,
}

/// Cluster transport (peer links) and SWIM membership.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Cluster {
    /// Inter-node listener bind (`MQTTD_PEER_BIND`).
    pub peer_bind: Option<String>,
    /// Peer-link address gossip advertises (`MQTTD_PEER_ADVERTISE`); default the bind.
    pub peer_advertise: Option<String>,
    /// Static peer addresses to dial (`MQTTD_PEERS`).
    pub peers: Vec<String>,
    /// Cluster-bus mTLS material (`MQTTD_PEER_TLS_*`); set all three or none.
    pub peer_tls: PeerTls,
    /// SWIM gossip membership.
    pub swim: Swim,
    /// Refuse to serve after re-founding a cluster beside a live one
    /// (`MQTTD_REFOUND_GUARD`, default `true`).
    ///
    /// A node founds a cluster precisely because it starts with no seeds, and a node
    /// whose data dir was lost cannot tell "first ever bootstrap" from "my volume was
    /// wiped while the cluster kept running" — the wipe deleted exactly the state that
    /// would have differed. So it mints a second identity beside the live one and, with
    /// nothing to hold it back, passes readiness and starts serving clients an empty
    /// session and retained store.
    ///
    /// The guard keys on the one signal only the *second* case produces: surviving peers
    /// keep greeting this node, their datagrams carry the other identity, and they are
    /// dropped as `cluster-mismatch`. On a genuine first bootstrap no peer exists to send
    /// one, so the guard cannot fire. When it does fire the node latches `NotReady` for the
    /// rest of the process, staying out of load-balancer rotation until a human runs the
    /// documented wipe-and-rejoin.
    ///
    /// Set `false` only to re-bootstrap deliberately beside a cluster you are abandoning.
    pub refound_guard: bool,
    /// Prefer a **local** `$share` member when one is online
    /// (`MQTTD_SHARED_PREFER_LOCAL`, default `true`; set `0`/`false`/`off`/`no`
    /// for plain round-robin over every online member, local or remote).
    ///
    /// Why it exists: shared selection is round-robin across the whole group, so
    /// a group spread over N nodes picks a REMOTE member roughly (N-1)/N of the
    /// time and every one of those publishes crosses the cluster bus. For a
    /// workload that is already partitioned by topic — one tenant per group, its
    /// consumers present on every node — that forwarding is pure overhead: a
    /// local member could have served the message with no network hop at all.
    /// Measured on the ADR 0077 lane E tenancy ladder (issue #508): a 5-node
    /// cluster carried **12 sites / 360,000 msg/s** at p99 <=1s with round-robin
    /// and **17 sites / 510,000 msg/s** with this on — **+42%** — and past the
    /// knee it degrades gracefully (98.9% delivered at 594k) where round-robin
    /// collapsed to 53%. Per node that is 102,000 msg/s against a single-node
    /// knee of 90,000-120,000, i.e. capacity that scales with the cluster. The
    /// ceiling it removes is the cluster bus itself: round-robin over a group
    /// spread across N nodes picks a REMOTE member roughly (N-1)/N of the time,
    /// so at N=5 about 80% of publishes crossed the network for no reason.
    ///
    /// What it costs, and why it is still worth defaulting ON: round-robin is
    /// what makes a shared subscription *fair* — every member takes an equal
    /// share regardless of where publishers connect. Local-first keeps that
    /// fairness WITHIN a node and gives it up ACROSS nodes, so an uneven
    /// publisher spread produces an uneven consumer load. MQTT 5 does not
    /// require even distribution among shared subscribers, so this is a
    /// spec-legal trade, but it IS a behaviour change: a deployment that relies
    /// on equal shares across nodes should set this off.
    ///
    /// It is not always a win. The preference only applies when the publishing
    /// node hosts an online member of that group; a group with no local member
    /// falls back to remote exactly as before (it never drops). So a deployment
    /// with few consumers per group spread thinly over many nodes — say two
    /// members across ten nodes — finds no local member on most nodes and gains
    /// nothing, while paying the fairness cost. Structural partition ownership,
    /// not this knob, is what that case needs.
    pub shared_prefer_local: bool,
    /// How often the local `$share` preference actually fires, PER MILLE
    /// (`MQTTD_SHARED_LOCAL_BIAS`, default `1000` = always, i.e. today's
    /// behaviour bit for bit) — issue #613 item 3.4.
    ///
    /// The unit is load-bearing: per mille, `u16`. Not a percent (a consumer
    /// written against 0..=100 would silently deliver one tenth of the configured
    /// locality, and no config test would catch it — the config tests never see
    /// the hub) and not an `f64` (`Cluster` derives `Eq`).
    ///
    /// `shared_prefer_local` stays the OUTER gate: this is consulted only inside
    /// it, which is why turning the boolean off still folds to bias 0 through
    /// [`effective_shared_local_bias_permille`](Cluster::effective_shared_local_bias_permille).
    ///
    /// It exists because the locality preference is not a binary good: at 1000 a
    /// group spread over N nodes gives up cross-node fairness entirely, and the
    /// only alternative the boolean offers is giving up the throughput entirely.
    /// A bias lets a deployment buy most of the bus saving while keeping some
    /// rotation across nodes.
    pub shared_local_bias_permille: u16,
}

impl Cluster {
    /// The bias the hub should actually be given: 0 when `shared_prefer_local` is
    /// off, otherwise the configured per mille (issue #613 item 3.4).
    ///
    /// `main.rs` must pass THIS, never the raw field. With the raw field,
    /// `MQTTD_SHARED_PREFER_LOCAL=0` stops folding to bias 0 in the config layer
    /// and the off switch silently depends on a hub-side guard that a later
    /// simplification could remove.
    #[must_use]
    pub fn effective_shared_local_bias_permille(&self) -> u16 {
        if self.shared_prefer_local {
            self.shared_local_bias_permille.min(1000)
        } else {
            0
        }
    }
}

impl Default for Cluster {
    fn default() -> Self {
        Self {
            peer_bind: None,
            peer_advertise: None,
            peers: Vec::new(),
            peer_tls: PeerTls::default(),
            swim: Swim::default(),
            // Data-safe default (as with `durable.enabled`): a node that re-founds beside
            // a live cluster must not serve from an empty store.
            refound_guard: true,
            // Off: round-robin is the fair behaviour and the one every existing
            // deployment already has. Locality preference trades that fairness for
            // throughput and must be asked for.
            shared_prefer_local: true,
            // 1000 = the preference always fires, which is exactly what
            // `shared_prefer_local: true` meant before this knob existed
            // (issue #613 item 3.4).
            shared_local_bias_permille: 1000,
        }
    }
}

/// Cluster-bus (peer link) mTLS material (`MQTTD_PEER_TLS_*`). Paths only.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PeerTls {
    /// Cluster CA bundle PEM (`MQTTD_PEER_TLS_CA`).
    pub ca: Option<String>,
    /// Cluster-bus leaf certificate PEM (`MQTTD_PEER_TLS_CERT`).
    pub cert: Option<String>,
    /// Cluster-bus leaf key PEM (`MQTTD_PEER_TLS_KEY`).
    pub key: Option<String>,
    /// Cluster-bus CRL PEM (`MQTTD_PEER_TLS_CRL`); requires the three above.
    pub crl: Option<String>,
}

/// SWIM gossip membership (`MQTTD_SWIM_*`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Swim {
    /// Gossip UDP bind (`MQTTD_SWIM_BIND`); requires [`Cluster::peer_bind`].
    pub bind: Option<String>,
    /// Gossip address this node ADVERTISES as its own (`MQTTD_SWIM_ADVERTISE`);
    /// default the bind. Set it where the dialable address differs from the bound
    /// one — NAT, container port mapping — or whenever the bind is the unspecified
    /// host (`0.0.0.0`), which peers cannot dial (issue #396): without it they rely
    /// on learning this node's address from its datagram sources, which is correct
    /// on symmetric networks and wrong behind NAT. The unspecified host is refused
    /// here by `validate()` for the same reason.
    pub advertise: Option<String>,
    /// Seed member gossip addresses (`MQTTD_SWIM_SEEDS`).
    pub seeds: Vec<String>,
    /// 64-hex cluster gossip key, **inline** (`MQTTD_SWIM_KEY`). A raw secret; prefer
    /// [`Swim::key_file`] to keep it out of the config file (ADR 0046 T5). Mutually exclusive
    /// with `key_file`.
    pub key: Option<String>,
    /// Path to a file holding the 64-hex cluster gossip key (`MQTTD_SWIM_KEY_FILE`, ADR 0046 T5):
    /// the secret-by-reference form, mountable from a Kubernetes Secret so it never sits in the
    /// committed config file. Mutually exclusive with the inline `key`.
    pub key_file: Option<String>,
    /// Extra accepted gossip keys for zero-downtime rotation (`MQTTD_SWIM_KEY_ACCEPT`).
    pub key_accept: Vec<String>,
    /// Per-node gossip signature posture (`MQTTD_SWIM_SIGNED`): `require` or `off`.
    pub signed: Option<String>,
    /// Gossip anti-replay posture (`MQTTD_SWIM_REPLAY`): `require` or `off`.
    pub replay: Option<String>,
}

/// Durable (consensus-backed) session storage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Durable {
    /// Whether durable sessions are enabled (`MQTTD_DURABLE_SESSIONS`). Default `true`
    /// (ADR 0029): durable is the secure, data-safe default.
    pub enabled: bool,
    /// Bounded lease-consensus voter set size (`MQTTD_LEASE_VOTERS`, ADR 0021). Default 5.
    pub lease_voters: u32,
    /// The replication factor a NEW cluster is founded with (`MQTTD_REPLICAS`, ADR 0080):
    /// how many nodes keep a copy of each durable placement group, 2 to 7, default 2
    /// (the copy count `HiveMQ` defaults to; ADR 0080 T4). It is
    /// cluster state, not a per-node setting: the node that founds the cluster
    /// commits it through the lease group before any group is assigned, and every
    /// node then uses the committed value. On a node joining an existing cluster, or
    /// restarting in one, a different value here changes nothing (it is logged). A
    /// cluster founded before ADR 0080 runs at 3.
    ///
    /// Changing it and reloading (SIGHUP or the file watch) proposes the new factor
    /// to the running cluster (ADR 0080 §4). The lease leader opens the change when
    /// its own reload asks for it, so reload every node (a config-map roll does). The
    /// change is refused with fewer nodes than copies or while another change runs;
    /// `/statusz` `replication_factor` shows its progress, or why it waits.
    ///
    /// At 2 the write quorum is both copies, so a slow, suspected or dead node pauses
    /// durable writes for every group it holds a copy of; at 3 only for the groups it
    /// OWNS (a lost non-owner copy is ridden through). Either way the paused groups
    /// wait out failover — failure detection, lease reassignment and recovery —
    /// measured at about 15 s for a crash and about 20 s for an 8 s stall on three
    /// nodes (ADR 0080 T3). R=2 pauses more groups, not for longer. Even values above
    /// 2 cost a copy without tolerating another failure (4 needs 3 acks, like 3 needs 2).
    pub replicas: u8,
    /// Disk high-water byte cap for the durable store (`MQTTD_STORE_MAX_BYTES`, ADR 0041 T5).
    pub store_max_bytes: Option<u64>,
    /// Min-replicas write floor (`MQTTD_MIN_REPLICAS`, issue #167; on by default
    /// since issue #239): a placement group whose replica set has shrunk below the
    /// floor REFUSES durable writes (QoS>=1 acks withheld, retained mutations queue)
    /// instead of silently promising less durability than configured — down to
    /// quorum-of-1 without this.
    ///
    /// Default [`MinReplicas::Majority`]: the floor is **derived** from the membership
    /// this node knows — `min(R, witness) / 2 + 1`, where the witness is the
    /// quorum-committed durable roster (or, before it is first pushed, the high-water
    /// observed membership and `runtime.ready_min_members`). Capped at the replication
    /// factor, so it is **1** while the node has never known a peer (a fresh single node
    /// stays fully operational) and **2** once it knows it belongs to a cluster of two or
    /// more — which is what the write quorum (`len/2+1`) already needs, so it costs no
    /// availability. The cap also means it stays 2 in a wider topology: on 5 or 7 nodes a
    /// group down to 2 copies still commits.
    ///
    /// An explicit integer keeps #167's absolute-floor meaning; `1` is the documented
    /// opt-out (accept single-copy acks). A floor above the replication factor is
    /// rejected at startup as unsatisfiable. With `enabled = false` there is no durable
    /// plane and no floor at all.
    pub min_replicas: MinReplicas,
    /// Opt in to **ephemeral durability** (`MQTTD_ALLOW_EPHEMERAL_DURABILITY`,
    /// presence = on; ADR 0029 as-delivered, issue #240): durable sessions ON with no
    /// `node.data_dir`, so the consensus-replicated state lives only in MEMORY and a
    /// correlated restart of a quorum LOSES acknowledged messages. **Off by default**:
    /// without it that combination REFUSES to start (and fails `--check-config` and a
    /// live reload). For development and tests only, loudly **warned** while active —
    /// styled on the bridge's `spool.allow_ephemeral_spool` (ADR 0060 T4). Durable
    /// explicitly off (`enabled = false`) never needs it: the lightweight in-memory
    /// store is an explicit choice already.
    pub allow_ephemeral: bool,
    /// Opt in to **per-message durability selection** (`MQTTD_ALLOW_RELAXED_PUBLISH`,
    /// presence = on; ADR 0072): an MQTT 5 publisher may weaken ITS OWN ack's
    /// meaning per message via the `mqttd-durability` user property
    /// (`local` = ack after the owner's fsync without the quorum wait;
    /// `relaxed` = ack after accept+submit, durability best-effort). **Off by
    /// default**: without it the property is ignored and every publish gets the
    /// full ack-after-quorum path — strictly stronger than requested, never
    /// weaker. The reservation this delivers is ADR 0018's: a relaxed mode "MAY
    /// be offered later as an opt-in, loudly logged".
    pub allow_relaxed_publish: bool,
    /// Durable **ownership domain** (`MQTTD_OWNERSHIP_DOMAIN`, ADR 0073):
    /// `"members"` (default) lets every admitted member own durable groups once the
    /// whole cluster advertises the capability (peer proto >= 8) — capacity scales
    /// with nodes; `"voters"` keeps ADR 0049's restriction to the lease-voter set —
    /// the loud opt-out escape hatch, and the automatic posture whenever ANY member
    /// (e.g. a rolled-back binary) lacks the capability.
    pub ownership_domain: OwnershipDomain,
    /// Write elision on the durable `QoS` 1 path (`MQTTD_DURABLE_WRITE_ELISION_MS`,
    /// ADR 0089), in milliseconds: how long a delivery to an online persistent
    /// subscriber is held, sent but not yet written, waiting for the subscriber's
    /// PUBACK to stand in for the durable write. `50` (the default since 1.3.0, ADR
    /// 0089 Amendment 1); 30-50 ms is the supported range: the window must cover the
    /// subscriber's acknowledgement tail under load, and a subscriber that keeps up pays
    /// nothing for a long one. The publisher's ack waits for the subscriber's PUBACK or
    /// the write, whichever comes first. `0` turns it off: every such delivery is
    /// written before it is sent, as before 1.3.0.
    pub write_elision_ms: u32,
}

/// The durable ownership domain (`durable.ownership_domain`, ADR 0073).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OwnershipDomain {
    /// Every admitted member may own durable groups (capability-gated cluster-wide).
    Members,
    /// Ownership restricted to the lease-voter set (ADR 0049's posture).
    Voters,
}

/// Online backup + restore of the durable state ([ADR 0062](../../../docs/adr/0062-online-backup-and-restore.md)).
///
/// The export is taken from the LIVE node — nothing is stopped — and is **per node**: a
/// cluster backup is the set of every node's export. Off by default (`every_secs = 0`),
/// because a scheduled backup with no destination would be a promise the broker cannot
/// keep; `mqttd --backup` triggers one on demand whenever `dir` is set.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Audit {
    /// RFC 5424 syslog endpoint for the audit-chain export (`MQTTD_AUDIT_SYSLOG`),
    /// `host:port` over TCP. Unset = no export; the chain still lands in the broker
    /// log either way. The export sheds-and-counts when the endpoint is slower than
    /// the audit rate — see docs/AUDIT-SCHEMA.md for the record format, the SIEM
    /// boundary invariant, and the verification procedure.
    pub syslog: Option<String>,
}

/// The authenticated admin API ([ADR 0081](../../../docs/adr/0081-admin-api.md)).
///
/// Off unless [`Admin::bind`] is set. It is never the health or metrics listener: it
/// serves client and session detail, so it requires TLS with a client certificate, and a
/// certificate is admitted only if its subject is listed in [`Admin::viewers`] or
/// [`Admin::operators`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Admin {
    /// Admin API listener (`MQTTD_ADMIN_BIND`), e.g. `0.0.0.0:9443`. Unset = no admin API.
    /// Needs [`Admin::cert`], [`Admin::key`] and [`Admin::client_ca`].
    pub bind: Option<String>,
    /// Admin listener server certificate chain PEM (`MQTTD_ADMIN_CERT`). Hot-reloadable:
    /// a reload serves the renewed certificate on the next admin connection.
    pub cert: Option<String>,
    /// Admin listener private key PEM (`MQTTD_ADMIN_KEY`). Hot-reloadable.
    pub key: Option<String>,
    /// CA bundle PEM that issues admin client certificates (`MQTTD_ADMIN_CLIENT_CA`).
    /// Every admin request presents a certificate it issued. Hot-reloadable.
    pub client_ca: Option<String>,
    /// Certificate subjects granted the read-only `viewer` role (`MQTTD_ADMIN_VIEWERS`,
    /// `;`-separated). An entry is either the full subject (`CN=ops,O=example`) or
    /// `CN=<name>`, which matches any subject with that Common Name. Hot-reloadable.
    pub viewers: Vec<String>,
    /// Certificate subjects granted the `operator` role, which may also call the actions
    /// (`MQTTD_ADMIN_OPERATORS`, `;`-separated, same syntax as [`Admin::viewers`]).
    /// Hot-reloadable.
    pub operators: Vec<String>,
    /// The port other nodes' admin listeners use (`MQTTD_ADMIN_PEER_PORT`), for the cluster
    /// view (ADR 0081 §2): a node reaches a peer at the host of that peer's cluster-bus
    /// address and this port. Unset = the port of [`Admin::bind`], the usual case when
    /// every node runs the same config.
    pub peer_port: Option<u16>,
}

/// The rule engine ([ADR 0083](../../../docs/adr/0083-rule-engine.md)): EMQX-compatible
/// rule SQL evaluated on every publish, with `republish` and `console` actions
/// (`docs/RULES.md`), and how its running rules are watched and edited
/// ([ADR 0084](../../../docs/adr/0084-watching-and-editing-rules-live.md)).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Rules {
    /// The rules file (`MQTTD_RULES_FILE`), a TOML file of `[rules.<id>]` tables. Unset =
    /// no rules. Hot-reloadable: `SIGHUP` (or the config watch) re-reads it, validating
    /// before the swap — a file that does not load keeps the running rules.
    pub file: Option<String>,
    /// Seconds between the per-rule statistics this node publishes on
    /// `$SYS/brokers/<node>/rules` and `$SYS/brokers/<node>/rules/<id>`
    /// (`MQTTD_RULES_SYS_INTERVAL`): counts, rates, last activity and last error, `QoS`
    /// 0 and never retained. `0` (the default) = off; otherwise 1..=3600. Hot-reloadable: a
    /// reload applies a new interval at once.
    pub sys_interval_secs: u64,
    /// The opt-in rule trace (`MQTTD_RULES_TRACE`, `1`/`0`): each evaluation's trigger
    /// (topic, client id, username, up to 1 KiB of payload) and rendered outputs, on
    /// `$SYS/brokers/<node>/trace/rules/<id>`. Off by default — it copies payloads onto
    /// `$SYS`, so a subscribe grant on a rule's trace topic is a read grant on everything
    /// its `FROM` matches. Hot-reloadable.
    pub trace: bool,
    /// Trace records per rule per second (`MQTTD_RULES_TRACE_RATE`, default 20,
    /// 1..=1000); `no_result` evaluations have a budget of their own. Hot-reloadable.
    pub trace_rate: u32,
    /// Admin certificate subjects that may write the rules file through the admin API
    /// (`MQTTD_RULES_ADMIN_WRITERS`, `;`-separated, same syntax as [`Admin::operators`]).
    /// A writer also needs the `operator` role. Empty (the default) = rules writes off.
    /// Needs the admin listener. Hot-reloadable.
    pub admin_writers: Vec<String>,
    /// EMQX's `jq` rule function (`MQTTD_RULES_JQ`, `1`/`0`;
    /// [ADR 0086](../../../docs/adr/0086-wasm-rule-functions.md)). Off by default: a
    /// rules file that calls `jq` then does not load. On, jq runs as compiled
    /// WebAssembly, which needs memory the process may map executable: under the
    /// shipped systemd unit also set `MemoryDenyWriteExecute=false`, or a rules file
    /// that calls `jq` fails to load and says so. Set it on every node of a cluster.
    /// Read at startup: a change needs a restart.
    pub jq: bool,
    /// Milliseconds `jq/2` may run (`MQTTD_RULES_JQ_DEFAULT_TIMEOUT_MS`, default
    /// 10000, as EMQX's `rule_engine.jq_function_default_timeout`); `jq/3` names its
    /// own. At most `rules.function_max_ms`. Read at startup.
    pub jq_default_timeout_ms: u64,
    /// The environment variables a jq program may read as `$ENV.NAME` or `env.NAME`
    /// (`MQTTD_RULES_JQ_ENV`, `,`-separated names). Empty (the default) = none: unlike
    /// EMQX, which shows jq the broker's whole environment, secrets included. A listed
    /// variable that is unset is absent. Read at startup.
    pub jq_env: Vec<String>,
    /// The environment variables a module declared in the rules file
    /// (`[functions.<name>]`, ADR 0086 D9) may be shown
    /// (`MQTTD_RULES_FUNCTIONS_ENV`, `,`-separated names). A table's `env` may name
    /// only these, so whoever writes rules cannot show a module the rest of the
    /// broker's environment. Empty (the default) = none. Read at startup.
    pub functions_env: Vec<String>,
    /// The most milliseconds any one call of a sandboxed rule function may take on
    /// this node (`MQTTD_RULES_FUNCTION_MAX_MS`, default 10000, 1..=600000;
    /// [ADR 0086](../../../docs/adr/0086-wasm-rule-functions.md)): `jq/2`, `jq/3`
    /// whatever its third argument says (it may come from a payload), and every
    /// function of a module the rules file declares. A call that reaches it fails its
    /// rule with a timeout. It bounds how long a call holds a thread and an instance's
    /// memory, not how many calls run at once. A rules file cannot raise it: a
    /// module's `timeout_ms` above it fails the load of the rules file, and with
    /// `rules.jq` on a `rules.jq_default_timeout_ms` above it is refused. Read at
    /// startup: a change needs a restart.
    pub function_max_ms: u64,
    /// The most bytes the state rules keep between messages may take on this node,
    /// across every namespace and every connection's dictionary
    /// (`MQTTD_RULES_STATE_MAX_BYTES`, default 268435456 = 256 MiB;
    /// [ADR 0085](../../../docs/adr/0085-rule-state-store.md)). Using state is the
    /// switch: a rules file that declares no `[state.<name>]` and calls no state function
    /// (`kv_store_*`, `proc_dict_*`, `kv_*`) holds none. A rules file cannot raise this
    /// ceiling; `0` switches rule state off, and a rules file that uses it then does not
    /// load. Read at startup: a change needs a restart.
    pub state_max_bytes: u64,
    /// The most `$events/state/expired` events this node raises a second
    /// (`MQTTD_RULES_STATE_EXPIRY_PER_SEC`, default 1000, 1..=100000;
    /// [ADR 0085](../../../docs/adr/0085-rule-state-store.md) D7), a tenth of a
    /// second's worth at a time. When more keys expire at once than that, their events
    /// are raised late, in order of expiry, and none is dropped: an expired key reads
    /// as absent at once and keeps its room until its event has been raised. It
    /// matters only while a rule selects the event. Read at startup: a change needs a
    /// restart.
    pub state_expiry_per_sec: u32,
}

impl Default for Rules {
    fn default() -> Self {
        Self {
            file: None,
            sys_interval_secs: 0,
            trace: false,
            trace_rate: 20,
            admin_writers: Vec::new(),
            jq: false,
            jq_default_timeout_ms: 10_000,
            jq_env: Vec::new(),
            functions_env: Vec::new(),
            function_max_ms: 10_000,
            state_max_bytes: 256 << 20,
            state_expiry_per_sec: 1000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Backup {
    /// Directory the export files are written to (`MQTTD_BACKUP_DIR`). Must NOT be inside
    /// `node.data_dir`: exports there grow the volume the disk watermark protects while
    /// being counted by nothing (the watcher stats only the four store files).
    pub dir: Option<String>,
    /// Seconds between scheduled exports (`MQTTD_BACKUP_EVERY`); `0` (the default) = no
    /// schedule. With a schedule, this is the RPO's cadence term.
    pub every_secs: u64,
    /// Export files kept per node id before the oldest is deleted (`MQTTD_BACKUP_KEEP`,
    /// default 7). Retention is per node so a directory shared by several nodes cannot
    /// have one node's rotation delete another's backups.
    pub keep: u32,
    /// A backup FILE or a DIRECTORY of them to import at startup (`MQTTD_RESTORE_FROM`).
    /// Only into a node whose data dir holds no store files yet — a restore never merges
    /// into a serving cluster.
    pub restore_from: Option<String>,
    /// Seconds the restore waits for the durable plane to become ready before giving up
    /// (`MQTTD_RESTORE_TIMEOUT`, default 300). A cluster restore must place sessions by
    /// the CONVERGED ring, so it waits for the mesh rather than importing into a
    /// single-member view. Also the most one retained value's import may wait for its
    /// durable commit: past it the restore fails, naming the topic, instead of hanging.
    pub restore_timeout_secs: u64,
    /// Import a set that is MISSING a cluster member's export, forfeiting that node's
    /// sessions (`MQTTD_RESTORE_PARTIAL_ACCEPT_DATA_LOSS`, default `false` = refuse).
    ///
    /// The default refuses, because a restore that silently drops a third of a cluster's
    /// sessions is the failure the coverage check exists to prevent. But the disaster this
    /// feature is for can take a node's data *and* its export together, and an
    /// all-or-nothing check then makes the SURVIVING nodes' backups unrestorable too — so
    /// there has to be a way to say "I know, restore the rest". The name states the
    /// consequence: data is lost. Every forfeited node and session id is named in the log,
    /// in `/statusz`, and in the on-disk `restored-from` stamp, permanently.
    pub restore_partial_accept_data_loss: bool,
}

impl Default for Backup {
    fn default() -> Self {
        Self {
            dir: None,
            every_secs: 0,
            keep: 7,
            restore_from: None,
            restore_timeout_secs: 300,
            restore_partial_accept_data_loss: false,
        }
    }
}

impl Default for Durable {
    fn default() -> Self {
        Self {
            enabled: true,
            lease_voters: 5,
            replicas: 2,
            store_max_bytes: None,
            min_replicas: MinReplicas::Majority,
            allow_ephemeral: false,
            allow_relaxed_publish: false,
            ownership_domain: OwnershipDomain::Members,
            write_elision_ms: 50,
        }
    }
}

/// The min-replicas write-floor posture (`durable.min_replicas`, issue #239): either an
/// absolute copy count or the derived majority-of-known-membership floor.
///
/// Spelled in TOML/env as an integer (`min_replicas = 2`) or the word `"majority"`
/// (the default). The two are not interchangeable: an integer is a promise the operator
/// makes about the topology, the word is a promise the *node* derives from the topology
/// it can actually witness — which is why the word, not a number, is the safe default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "MinReplicasRaw", into = "MinReplicasRaw")]
pub enum MinReplicas {
    /// An absolute floor on the replica-set SIZE an append replicates over: `n` members,
    /// whatever the topology says. `1` disables the refusal (single-copy acks are
    /// accepted); it can never exceed the replication factor.
    ///
    /// It bounds the set, not the acks: `ClusterLog`'s write quorum is `len/2 + 1`, so
    /// `Count(3)` over a 3-member set still commits once 2 of the 3 copies hold the
    /// record. For the derived floor below the two coincide at every satisfiable size
    /// (a set of 2 or 3 needs 2 acks and the floor is 2), which is why the default
    /// promise — no single-copy durable acks once the node knows it has peers — is
    /// exactly what the gate enforces.
    Count(u32),
    /// The derived floor: a majority of the members this node knows about, capped at the
    /// replication factor. Resolved per node at write time, not at parse time.
    Majority,
}

/// The wire shape of [`MinReplicas`]: TOML/JSON sees an integer or a string, and the
/// curated `TryFrom` below is the only door in — an unrecognised word is a loud error,
/// never a silent posture.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum MinReplicasRaw {
    Count(u32),
    Word(String),
}

impl TryFrom<MinReplicasRaw> for MinReplicas {
    type Error = String;

    fn try_from(raw: MinReplicasRaw) -> Result<Self, Self::Error> {
        match raw {
            MinReplicasRaw::Count(0) => {
                Err("durable.min_replicas must be >= 1 (1 = no floor) or \"majority\"".to_string())
            }
            MinReplicasRaw::Count(n) => Ok(Self::Count(n)),
            MinReplicasRaw::Word(w) if w.eq_ignore_ascii_case("majority") => Ok(Self::Majority),
            MinReplicasRaw::Word(w) => Err(format!(
                "durable.min_replicas must be an integer >= 1 or \"majority\", got {w:?}"
            )),
        }
    }
}

impl From<MinReplicas> for MinReplicasRaw {
    fn from(v: MinReplicas) -> Self {
        match v {
            MinReplicas::Count(n) => Self::Count(n),
            MinReplicas::Majority => Self::Word("majority".to_string()),
        }
    }
}

impl MinReplicas {
    /// Parse the env spelling (`MQTTD_MIN_REPLICAS`): `majority` (any case) or an
    /// integer >= 1. Anything else is an error — the same curated door as the file.
    pub fn parse(v: &str) -> Result<Self, String> {
        let v = v.trim();
        if v.eq_ignore_ascii_case("majority") {
            return Ok(Self::Majority);
        }
        let n: u32 = v
            .parse()
            .map_err(|_| format!("expected an integer >= 1 or \"majority\", got {v:?}"))?;
        if n == 0 {
            return Err("must be >= 1 (1 = no floor) or \"majority\"".to_string());
        }
        Ok(Self::Count(n))
    }
}

impl std::fmt::Display for MinReplicas {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Count(n) => write!(f, "{n}"),
            Self::Majority => f.write_str("majority"),
        }
    }
}

/// Resource-governance caps + quotas (ADR 0041). `None`/`0` generally means unbounded,
/// matching the env behaviour.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Limits {
    /// Global connection cap (`MQTTD_MAX_CONNECTIONS`).
    pub max_connections: Option<u64>,
    /// Per-source-IP connection cap (`MQTTD_MAX_CONNECTIONS_PER_IP`).
    pub max_connections_per_ip: Option<u64>,
    /// Largest accepted MQTT packet, bytes (`MQTTD_MAX_PACKET_SIZE`).
    pub max_packet_size: Option<u64>,
    /// Per-client publish-rate cap, msg/s (`MQTTD_MAX_PUBLISH_RATE`).
    pub max_publish_rate: Option<u64>,
    /// Per-client offline-queue depth (`MQTTD_MAX_QUEUED_MESSAGES`). Bounds **disk**
    /// (the durable per-session queue), not the in-memory flow-control backlog. On a data
    /// directory it also bounds what a slow persistent subscriber keeps past its backlog,
    /// since that stays in its log (0041-T19). The clustered durable store does not read
    /// it yet and holds a fixed 100,000 drop-oldest (0041-T20).
    pub max_queued_messages: Option<u64>,
    /// Messages one online subscriber's **in-memory flow-control backlog** may hold
    /// before drop-oldest evicts (`MQTTD_MAX_BACKLOG_MESSAGES`, issue #241). Default
    /// 10 000 — the former hard-coded `MAX_BACKLOG`. Range `1..=10_000_000`; **0 is
    /// refused**, because ADR 0012 requires this structure be bounded and there is
    /// deliberately no "unbounded" setting. Bounds RAM, per subscriber, per node — never
    /// disk. On the durable store or a data directory, a persistent session's messages
    /// past it stay in its log and are read back as it catches up (0041-T19): only a
    /// clean session, or by default any session on the in-memory store, drops its oldest
    /// (`backlog_overflow` chooses).
    pub max_backlog_messages: Option<u64>,
    /// Accounted bytes one online subscriber's in-memory flow-control backlog may hold
    /// before drop-oldest evicts (`MQTTD_MAX_BACKLOG_BYTES`, issue #241). Unset = **off**,
    /// which is exactly the pre-#241 behaviour; if set, at least 4096. Bounds RAM, per
    /// subscriber, per node — never disk.
    ///
    /// For a clean session, or by default any session on the in-memory store, the eviction
    /// sheds messages that were already acked, so a value below `max_packet_size` makes that
    /// shed routine rather than exceptional (startup warns). A persistent session on the
    /// durable store or a data directory reads back from its log instead (0041-T19,
    /// `backlog_overflow` chooses).
    /// `max_inflight_messages` is the loss-free lever.
    pub max_backlog_bytes: Option<u64>,
    /// What a persistent session's flow-control backlog does at `max_backlog_messages` or
    /// `max_backlog_bytes` (`MQTTD_BACKLOG_OVERFLOW`, ADR 0041 0041-T19): `drop-oldest`
    /// evicts its oldest message, already acknowledged to its publisher, and the log
    /// truncates it; `read-back` leaves what does not fit in the session's log and reads
    /// it back in order as the subscriber catches up, so the surplus counts against the
    /// store's queue cap instead (`max_queued_messages`; a fixed 100,000 on the clustered
    /// store until 0041-T20). Unset = `read-back` on the durable store and a data
    /// directory, `drop-oldest` on the in-memory store, where the log is RAM. A clean
    /// session has no log to read back from and always drops its oldest.
    pub backlog_overflow: Option<String>,
    /// Accounted bytes that may sit unwritten in one client's **outbound socket channel**
    /// before `QoS` 0 is shed (`MQTTD_MAX_OUTBOUND_BYTES`, issue #241). Unset = off; if
    /// set, at least 4096. The fixed 10 000-packet cap applies either way. Only the
    /// at-most-once class is shed — control packets and `QoS` 1/2 always flow. Bounds RAM.
    pub max_outbound_bytes: Option<u64>,
    /// A ceiling on the **effective outbound Receive Maximum**
    /// (`MQTTD_MAX_INFLIGHT_MESSAGES`, issue #241): the broker keeps at most
    /// `min(client Receive Maximum, this)` unacked `QoS` > 0 publishes per subscriber.
    /// Unset = the client's own value verbatim, i.e. 65 535 for every v3.1.1 client and
    /// any v5 client that sends no property. Range `1..=65_535`.
    ///
    /// A pure GATE: the surplus waits in the flow-control backlog, nothing is dropped —
    /// so this is the loss-free way to bound per-subscriber RAM. It costs throughput for
    /// a fast subscriber that legitimately keeps thousands in flight, and the deferred
    /// traffic lands in the backlog, so set it deliberately.
    ///
    /// Distinct from `receive_maximum`, which is the **inbound** grant the broker
    /// advertises to publishers.
    pub max_inflight_messages: Option<u16>,
    /// Keepalive periods a client may accept **no bytes** while the broker has bytes for
    /// it before the broker closes it (`MQTTD_WRITE_STALL_KEEPALIVES`, issue #1117).
    /// Default 2; at least 1. The connection keeps reading such a client meanwhile, so
    /// its PUBACKs and PINGREQs still count; this ends one that never reads again, which
    /// would otherwise pin every message in flight to it. Counted as
    /// `mqttd_connection_errors_total{reason="write-stall"}`.
    pub write_stall_keepalives: Option<u16>,
    /// The same bound, in seconds, for a client with keepalive 0, which has no period to
    /// multiply (`MQTTD_WRITE_STALL_TIMEOUT`, issue #1117). Default 120; at least 1.
    pub write_stall_timeout_secs: Option<u64>,
    /// Global retained-message cap (`MQTTD_MAX_RETAINED_MESSAGES`).
    pub max_retained_messages: Option<u64>,
    /// Global session cap (`MQTTD_MAX_SESSIONS`).
    pub max_sessions: Option<u64>,
    /// Per-client subscription cap (`MQTTD_MAX_SUBSCRIPTIONS_PER_CLIENT`).
    pub max_subscriptions_per_client: Option<u64>,
    /// MQTT 5 Receive Maximum granted to clients (`MQTTD_RECEIVE_MAXIMUM`).
    pub receive_maximum: Option<u16>,
    /// MQTT 5 Topic Alias Maximum granted to clients (`MQTTD_TOPIC_ALIAS_MAX`).
    pub topic_alias_max: Option<u16>,
    /// Offline-queue overflow policy (`MQTTD_QUEUE_OVERFLOW`): `drop-oldest` or `reject-newest`.
    pub queue_overflow: Option<String>,
    /// Process-memory high-water mark in bytes (`MQTTD_MEMORY_MAX_BYTES`, ADR 0041 T8).
    /// Above it the broker enters **brownout**: growth writes are refused while
    /// *subscriber* acks, reads, deletes, expiry and resumes continue. A **publisher's**
    /// `QoS` >= 1 ack is refused with the write it needed (v5 `0x97`, v3.1.1 no ack and a
    /// close), never granted for a message that was not stored. Unset = off.
    ///
    /// In a cluster the refusing node may be a PEER (an offline persistent subscriber's
    /// session usually lives on one); the refusal crosses the peer bus as a verdict, so
    /// the same answer reaches the publisher once every node on the message's path runs
    /// this release or newer. Mid-roll from an older build, a v5 publisher may still see
    /// the older withheld-ack close instead of `0x97`.
    ///
    /// A watermark, not a ceiling: nothing here can stop memory rising, so the container
    /// or cgroup limit remains the hard bound. What it buys is that pressure building
    /// over minutes degrades to read-mostly with a metric and a log line, instead of
    /// arriving as an OOM kill.
    pub memory_max_bytes: Option<u64>,
    /// Bytes of client publishes that may wait for the hub or for their answer at once,
    /// node-wide (`MQTTD_HUB_INGRESS_BYTES`, ADR 0082 T3), split evenly over the hub
    /// shards. Each publish holds credit for its topic, payload and a fixed per-command
    /// overhead from the moment it is read until its publisher is answered, or until the
    /// hub has dispatched it when nobody waits for an answer (ADR 0093 Amendment 2).
    /// Unset = 1/8 of [`Limits::memory_max_bytes`] when that is set, otherwise 256 MiB,
    /// and then at most about 56 MiB a hub shard: as many of the cheapest publishes as a
    /// shard's pending table holds before its eviction bound applies, so a full pool parks
    /// publishers at their sockets before that bound would drop an ack. A value set here
    /// is used as given. At least 4096. Restart-scoped.
    pub hub_ingress_bytes: Option<u64>,
    /// The most of [`Limits::hub_ingress_bytes`] one connection may hold
    /// (`MQTTD_CONN_INGRESS_BYTES`, ADR 0082 T3), so one hot publisher cannot take the
    /// whole pool. Default 1 MiB; at least 4096; clamped to the pool. Restart-scoped.
    pub conn_ingress_bytes: Option<u64>,
    /// What a client connection does with a `QoS` 0 publish when it has no ingress
    /// credit (`MQTTD_INGRESS_OVERLOAD`, ADR 0082 §2a): `pause` (default) stops reading
    /// its socket until credit frees, so TCP pushes back and nothing is lost;
    /// `shed-qos0` keeps reading and drops it, counted as
    /// `publish_dropped{reason="hub-ingress"}`. `QoS` 1 and 2 always pause. Restart-scoped.
    pub ingress_overload: Option<String>,
    /// How often BOTH watermark watchers sample their axis, seconds
    /// (`MQTTD_WATERMARK_POLL`, ADR 0041 T14). Default 10; a value outside `1..=300`
    /// is a startup error.
    ///
    /// This is the **detection-lag knob**, and it bounds the overshoot the watermark
    /// mechanism cannot prevent: `overshoot <= poll x peak growth rate` plus the one
    /// write already in flight. Within 10% of a mark the watchers re-check every
    /// `poll / 10` (floor 1 s), which is also how long a *cleared* brownout takes to
    /// lift — the publish outage above the mark outlives the pressure by at most that
    /// interval.
    ///
    /// One knob for both axes on purpose: a `/proc/self/status` read and four `stat`
    /// calls cost the same nothing, and no operator has a reason to sample disk and
    /// memory at different rates. Read at startup only — a reload reports the `limits`
    /// section as requires-restart (ADR 0041 §6).
    pub watermark_poll_secs: u64,
    /// Which release's default limits this node runs (`MQTTD_LIMITS_DEFAULTS`, ADR 0041
    /// 0041-T21a): `1.3` or `1.4`. Unset, the cluster decides: a cluster founded by
    /// 1.4.0 or later on an empty data directory runs the 1.4 defaults, an upgraded one
    /// keeps 1.3's, and a node that joins later takes its cluster's answer from the
    /// cluster id (`/statusz` shows it as `limits_defaults`). An explicit limit always
    /// wins over either column. Set, this node runs the named defaults; on a founder
    /// minting a new id it also decides what the id records, permanently. Only defaults the two
    /// releases disagree on are affected; in 1.4.0 the two columns are still equal, and
    /// later 0041-T21 stages give 1.4 its own disk, memory and backlog defaults. Renderers
    /// should set the environment variable: 1.3.0 refuses an unknown TOML key on rollback.
    /// Restart-scoped.
    pub defaults: Option<String>,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_connections: None,
            max_connections_per_ip: None,
            max_packet_size: None,
            max_publish_rate: None,
            max_queued_messages: None,
            max_backlog_messages: None,
            max_backlog_bytes: None,
            backlog_overflow: None,
            max_outbound_bytes: None,
            max_inflight_messages: None,
            write_stall_keepalives: None,
            write_stall_timeout_secs: None,
            max_retained_messages: None,
            max_sessions: None,
            max_subscriptions_per_client: None,
            receive_maximum: None,
            topic_alias_max: None,
            queue_overflow: None,
            memory_max_bytes: None,
            hub_ingress_bytes: None,
            conn_ingress_bytes: None,
            ingress_overload: None,
            watermark_poll_secs: 10,
            defaults: None,
        }
    }
}

/// Metrics export (ADR 0020).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Observability {
    /// OTLP/HTTP collector base URL (`MQTTD_OTLP_ENDPOINT`); enables OTLP push export.
    pub otlp_endpoint: Option<String>,
    /// OTLP push interval, seconds (`MQTTD_OTLP_INTERVAL`). Default 10.
    pub otlp_interval_secs: u64,
}

impl Default for Observability {
    fn default() -> Self {
        Self {
            otlp_endpoint: None,
            otlp_interval_secs: 10,
        }
    }
}

/// What to do with config keys this binary does not know (issue #230, ADR 0058 T4).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UnknownConfigKeys {
    /// Fail the load, listing every unknown key (the typo net; the default).
    #[default]
    Refuse,
    /// Boot anyway; the loader reports each ignored key for the caller to log
    /// loudly. For the window where a config written for a NEWER broker reaches an
    /// older binary — a rollback within a major (the ADR 0039 promise), or a
    /// mixed-version fleet sharing one rendered config. Typos are ignored too while
    /// this is set: the posture deliberately trades the typo net for rollback
    /// safety, which is why it is NOT the default and why the chart's
    /// `--check-config` gate (strict) still fails a pod before it serves.
    Warn,
}

/// Runtime behaviour: shutdown, readiness gating, config auto-reload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Runtime {
    /// Graceful-shutdown drain window, seconds (`MQTTD_SHUTDOWN_GRACE`, ADR 0019). Default 30;
    /// `0` drains immediately (no wait for in-flight connections).
    pub shutdown_grace_secs: u64,
    /// Smallest mesh size `/readyz` accepts (`MQTTD_READY_MIN_MEMBERS`). Default 1.
    pub ready_min_members: usize,
    /// Filesystem config-watch poll interval, seconds (`MQTTD_CONFIG_WATCH`, ADR 0033).
    /// `0`/unset = signal-only (SIGHUP), the default.
    pub config_watch_secs: u64,
    /// Unknown-config-key policy (`MQTTD_CONFIG_UNKNOWN_KEYS`, issue #230 /
    /// ADR 0058 T4): `refuse` (default — typos fail the load, all listed) or
    /// `warn` (boot anyway, ignored keys logged — the rollback / mixed-version
    /// posture). The env var wins over the file for THIS knob, since the file
    /// carrying an unknown-to-this-binary key is the very situation it governs.
    pub config_unknown_keys: UnknownConfigKeys,
}

impl Default for Runtime {
    fn default() -> Self {
        Self {
            shutdown_grace_secs: 30,
            ready_min_members: 1,
            config_watch_secs: 0,
            config_unknown_keys: UnknownConfigKeys::default(),
        }
    }
}

/// Parse `MQTTD_CONFIG_UNKNOWN_KEYS` (issue #230): `refuse` or `warn`.
fn parse_unknown_keys_policy(v: &str) -> Result<UnknownConfigKeys, ConfigError> {
    match v.to_ascii_lowercase().as_str() {
        "refuse" => Ok(UnknownConfigKeys::Refuse),
        "warn" => Ok(UnknownConfigKeys::Warn),
        other => Err(ConfigError::Invalid(format!(
            "MQTTD_CONFIG_UNKNOWN_KEYS must be \"refuse\" or \"warn\", got {other:?}"
        ))),
    }
}

/// Errors from parsing or validating configuration.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// The TOML did not parse, or carried an unknown/mistyped key.
    #[error("config parse error: {0}")]
    Parse(String),
    /// A combination of options is internally inconsistent or out of range.
    #[error("invalid configuration: {0}")]
    Invalid(String),
}

/// The cluster peer-frame body limit, mirrored from `mqtt_cluster::peer::MAX_FRAME`.
///
/// Duplicated rather than imported because `mqtt-config` does not depend on
/// `mqtt-cluster` and should not gain a peer-bus dependency to read one number.
/// `mqttd` sees both crates and asserts they are equal, so the copy cannot drift
/// silently — which is the only reason duplicating a protocol constant is
/// acceptable here.
pub const PEER_MAX_FRAME_BYTES: u64 = 16 * 1024 * 1024;

impl Config {
    /// Whether durability is **ephemeral** (#166): durable sessions are ON but no
    /// `data_dir` is set, so the consensus-backed replicated state lives only in memory.
    /// It survives a single node's loss (peers still hold it) but not a correlated restart
    /// of a quorum — acknowledged facts are then lost. The broker logs this loudly at
    /// startup; exposed as a predicate so the decision has one testable home rather than
    /// living only in a log-line condition.
    #[must_use]
    pub fn durability_is_ephemeral(&self) -> bool {
        self.durable.enabled && self.node.data_dir.is_none()
    }

    /// The issue #240 refusal, in one testable home shared by every gate: ephemeral
    /// durability ([`durability_is_ephemeral`](Self::durability_is_ephemeral)) without
    /// the explicit opt-in (`durable.allow_ephemeral`) is an invalid configuration.
    /// Called from [`validate`](Self::validate) — so startup, `--check-config`, and the
    /// reload acceptance gate all reject it by construction — and duplicated
    /// belt-and-braces in the broker's `runtime_precheck`, through this same helper so
    /// the message can never drift between gates.
    ///
    /// # Errors
    /// The refusal message, naming both remedies, when the config is ephemeral-durable
    /// without the opt-in.
    pub fn refuse_unopted_ephemeral_durability(&self) -> Result<(), String> {
        if self.durability_is_ephemeral() && !self.durable.allow_ephemeral {
            return Err(
                "EPHEMERAL durability REFUSED: durable sessions are ON (the default) but no \
                 data dir is set — the replicated state would live only in MEMORY, and a \
                 correlated restart of a quorum LOSES acknowledged messages. Either set \
                 MQTTD_DATA_DIR ([node] data_dir) and mount a volume for real durability, or \
                 opt into ephemeral operation for development/tests with \
                 MQTTD_ALLOW_EPHEMERAL_DURABILITY=1 ([durable] allow_ephemeral = true). \
                 (MQTTD_DURABLE_SESSIONS=0 — the lightweight in-memory store — needs no \
                 opt-in.)"
                    .to_string(),
            );
        }
        Ok(())
    }

    /// Parse a strict TOML document into a `Config` and [`validate`](Self::validate) it.
    /// Unknown keys, type mismatches, and out-of-range values all fail here with a located
    /// message — nothing is silently ignored.
    ///
    /// # Errors
    /// [`ConfigError::Parse`] on a TOML/shape error, [`ConfigError::Invalid`] on a semantic one.
    pub fn from_toml(s: &str) -> Result<Self, ConfigError> {
        let cfg = Self::parse_toml(s, None)?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Parse TOML with the unknown-key policy applied (issue #230, ADR 0058 T4).
    ///
    /// One tolerant pass collects the path of EVERY key the schema does not know;
    /// the policy — `env_policy` if given (the `MQTTD_CONFIG_UNKNOWN_KEYS` layer,
    /// which must beat a file that may itself be unreadable-strictly), else the
    /// file's own `runtime.config_unknown_keys`, else `refuse` — then decides:
    /// `refuse` fails listing all of them (the typo net, now with the complete
    /// list instead of first-error), `warn` returns the config with
    /// [`Config::ignored_keys`] filled for the caller to log. Type mismatches and
    /// malformed TOML always fail regardless of policy.
    fn parse_toml(s: &str, env_policy: Option<UnknownConfigKeys>) -> Result<Self, ConfigError> {
        let mut unknown: Vec<String> = Vec::new();
        // toml 1.x: constructing the deserializer parses the document, so the
        // syntax-error case surfaces here rather than inside serde_ignored.
        let de = toml::de::Deserializer::parse(s).map_err(|e| ConfigError::Parse(e.to_string()))?;
        let mut cfg: Config = serde_ignored::deserialize(de, |path| {
            unknown.push(path.to_string());
        })
        .map_err(|e| ConfigError::Parse(e.to_string()))?;
        if unknown.is_empty() {
            return Ok(cfg);
        }
        // A rule written straight into the config (`[rules.<id>]` beside `[rules]`)
        // is the natural mistake: the two share a name. Say where rules go — but only
        // for a table: `[rules] trace_rat = 5` is a typo of a `[rules]` key, not a rule.
        let rules_hint = if unknown.iter().any(|k| is_rule_table(s, k)) {
            ". Rules are not written in this file: put the [rules.<id>] tables in a \
             rules file of their own and point [rules] file (MQTTD_RULES_FILE) at it \
             (docs/RULES.md)"
        } else {
            ""
        };
        match env_policy.unwrap_or(cfg.runtime.config_unknown_keys) {
            UnknownConfigKeys::Refuse => Err(ConfigError::Parse(format!(
                "unknown config key(s): {} — a typo, or a config written for a NEWER \
                 broker version; set runtime.config_unknown_keys = \"warn\" (or \
                 MQTTD_CONFIG_UNKNOWN_KEYS=warn) to boot anyway during a rollback or \
                 mixed-version window, ignored keys logged (ADR 0058 T4){rules_hint}",
                unknown.join(", ")
            ))),
            UnknownConfigKeys::Warn => {
                cfg.ignored_keys = unknown;
                Ok(cfg)
            }
        }
    }

    /// Load the layered configuration in ADR 0046 precedence order:
    /// **defaults → the TOML file at `path` (if any) → `MQTTD_*` environment overlay**,
    /// then [`validate`](Self::validate). (CLI flags, the highest layer, are applied by the
    /// caller after this returns.) Env wins over the file, which wins over defaults.
    ///
    /// # Errors
    /// [`ConfigError::Parse`] if the file is unreadable or malformed; [`ConfigError::Invalid`]
    /// if an env value is unparseable or the result fails validation.
    pub fn load(path: Option<&std::path::Path>) -> Result<Self, ConfigError> {
        let cfg = Self::load_unvalidated(path)?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// [`load`](Self::load) without its validation: what the file and the environment
    /// say, whether or not a broker could start with it. For a command that needs one
    /// section and is not about the rest — `mqttd --rule-test` reads `[rules]` to know
    /// whether `jq` is switched on, and must not refuse a statement because the
    /// listeners are not configured.
    ///
    /// # Errors
    /// As [`load`](Self::load), except for what validation refuses.
    pub fn load_unvalidated(path: Option<&std::path::Path>) -> Result<Self, ConfigError> {
        // The unknown-key policy from the ENV layer is peeked before the file
        // parse: env beats file everywhere else, and for THIS knob the file may be
        // exactly the thing that cannot be read strictly (issue #230).
        let env_policy = match std::env::var("MQTTD_CONFIG_UNKNOWN_KEYS")
            .ok()
            .filter(|v| !v.is_empty())
        {
            None => None,
            Some(v) => Some(parse_unknown_keys_policy(&v)?),
        };
        let mut cfg = match path {
            Some(p) => {
                let s = std::fs::read_to_string(p)
                    .map_err(|e| ConfigError::Parse(format!("reading {}: {e}", p.display())))?;
                Config::parse_toml(&s, env_policy)?
            }
            None => Config::default(),
        };
        cfg.overlay_env()?;
        Ok(cfg)
    }

    /// Overlay the process's `MQTTD_*` environment onto this config (env is the higher layer).
    ///
    /// # Errors
    /// [`ConfigError::Invalid`] if a numeric env var holds an unparseable value.
    pub fn overlay_env(&mut self) -> Result<(), ConfigError> {
        self.overlay_from(|k| std::env::var(k).ok().filter(|v| !v.is_empty()))
    }

    /// Overlay from an arbitrary getter (each key → its non-empty value, or `None`). This is
    /// the single place `MQTTD_*` ↔ typed-field conversions live — including the *per-var*
    /// boolean conventions (`MQTTD_ALLOW_ANONYMOUS`: any value = on; `MQTTD_DURABLE_SESSIONS`:
    /// `0/false/off/no` = off) that make a naive string flatten unsafe. Injectable so the
    /// mapping is unit-testable without touching the process environment.
    ///
    /// # Errors
    /// [`ConfigError::Invalid`] if a numeric var holds an unparseable value.
    // One linear field-by-field mapping (the single source of env↔typed truth); splitting it
    // would only scatter the surface it enumerates.
    #[allow(clippy::too_many_lines)]
    pub fn overlay_from<F>(&mut self, get: F) -> Result<(), ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        /// Parse a numeric env var or fail with a located error.
        fn num<T: std::str::FromStr>(key: &str, v: &str) -> Result<T, ConfigError>
        where
            T::Err: std::fmt::Display,
        {
            v.parse::<T>()
                .map_err(|e| ConfigError::Invalid(format!("{key}: invalid value {v:?}: {e}")))
        }
        // An explicit on/off for a security toggle: anything else is an error, never a
        // guess in either direction.
        fn on_off(key: &str, v: &str) -> Result<bool, ConfigError> {
            match v.to_ascii_lowercase().as_str() {
                "1" | "true" | "on" | "yes" => Ok(true),
                "0" | "false" | "off" | "no" => Ok(false),
                _ => Err(ConfigError::Invalid(format!(
                    "{key}: invalid value {v:?}: expected 1/true/on/yes or 0/false/off/no"
                ))),
            }
        }
        // Certificate subjects contain commas (`CN=a,O=b`), so subject lists split on `;`.
        fn subject_list(v: &str) -> Vec<String> {
            v.split(';')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
                .collect()
        }
        fn list(v: &str) -> Vec<String> {
            v.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
                .collect()
        }
        // Convenience: run `f` with the value if the key is set.
        macro_rules! on {
            ($key:literal, $v:ident, $body:block) => {
                if let Some($v) = get($key) {
                    $body
                }
            };
        }

        // -- node --
        on!("MQTTD_NODE_ID", v, {
            self.node.id = v;
        });
        on!("MQTTD_DATA_DIR", v, {
            self.node.data_dir = Some(v);
        });
        on!("MQTTD_FAILURE_DOMAIN", v, {
            self.node.failure_domain = Some(v);
        });
        // ADR 0092 D1: where the hub loop runs. An explicit on/off: a loop placed by a
        // misread value is a capacity surprise, not a safe default.
        on!("MQTTD_HUB_THREAD", v, {
            self.node.hub_thread = on_off("MQTTD_HUB_THREAD", &v)?;
        });
        on!("MQTTD_HUB_CORE", v, {
            self.node.hub_core = Some(num("MQTTD_HUB_CORE", &v)?);
        });
        // ADR 0092 T5: the node's data shards (the prototype); 1 is the one loop.
        on!("MQTTD_HUB_SHARDS", v, {
            self.node.hub_shards = num("MQTTD_HUB_SHARDS", &v)?;
        });
        // ADR 0093 D4: the hand-off's wake, "local" or "remote" (checked at startup).
        on!("MQTTD_HUB_HANDOFF_WAKE", v, {
            self.node.hub_handoff_wake = v.trim().to_ascii_lowercase();
        });
        // ADR 0093 D3: the per-pair hand-off credit; 0 removes the cap.
        on!("MQTTD_HUB_HANDOFF_INFLIGHT", v, {
            self.node.hub_handoff_inflight = num("MQTTD_HUB_HANDOFF_INFLIGHT", &v)?;
        });
        // ADR 0093 Amendment 3: the queue depth from which a loop yields less often; 0
        // turns the rule off.
        on!("MQTTD_HUB_YIELD_DEEP", v, {
            self.node.hub_yield_deep = num("MQTTD_HUB_YIELD_DEEP", &v)?;
        });
        on!("MQTTD_FAILURE_DOMAINS", v, {
            let mut m = BTreeMap::new();
            for pair in v.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let (k, d) = pair.split_once('=').ok_or_else(|| {
                    ConfigError::Invalid(format!(
                        "MQTTD_FAILURE_DOMAINS entry {pair:?} is not node-id=domain"
                    ))
                })?;
                m.insert(k.trim().to_string(), d.trim().to_string());
            }
            self.node.failure_domains = m;
        });

        // -- listeners --
        on!("MQTTD_TLS_BIND", v, {
            self.listeners.tls_bind = Some(v);
        });
        on!("MQTTD_PLAINTEXT_BIND", v, {
            self.listeners.plaintext_bind = Some(v);
        });
        on!("MQTTD_WS_BIND", v, {
            self.listeners.ws_bind = Some(v);
        });
        on!("MQTTD_WSS_BIND", v, {
            self.listeners.wss_bind = Some(v);
        });
        on!("MQTTD_QUIC_BIND", v, {
            self.listeners.quic_bind = Some(v);
        });
        on!("MQTTD_TLS_ALLOW_ANONYMOUS", v, {
            self.listeners.tls_allow_anonymous = Some(on_off("MQTTD_TLS_ALLOW_ANONYMOUS", &v)?);
        });
        on!("MQTTD_PLAINTEXT_ALLOW_ANONYMOUS", v, {
            self.listeners.plaintext_allow_anonymous =
                Some(on_off("MQTTD_PLAINTEXT_ALLOW_ANONYMOUS", &v)?);
        });
        on!("MQTTD_WS_ALLOW_ANONYMOUS", v, {
            self.listeners.ws_allow_anonymous = Some(on_off("MQTTD_WS_ALLOW_ANONYMOUS", &v)?);
        });
        on!("MQTTD_WSS_ALLOW_ANONYMOUS", v, {
            self.listeners.wss_allow_anonymous = Some(on_off("MQTTD_WSS_ALLOW_ANONYMOUS", &v)?);
        });
        on!("MQTTD_QUIC_ALLOW_ANONYMOUS", v, {
            self.listeners.quic_allow_anonymous = Some(on_off("MQTTD_QUIC_ALLOW_ANONYMOUS", &v)?);
        });
        on!("MQTTD_HEALTH_BIND", v, {
            self.listeners.health_bind = Some(v);
        });
        on!("MQTTD_METRICS_BIND", v, {
            self.listeners.metrics_bind = Some(v);
        });

        // -- tls --
        on!("MQTTD_TLS_CERT", v, {
            self.tls.cert = Some(v);
        });
        on!("MQTTD_TLS_KEY", v, {
            self.tls.key = Some(v);
        });
        on!("MQTTD_TLS_CLIENT_CA", v, {
            self.tls.client_ca = Some(v);
        });
        on!("MQTTD_TLS_CRL", v, {
            self.tls.crl = Some(v);
        });
        on!("MQTTD_TLS_SESSION_CACHE", v, {
            self.tls.session_cache = v.parse().ok();
        });
        if get("MQTTD_TLS_ALLOW_TLS12").is_some() {
            self.tls.allow_tls12 = true;
        }
        if get("MQTTD_TLS_ALLOW_UNSAFE_TLS12_FEATURES").is_some() {
            self.tls.allow_unsafe_tls12_features = true;
        }
        on!("MQTTD_TLS_EXPIRY_WARN_PERMILLE", v, {
            self.tls.expiry_warn_permille = num("MQTTD_TLS_EXPIRY_WARN_PERMILLE", &v)?;
        });
        on!("MQTTD_TLS_END_SESSIONS_AT_CERT_EXPIRY", v, {
            self.tls.end_sessions_at_cert_expiry =
                on_off("MQTTD_TLS_END_SESSIONS_AT_CERT_EXPIRY", &v)?;
        });

        // -- security -- (MQTTD_ALLOW_ANONYMOUS: presence = on; require_client_cert is derived,
        // has no env var by design)
        if get("MQTTD_ALLOW_ANONYMOUS").is_some() {
            self.security.allow_anonymous = true;
        }
        on!("MQTTD_MTLS_IDENTITY_SOURCE", v, {
            self.security.mtls_identity_source = Some(v);
        });
        on!("MQTTD_PASSWORD_FILE", v, {
            self.security.password_file = Some(v);
        });
        on!("MQTTD_REQUIRE_PASSWORD_WITH_CERTIFICATE", v, {
            self.security.require_password_with_certificate = !matches!(
                v.to_ascii_lowercase().as_str(),
                "0" | "false" | "off" | "no"
            );
        });
        on!("MQTTD_ACL_FILE", v, {
            self.security.acl_file = Some(v);
        });
        on!("MQTTD_JWT_HS256_SECRET_FILE", v, {
            self.security.jwt.hs256_secret_file = Some(v);
        });
        on!("MQTTD_JWT_RS256_PEM", v, {
            self.security.jwt.rs256_pem_file = Some(v);
        });
        on!("MQTTD_JWT_ISSUER", v, {
            self.security.jwt.issuer = Some(v);
        });
        on!("MQTTD_JWT_AUDIENCE", v, {
            self.security.jwt.audience = Some(v);
        });
        on!("MQTTD_OIDC_ISSUER", v, {
            self.security.oidc.issuer = Some(v);
        });
        on!("MQTTD_OIDC_AUDIENCE", v, {
            self.security.oidc.audience = Some(v);
        });
        on!("MQTTD_OIDC_JWKS_REFRESH", v, {
            self.security.oidc.jwks_refresh_secs = Some(num("MQTTD_OIDC_JWKS_REFRESH", &v)?);
        });
        on!("MQTTD_OIDC_MAX_STALE", v, {
            self.security.oidc.max_stale_secs = Some(num("MQTTD_OIDC_MAX_STALE", &v)?);
        });
        on!("MQTTD_OIDC_ALLOW_HTTP", _v, {
            // Presence = on, matching MQTTD_ALLOW_ANONYMOUS's convention for
            // loudly-insecure toggles.
            self.security.oidc.allow_http = true;
        });
        on!("MQTTD_OIDC_GROUPS_CLAIM", v, {
            self.security.oidc.groups_claim = Some(v);
        });
        on!("MQTTD_OIDC_REQUIRE_AT_JWT", v, {
            self.security.oidc.require_at_jwt = on_off("MQTTD_OIDC_REQUIRE_AT_JWT", &v)?;
        });
        on!("MQTTD_AUTH_TIMEOUT", v, {
            self.security.auth_timeout_secs = Some(num("MQTTD_AUTH_TIMEOUT", &v)?);
        });
        on!("MQTTD_AUTH_PENALTY_THRESHOLD", v, {
            self.security.auth_penalty.threshold = Some(num("MQTTD_AUTH_PENALTY_THRESHOLD", &v)?);
        });
        on!("MQTTD_AUTH_PENALTY_DECAY_SECS", v, {
            self.security.auth_penalty.decay_secs = Some(num("MQTTD_AUTH_PENALTY_DECAY_SECS", &v)?);
        });

        // -- cluster --
        on!("MQTTD_PEER_BIND", v, {
            self.cluster.peer_bind = Some(v);
        });
        on!("MQTTD_PEER_ADVERTISE", v, {
            self.cluster.peer_advertise = Some(v);
        });
        on!("MQTTD_PEERS", v, {
            self.cluster.peers = list(&v);
        });
        on!("MQTTD_PEER_TLS_CA", v, {
            self.cluster.peer_tls.ca = Some(v);
        });
        on!("MQTTD_PEER_TLS_CERT", v, {
            self.cluster.peer_tls.cert = Some(v);
        });
        on!("MQTTD_PEER_TLS_KEY", v, {
            self.cluster.peer_tls.key = Some(v);
        });
        on!("MQTTD_PEER_TLS_CRL", v, {
            self.cluster.peer_tls.crl = Some(v);
        });
        on!("MQTTD_SWIM_BIND", v, {
            self.cluster.swim.bind = Some(v);
        });
        on!("MQTTD_SWIM_ADVERTISE", v, {
            self.cluster.swim.advertise = Some(v);
        });
        on!("MQTTD_SWIM_SEEDS", v, {
            self.cluster.swim.seeds = list(&v);
        });
        on!("MQTTD_SWIM_KEY", v, {
            self.cluster.swim.key = Some(v);
        });
        on!("MQTTD_SWIM_KEY_FILE", v, {
            self.cluster.swim.key_file = Some(v);
        });
        on!("MQTTD_SWIM_KEY_ACCEPT", v, {
            self.cluster.swim.key_accept = list(&v);
        });
        on!("MQTTD_REFOUND_GUARD", v, {
            self.cluster.refound_guard = !matches!(
                v.to_ascii_lowercase().as_str(),
                "0" | "false" | "off" | "no"
            );
        });
        on!("MQTTD_SWIM_SIGNED", v, {
            self.cluster.swim.signed = Some(v);
        });
        on!("MQTTD_SWIM_REPLAY", v, {
            self.cluster.swim.replay = Some(v);
        });

        // -- durable -- (MQTTD_DURABLE_SESSIONS: 0/false/off/no = off, else on)
        on!("MQTTD_DURABLE_SESSIONS", v, {
            self.durable.enabled = !matches!(
                v.to_ascii_lowercase().as_str(),
                "0" | "false" | "off" | "no"
            );
        });
        on!("MQTTD_LEASE_VOTERS", v, {
            self.durable.lease_voters = num("MQTTD_LEASE_VOTERS", &v)?;
        });
        on!("MQTTD_REPLICAS", v, {
            self.durable.replicas = num("MQTTD_REPLICAS", &v)?;
        });
        on!("MQTTD_STORE_MAX_BYTES", v, {
            self.durable.store_max_bytes = Some(num("MQTTD_STORE_MAX_BYTES", &v)?);
        });
        on!("MQTTD_DURABLE_WRITE_ELISION_MS", v, {
            self.durable.write_elision_ms = num("MQTTD_DURABLE_WRITE_ELISION_MS", &v)?;
        });
        on!("MQTTD_MIN_REPLICAS", v, {
            self.durable.min_replicas = MinReplicas::parse(&v)
                .map_err(|e| ConfigError::Invalid(format!("MQTTD_MIN_REPLICAS: {e}")))?;
        });
        // Presence = on, matching MQTTD_ALLOW_ANONYMOUS / MQTTD_OIDC_ALLOW_HTTP: a
        // loudly-dangerous opt-in should not hinge on parsing "false" (issue #240).
        if get("MQTTD_ALLOW_EPHEMERAL_DURABILITY").is_some() {
            self.durable.allow_ephemeral = true;
        }
        // Same presence-=-on rule (ADR 0072): weakening ack semantics, even
        // publisher-requested, must not hinge on parsing "false".
        if get("MQTTD_ALLOW_RELAXED_PUBLISH").is_some() {
            self.durable.allow_relaxed_publish = true;
        }
        // Default ON since #508, so this must be able to express OFF — a
        // presence-only flag could no longer turn it off at all. Same falsey set
        // as MQTTD_REFOUND_GUARD and MQTTD_DURABLE_SESSIONS, the other
        // default-on switches.
        on!("MQTTD_SHARED_PREFER_LOCAL", v, {
            self.cluster.shared_prefer_local = !matches!(
                v.to_ascii_lowercase().as_str(),
                "0" | "false" | "off" | "no"
            );
        });
        // The first FRACTION on the MQTTD_* surface. Parsed as 0.0..=1.0 because that
        // is what an operator writes, stored as per mille because that is what the hub
        // can compare without a float on the selection hot path (issue #613 item 3.4).
        //
        // Out of range is REFUSED, not clamped, and for one reason: this knob moves
        // where messages go. An operator who writes "50" meaning 50% would silently get
        // 5% of the locality they asked for, and a clamped 5.0 would be indistinguishable
        // in the logs from a correct 1.0 — the same argument MQTTD_OWNERSHIP_DOMAIN and
        // the byte caps already make by refusing rather than defaulting. NaN and inf fall
        // out of the range test rather than needing their own arm.
        on!("MQTTD_SHARED_LOCAL_BIAS", v, {
            let f: f64 = num("MQTTD_SHARED_LOCAL_BIAS", &v)?;
            if !(0.0..=1.0).contains(&f) {
                return Err(ConfigError::Invalid(format!(
                    "MQTTD_SHARED_LOCAL_BIAS must be a fraction in 0.0..=1.0, got {v:?} \
                     (1.0 = prefer a local $share member whenever one is online, \
                     0.0 = plain global round-robin over every online member)"
                )));
            }
            // In 0.0..=1.0 by the guard above, so the product is in 0.0..=1000.0 and the
            // cast is exact after rounding; the fraction is quantised to per mille.
            #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            let permille = (f * 1000.0).round() as u16;
            self.cluster.shared_local_bias_permille = permille;
        });
        on!("MQTTD_OWNERSHIP_DOMAIN", v, {
            self.durable.ownership_domain = match v.as_str() {
                "members" => OwnershipDomain::Members,
                "voters" => OwnershipDomain::Voters,
                other => {
                    return Err(ConfigError::Invalid(format!(
                        "MQTTD_OWNERSHIP_DOMAIN must be 'members' or 'voters', got {other:?}"
                    )))
                }
            };
        });

        // -- limits --
        on!("MQTTD_MAX_CONNECTIONS", v, {
            self.limits.max_connections = Some(num("MQTTD_MAX_CONNECTIONS", &v)?);
        });
        on!("MQTTD_MAX_CONNECTIONS_PER_IP", v, {
            self.limits.max_connections_per_ip = Some(num("MQTTD_MAX_CONNECTIONS_PER_IP", &v)?);
        });
        on!("MQTTD_MAX_PACKET_SIZE", v, {
            self.limits.max_packet_size = Some(num("MQTTD_MAX_PACKET_SIZE", &v)?);
        });
        on!("MQTTD_MAX_PUBLISH_RATE", v, {
            self.limits.max_publish_rate = Some(num("MQTTD_MAX_PUBLISH_RATE", &v)?);
        });
        on!("MQTTD_MAX_QUEUED_MESSAGES", v, {
            self.limits.max_queued_messages = Some(num("MQTTD_MAX_QUEUED_MESSAGES", &v)?);
        });
        on!("MQTTD_MAX_BACKLOG_MESSAGES", v, {
            self.limits.max_backlog_messages = Some(num("MQTTD_MAX_BACKLOG_MESSAGES", &v)?);
        });
        on!("MQTTD_MAX_BACKLOG_BYTES", v, {
            self.limits.max_backlog_bytes = Some(num("MQTTD_MAX_BACKLOG_BYTES", &v)?);
        });
        on!("MQTTD_BACKLOG_OVERFLOW", v, {
            self.limits.backlog_overflow = Some(v);
        });
        on!("MQTTD_MAX_OUTBOUND_BYTES", v, {
            self.limits.max_outbound_bytes = Some(num("MQTTD_MAX_OUTBOUND_BYTES", &v)?);
        });
        on!("MQTTD_MAX_INFLIGHT_MESSAGES", v, {
            self.limits.max_inflight_messages = Some(num("MQTTD_MAX_INFLIGHT_MESSAGES", &v)?);
        });
        on!("MQTTD_WRITE_STALL_KEEPALIVES", v, {
            self.limits.write_stall_keepalives = Some(num("MQTTD_WRITE_STALL_KEEPALIVES", &v)?);
        });
        on!("MQTTD_WRITE_STALL_TIMEOUT", v, {
            self.limits.write_stall_timeout_secs = Some(num("MQTTD_WRITE_STALL_TIMEOUT", &v)?);
        });
        on!("MQTTD_MAX_RETAINED_MESSAGES", v, {
            self.limits.max_retained_messages = Some(num("MQTTD_MAX_RETAINED_MESSAGES", &v)?);
        });
        on!("MQTTD_HTTP_AUTH_URL", v, {
            self.security.http_auth.url = Some(v);
        });
        on!("MQTTD_HTTP_AUTH_TIMEOUT", v, {
            self.security.http_auth.timeout_secs = Some(num("MQTTD_HTTP_AUTH_TIMEOUT", &v)?);
        });
        on!("MQTTD_HTTP_AUTH_CACHE_SECS", v, {
            self.security.http_auth.cache_secs = Some(num("MQTTD_HTTP_AUTH_CACHE_SECS", &v)?);
        });
        on!("MQTTD_HTTP_AUTH_CACHE_MAX", v, {
            self.security.http_auth.cache_max = Some(num("MQTTD_HTTP_AUTH_CACHE_MAX", &v)?);
        });
        on!("MQTTD_HTTP_AUTH_ALLOW_HTTP", _v, {
            // Presence = on, matching MQTTD_OIDC_ALLOW_HTTP and MQTTD_ALLOW_ANONYMOUS:
            // a loudly-insecure toggle should not hinge on parsing "false".
            self.security.http_auth.allow_http = true;
        });
        on!("MQTTD_MEMORY_MAX_BYTES", v, {
            self.limits.memory_max_bytes = Some(num("MQTTD_MEMORY_MAX_BYTES", &v)?);
        });
        on!("MQTTD_HUB_INGRESS_BYTES", v, {
            self.limits.hub_ingress_bytes = Some(num("MQTTD_HUB_INGRESS_BYTES", &v)?);
        });
        on!("MQTTD_CONN_INGRESS_BYTES", v, {
            self.limits.conn_ingress_bytes = Some(num("MQTTD_CONN_INGRESS_BYTES", &v)?);
        });
        on!("MQTTD_INGRESS_OVERLOAD", v, {
            self.limits.ingress_overload = Some(v);
        });
        on!("MQTTD_WATERMARK_POLL", v, {
            self.limits.watermark_poll_secs = num("MQTTD_WATERMARK_POLL", &v)?;
        });
        on!("MQTTD_LIMITS_DEFAULTS", v, {
            self.limits.defaults = Some(v);
        });
        on!("MQTTD_MAX_SESSIONS", v, {
            self.limits.max_sessions = Some(num("MQTTD_MAX_SESSIONS", &v)?);
        });
        on!("MQTTD_MAX_SUBSCRIPTIONS_PER_CLIENT", v, {
            self.limits.max_subscriptions_per_client =
                Some(num("MQTTD_MAX_SUBSCRIPTIONS_PER_CLIENT", &v)?);
        });
        on!("MQTTD_RECEIVE_MAXIMUM", v, {
            self.limits.receive_maximum = Some(num("MQTTD_RECEIVE_MAXIMUM", &v)?);
        });
        on!("MQTTD_TOPIC_ALIAS_MAX", v, {
            self.limits.topic_alias_max = Some(num("MQTTD_TOPIC_ALIAS_MAX", &v)?);
        });
        on!("MQTTD_QUEUE_OVERFLOW", v, {
            self.limits.queue_overflow = Some(v);
        });

        // -- observability --
        on!("MQTTD_OTLP_ENDPOINT", v, {
            self.observability.otlp_endpoint = Some(v);
        });
        on!("MQTTD_OTLP_INTERVAL", v, {
            self.observability.otlp_interval_secs = num("MQTTD_OTLP_INTERVAL", &v)?;
        });

        // -- runtime --
        on!("MQTTD_SHUTDOWN_GRACE", v, {
            self.runtime.shutdown_grace_secs = num("MQTTD_SHUTDOWN_GRACE", &v)?;
        });
        on!("MQTTD_READY_MIN_MEMBERS", v, {
            self.runtime.ready_min_members = num("MQTTD_READY_MIN_MEMBERS", &v)?;
        });
        on!("MQTTD_CONFIG_UNKNOWN_KEYS", v, {
            self.runtime.config_unknown_keys = parse_unknown_keys_policy(&v)?;
        });
        on!("MQTTD_CONFIG_WATCH", v, {
            self.runtime.config_watch_secs = num("MQTTD_CONFIG_WATCH", &v)?;
        });

        // -- backup (ADR 0062) --
        on!("MQTTD_AUDIT_SYSLOG", v, {
            self.audit.syslog = Some(v);
        });
        // -- rule engine (ADR 0083) --
        on!("MQTTD_RULES_FILE", v, {
            self.rules.file = Some(v);
        });
        // -- watching and editing rules live (ADR 0084) --
        on!("MQTTD_RULES_SYS_INTERVAL", v, {
            self.rules.sys_interval_secs = num("MQTTD_RULES_SYS_INTERVAL", &v)?;
        });
        on!("MQTTD_RULES_TRACE", v, {
            self.rules.trace = on_off("MQTTD_RULES_TRACE", &v)?;
        });
        on!("MQTTD_RULES_TRACE_RATE", v, {
            self.rules.trace_rate = num("MQTTD_RULES_TRACE_RATE", &v)?;
        });
        on!("MQTTD_RULES_ADMIN_WRITERS", v, {
            self.rules.admin_writers = subject_list(&v);
        });
        // -- the jq rule function (ADR 0086) --
        on!("MQTTD_RULES_JQ", v, {
            self.rules.jq = on_off("MQTTD_RULES_JQ", &v)?;
        });
        on!("MQTTD_RULES_JQ_DEFAULT_TIMEOUT_MS", v, {
            self.rules.jq_default_timeout_ms = num("MQTTD_RULES_JQ_DEFAULT_TIMEOUT_MS", &v)?;
        });
        on!("MQTTD_RULES_JQ_ENV", v, {
            self.rules.jq_env = list(&v);
        });
        on!("MQTTD_RULES_FUNCTIONS_ENV", v, {
            self.rules.functions_env = list(&v);
        });
        on!("MQTTD_RULES_FUNCTION_MAX_MS", v, {
            self.rules.function_max_ms = num("MQTTD_RULES_FUNCTION_MAX_MS", &v)?;
        });
        // -- rule state (ADR 0085) --
        on!("MQTTD_RULES_STATE_MAX_BYTES", v, {
            self.rules.state_max_bytes = num("MQTTD_RULES_STATE_MAX_BYTES", &v)?;
        });
        on!("MQTTD_RULES_STATE_EXPIRY_PER_SEC", v, {
            self.rules.state_expiry_per_sec = num("MQTTD_RULES_STATE_EXPIRY_PER_SEC", &v)?;
        });
        // -- admin API (ADR 0081) --
        on!("MQTTD_ADMIN_BIND", v, {
            self.admin.bind = Some(v);
        });
        on!("MQTTD_ADMIN_CERT", v, {
            self.admin.cert = Some(v);
        });
        on!("MQTTD_ADMIN_KEY", v, {
            self.admin.key = Some(v);
        });
        on!("MQTTD_ADMIN_CLIENT_CA", v, {
            self.admin.client_ca = Some(v);
        });
        on!("MQTTD_ADMIN_VIEWERS", v, {
            self.admin.viewers = subject_list(&v);
        });
        on!("MQTTD_ADMIN_OPERATORS", v, {
            self.admin.operators = subject_list(&v);
        });
        on!("MQTTD_ADMIN_PEER_PORT", v, {
            self.admin.peer_port = Some(num("MQTTD_ADMIN_PEER_PORT", &v)?);
        });
        on!("MQTTD_BACKUP_DIR", v, {
            self.backup.dir = Some(v);
        });
        on!("MQTTD_BACKUP_EVERY", v, {
            self.backup.every_secs = num("MQTTD_BACKUP_EVERY", &v)?;
        });
        on!("MQTTD_BACKUP_KEEP", v, {
            self.backup.keep = num("MQTTD_BACKUP_KEEP", &v)?;
        });
        on!("MQTTD_RESTORE_FROM", v, {
            self.backup.restore_from = Some(v);
        });
        on!("MQTTD_RESTORE_TIMEOUT", v, {
            self.backup.restore_timeout_secs = num("MQTTD_RESTORE_TIMEOUT", &v)?;
        });
        // A flag that FORFEITS data is turned on deliberately or not at all: unlike the
        // presence-flips-on flags, only an explicit truthy value counts, so an empty or
        // stray value cannot silently license a lossy restore.
        on!("MQTTD_RESTORE_PARTIAL_ACCEPT_DATA_LOSS", v, {
            self.backup.restore_partial_accept_data_loss =
                matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "on" | "yes");
        });

        Ok(())
    }

    /// Validate that the configuration is internally consistent, in range, and that every
    /// insecure combination has been explicitly opted into.
    ///
    /// # Errors
    /// [`ConfigError::Invalid`] describing the first problem found.
    // One linear list of refusals — long by the number of settings it checks, not by
    // branching complexity (the same shape `overlay_from` carries above).
    #[allow(clippy::too_many_lines)]
    pub fn validate(&self) -> Result<(), ConfigError> {
        // Plaintext / WS listeners are insecure; allowed, but never without a bind that
        // makes the intent explicit (the presence of the bind IS the opt-in, loudly logged
        // at runtime). Range checks below catch nonsensical values early.
        if self.durable.enabled && self.durable.lease_voters == 0 {
            return Err(ConfigError::Invalid(
                "durable.lease_voters must be >= 1".to_string(),
            ));
        }
        // shutdown_grace_secs == 0 is valid and meaningful: drain immediately (no wait for
        // in-flight connections), the ADR 0019 fast-teardown value the test harness relies on.
        if self.runtime.ready_min_members == 0 {
            return Err(ConfigError::Invalid(
                "runtime.ready_min_members must be >= 1".to_string(),
            ));
        }
        // 0 would refuse every durable write unconditionally; the meaningful "no floor"
        // is 1. The default is the derived `majority` posture (#239), which is always
        // satisfiable. The upper bound (<= replication factor) is checked at assembly,
        // where the factor is known.
        // Issue #513: a packet the broker will ACCEPT but cannot FORWARD.
        //
        // `MQTTD_MAX_PACKET_SIZE` has no upper bound while the peer frame body is
        // capped at 16 MiB (`mqtt_cluster::peer::MAX_FRAME`, "to bound memory from
        // a bad peer"). Above that the broker takes the packet, delivers it to
        // LOCAL subscribers, and the peer link refuses the frame — dropped with a
        // warning, no ack withheld, no retry at QoS 0. Remote subscribers silently
        // miss a message local ones received, which reads as a cluster-consistency
        // bug rather than a size limit.
        //
        // Refused rather than warned, and only when this node is CLUSTERED: a
        // standalone broker with a large packet size is perfectly valid and must
        // stay so. Both remedies are named, as #240's refusal does.
        //
        // The EFFECTIVE ceiling is what matters, not the raw Option: the field is
        // None unless an operator set it, while the enforced value is
        // WireLimits::default() (1 MiB). Gating on the Option is the bug main.rs
        // already documents at its own max_packet_size comparison — a check that
        // could not fire in the default configuration.
        let clustered = self.cluster.peer_bind.is_some() || !self.cluster.peers.is_empty();
        if clustered {
            if let Some(max) = self.limits.max_packet_size {
                if max > PEER_MAX_FRAME_BYTES {
                    return Err(ConfigError::Invalid(format!(
                        "MQTTD_MAX_PACKET_SIZE is {max} bytes, above the {PEER_MAX_FRAME_BYTES}-byte \
                         cluster peer-frame limit: packets larger than that are accepted from \
                         clients but cannot be forwarded to other nodes, so remote subscribers \
                         would silently miss messages local ones received. Lower it to \
                         {PEER_MAX_FRAME_BYTES} or below, or run this node standalone (no \
                         MQTTD_PEER_BIND, no MQTTD_PEERS)."
                    )));
                }
            }
        }
        if self.durable.min_replicas == MinReplicas::Count(0) {
            return Err(ConfigError::Invalid(
                "durable.min_replicas must be >= 1 (1 = no floor) or \"majority\"".to_string(),
            ));
        }
        // ADR 0080: the replication factor a new cluster is founded with.
        if self.durable.enabled && !(2..=7).contains(&self.durable.replicas) {
            return Err(ConfigError::Invalid(format!(
                "durable.replicas must be 2 to 7 (copies of each durable group), got {}",
                self.durable.replicas
            )));
        }
        if let MinReplicas::Count(n) = self.durable.min_replicas {
            if self.durable.enabled && n > u32::from(self.durable.replicas) {
                return Err(ConfigError::Invalid(format!(
                    "durable.min_replicas ({n}) exceeds the replication factor \
                     (durable.replicas = {}) — no group can ever satisfy that floor",
                    self.durable.replicas
                )));
            }
        }
        // The watermark watchers' cadence (issue #243). Both ends are refusals of an
        // instruction that cannot have been meant: 0 would spin, and a mark sampled
        // less often than every five minutes cannot bound the overshoot the mechanism
        // has already conceded (ADR 0041 §6 — a nonsensical value is a startup error).
        if !(1..=300).contains(&self.limits.watermark_poll_secs) {
            return Err(ConfigError::Invalid(
                "limits.watermark_poll_secs must be between 1 and 300 seconds (default 10): \
                 below 1 s the poll cannot bound overshoot the mechanism has already lost, \
                 and a watermark sampled less often than every 5 minutes is decoration"
                    .to_string(),
            ));
        }
        if self.observability.otlp_interval_secs == 0 {
            return Err(ConfigError::Invalid(
                "observability.otlp_interval_secs must be >= 1".to_string(),
            ));
        }
        // Backup (ADR 0062). Each of these is a rollout-time refusal rather than a 03:00
        // surprise, which is the whole reason `--check-config` exists.
        if self.backup.every_secs > 0 && self.backup.dir.is_none() {
            return Err(ConfigError::Invalid(
                "backup.every_secs > 0 requires backup.dir (MQTTD_BACKUP_DIR): a scheduled \
                 backup with no destination would report success and write nothing"
                    .to_string(),
            ));
        }
        // Nothing durable to export: a scheduled or on-demand backup of a node with no data
        // dir would either write an empty file or refuse at run time. Refuse at the gate
        // instead, so `--check-config` says it before a rollout.
        if self.backup.dir.is_some() && self.node.data_dir.is_none() {
            return Err(ConfigError::Invalid(
                "backup.dir requires node.data_dir (MQTTD_DATA_DIR): a node with no durable \
                 store has nothing to export, and a file that looks like a backup of nothing \
                 is worse than an error"
                    .to_string(),
            ));
        }
        if self.backup.dir.is_some() && self.backup.keep == 0 {
            return Err(ConfigError::Invalid(
                "backup.keep must be >= 1 (MQTTD_BACKUP_KEEP): retention that keeps nothing \
                 deletes the export it just wrote"
                    .to_string(),
            ));
        }
        // A backup directory inside the data dir would grow the very volume the disk
        // watermark protects — and invisibly, since the watcher stats only the four store
        // files, so the node browns out (or fills the PV) from BACKUPS rather than data.
        if let (Some(backup_dir), Some(data_dir)) = (&self.backup.dir, &self.node.data_dir) {
            let backup = std::path::Path::new(backup_dir);
            let data = std::path::Path::new(data_dir);
            if backup == data || backup.starts_with(data) {
                return Err(ConfigError::Invalid(format!(
                    "backup.dir ({backup_dir}) is inside node.data_dir ({data_dir}): exports \
                     there grow the volume the disk watermark protects and are counted by \
                     nothing (store_watch stats only the four store files). Put backup.dir on \
                     a separate volume"
                )));
            }
        }
        // mTLS CRL needs a client CA to check against.
        if self.tls.crl.is_some() && self.tls.client_ca.is_none() {
            return Err(ConfigError::Invalid(
                "tls.crl requires tls.client_ca".to_string(),
            ));
        }
        // Both factors (issue #670): a requirement that can never apply is refused rather
        // than silently inert, like the CRL-without-CA rule above. Without a client CA no
        // certificate is ever verified; without a password verifier no password could pass.
        if self.security.require_password_with_certificate {
            if self.tls.client_ca.is_none() {
                return Err(ConfigError::Invalid(
                    "security.require_password_with_certificate requires tls.client_ca: \
                     without a client CA no certificate is verified, so there is none to \
                     pair a password with"
                        .to_string(),
                ));
            }
            if self.security.password_file.is_none() && self.security.http_auth.url.is_none() {
                return Err(ConfigError::Invalid(
                    "security.require_password_with_certificate requires a password \
                     verifier: security.password_file or security.http_auth.url"
                        .to_string(),
                ));
            }
        }
        if self.cluster.peer_tls.crl.is_some()
            && (self.cluster.peer_tls.ca.is_none()
                || self.cluster.peer_tls.cert.is_none()
                || self.cluster.peer_tls.key.is_none())
        {
            return Err(ConfigError::Invalid(
                "cluster.peer_tls.crl requires ca + cert + key".to_string(),
            ));
        }
        for (field, v) in [
            ("swim.signed", self.cluster.swim.signed.as_deref()),
            ("swim.replay", self.cluster.swim.replay.as_deref()),
        ] {
            if let Some(v) = v {
                if v != "require" && v != "off" {
                    return Err(ConfigError::Invalid(format!(
                        "cluster.{field} must be \"require\" or \"off\", got {v:?}"
                    )));
                }
            }
        }
        // The TOML path sets the stored per-mille field directly and so never reaches
        // the env parser's range guard (issue #613 item 3.4). Check it here, where
        // `--check-config`, startup and the reload precheck all pass: anything above
        // 1000 is not "more local than local", it is a typo — most likely a percentage
        // written into a per-mille field. Refused, never clamped: a clamped 5000 is
        // indistinguishable from a deliberate 1000.
        let bias = self.cluster.shared_local_bias_permille;
        if bias > 1000 {
            return Err(ConfigError::Invalid(format!(
                "cluster.shared_local_bias_permille must be 0..=1000 per mille \
                 (MQTTD_SHARED_LOCAL_BIAS takes the same value as a 0.0..=1.0 \
                 fraction), got {bias}"
            )));
        }
        // The expiry warning's threshold (ADR 0088 D2) is a fraction of a lifetime in
        // (0, 1], written per mille. Zero would warn about a certificate the moment it is
        // issued, and above 1000 never before it has expired: both are mistakes (the
        // second most likely a value meant for another unit), and neither is clamped.
        let warn = self.tls.expiry_warn_permille;
        if !(1..=1000).contains(&warn) {
            return Err(ConfigError::Invalid(format!(
                "tls.expiry_warn_permille (MQTTD_TLS_EXPIRY_WARN_PERMILLE) must be \
                 1..=1000 thousandths of a lifetime (667 = two thirds), got {warn}"
            )));
        }
        // Which certificate field is the principal is not a setting to get wrong quietly:
        // an unrecognised value must not degrade to the CN default, or a SAN-keyed ACL
        // would silently start matching against a CA-chosen Common Name (ADR 0004 T11).
        // The spellings are duplicated here rather than depending on mqtt-auth — this crate
        // deliberately has no broker dependencies; mtls::IdentitySource::parse is the one
        // that decides at use, and a test in mqtt-auth pins the two lists together.
        if let Some(s) = &self.security.mtls_identity_source {
            if !["cn", "san-dns", "san-uri", "san-email"]
                .contains(&s.trim().to_lowercase().as_str())
            {
                return Err(ConfigError::Invalid(format!(
                    "security.mtls_identity_source must be one of \"cn\", \"san-dns\", \
                     \"san-uri\", \"san-email\", got {s:?}"
                )));
            }
        }
        // The per-subscriber in-memory bounds (issue #241). Refused in `validate()` —
        // which startup, `--check-config` and the reload precheck all run — so all three
        // gates are covered by construction, with no separate startup-only check.
        self.refuse_out_of_range_subscriber_bounds()
            .map_err(ConfigError::Invalid)?;
        if let Some(m) = &self.limits.ingress_overload {
            if m != "pause" && m != "shed-qos0" {
                return Err(ConfigError::Invalid(format!(
                    "limits.ingress_overload must be \"pause\" or \"shed-qos0\", got {m:?}"
                )));
            }
        }
        if let Some(p) = &self.limits.queue_overflow {
            if p != "drop-oldest" && p != "reject-newest" {
                return Err(ConfigError::Invalid(format!(
                    "limits.queue_overflow must be \"drop-oldest\" or \"reject-newest\", got {p:?}"
                )));
            }
        }
        if let Some(p) = &self.limits.backlog_overflow {
            if p != "drop-oldest" && p != "read-back" {
                return Err(ConfigError::Invalid(format!(
                    "limits.backlog_overflow must be \"drop-oldest\" or \"read-back\", got {p:?}"
                )));
            }
        }
        if let Some(d) = &self.limits.defaults {
            if d != "1.3" && d != "1.4" {
                return Err(ConfigError::Invalid(format!(
                    "limits.defaults must be \"1.3\" or \"1.4\", got {d:?}"
                )));
            }
        }
        // An advertised gossip address exists to be dialed by PEERS — the
        // unspecified host cannot be (issue #396: it loops back to the dialer's
        // own socket). Refuse it here rather than let it circulate.
        if let Some(adv) = &self.cluster.swim.advertise {
            let host = adv.rsplit_once(':').map_or(adv.as_str(), |(h, _)| h);
            if host.is_empty() || host == "0.0.0.0" || host == "[::]" || host == "::" {
                return Err(ConfigError::Invalid(format!(
                    "cluster.swim.advertise (MQTTD_SWIM_ADVERTISE) must be an address \
                     peers can dial, got {adv:?}: the unspecified host loops back to \
                     the dialer's own socket (issue #396)"
                )));
            }
        }
        // The gossip key is inline XOR by-reference — not both (ADR 0046 T5).
        if self.cluster.swim.key.is_some() && self.cluster.swim.key_file.is_some() {
            return Err(ConfigError::Invalid(
                "cluster.swim.key and cluster.swim.key_file are mutually exclusive \
                 (inline secret vs secret-by-reference)"
                    .to_string(),
            ));
        }
        // OIDC beside a static JWT verifier: the auth chain stops at the first real verdict
        // on a credential kind, so one would shadow the other — mutually exclusive (ADR
        // 0050 §1, no silent fallback between key sources). Here rather than in the
        // authenticator builder so the static `--check-config` refuses it too (issue #671).
        if self.security.oidc.issuer.is_some()
            && (self.security.jwt.hs256_secret_file.is_some()
                || self.security.jwt.rs256_pem_file.is_some())
        {
            return Err(ConfigError::Invalid(
                "security.oidc.issuer (MQTTD_OIDC_ISSUER) and security.jwt (MQTTD_JWT_*) are \
                 mutually exclusive: configure one token verifier"
                    .to_string(),
            ));
        }
        // Membership gossips this node's peer-link address, so gossip without a peer
        // listener has nothing to advertise. Refused here rather than at SWIM startup so
        // `--check-config` and a reload catch it too (issue #671).
        if self.cluster.swim.bind.is_some() && self.cluster.peer_bind.is_none() {
            return Err(ConfigError::Invalid(
                "cluster.swim.bind requires cluster.peer_bind (MQTTD_PEER_BIND): membership \
                 gossips the peer-link address so other nodes can dial us"
                    .to_string(),
            ));
        }
        self.refuse_invalid_admin().map_err(ConfigError::Invalid)?;
        self.refuse_invalid_rules_watch()
            .map_err(ConfigError::Invalid)?;
        // Ephemeral durability without the explicit opt-in (issue #240, ADR 0029
        // as-delivered): durable ON + no data_dir is quorum-of-RAM — refused rather
        // than warned. Checked last so a config broken in a more specific way is
        // reported for that reason first.
        self.refuse_unopted_ephemeral_durability()
            .map_err(ConfigError::Invalid)?;
        Ok(())
    }
}

impl Config {
    /// The per-subscriber in-memory bounds' ranges (issue #241, ADR 0041 T10).
    ///
    /// Its own function so [`Config::validate`] stays readable, and so every gate reaches
    /// the same refusal through the same helper — the messages cannot drift.
    fn refuse_out_of_range_subscriber_bounds(&self) -> Result<(), String> {
        if let Some(n) = self.limits.max_backlog_messages {
            if n == 0 || n > 10_000_000 {
                return Err(format!(
                    "limits.max_backlog_messages must be in 1..=10000000, got {n} \
                     (ADR 0012 requires the flow-control backlog be bounded: there is no \
                     unbounded setting, and 0 would evict every message it received)"
                ));
            }
        }
        for (field, v) in [
            ("max_backlog_bytes", self.limits.max_backlog_bytes),
            ("max_outbound_bytes", self.limits.max_outbound_bytes),
            ("hub_ingress_bytes", self.limits.hub_ingress_bytes),
            ("conn_ingress_bytes", self.limits.conn_ingress_bytes),
        ] {
            if let Some(n) = v {
                if n < 4096 {
                    return Err(format!(
                        "limits.{field} must be at least 4096 bytes, got {n} (a cap below one \
                         message evicts the whole queue on every arrival)"
                    ));
                }
            }
        }
        // The upper end is the type: `u16` cannot hold more than the protocol maximum.
        if self.limits.max_inflight_messages == Some(0) {
            return Err(
                "limits.max_inflight_messages must be in 1..=65535, got 0 (a zero \
                        in-flight window could never put a QoS>0 message on the wire)"
                    .to_string(),
            );
        }
        if self.limits.write_stall_keepalives == Some(0)
            || self.limits.write_stall_timeout_secs == Some(0)
        {
            return Err(
                "limits.write_stall_keepalives and limits.write_stall_timeout_secs must be at \
                 least 1 (0 would close a client the moment the broker has bytes for it; \
                 there is no setting that never closes a client that stopped reading)"
                    .to_string(),
            );
        }
        Ok(())
    }
}

impl Config {
    /// The admin listener's shape (ADR 0081 §1): TLS material and at least one role are
    /// required when it is on, and it never shares a bind with the unauthenticated health
    /// or metrics listener.
    fn refuse_invalid_admin(&self) -> Result<(), String> {
        let admin = &self.admin;
        let Some(bind) = &admin.bind else {
            return Ok(());
        };
        for (field, value) in [
            ("admin.cert (MQTTD_ADMIN_CERT)", &admin.cert),
            ("admin.key (MQTTD_ADMIN_KEY)", &admin.key),
            ("admin.client_ca (MQTTD_ADMIN_CLIENT_CA)", &admin.client_ca),
        ] {
            if value.is_none() {
                return Err(format!(
                    "admin.bind is set but {field} is not: the admin API is TLS with a \
                     required client certificate, never plaintext"
                ));
            }
        }
        if admin.viewers.is_empty() && admin.operators.is_empty() {
            return Err(
                "admin.bind is set but neither admin.viewers nor admin.operators lists a \
                 certificate subject: every request would be refused"
                    .to_string(),
            );
        }
        for other in [&self.listeners.health_bind, &self.listeners.metrics_bind]
            .into_iter()
            .flatten()
        {
            if other == bind {
                return Err(format!(
                    "admin.bind {bind} is also the health/metrics bind: the admin API needs \
                     its own authenticated listener"
                ));
            }
        }
        Ok(())
    }

    /// Watching and editing rules live (ADR 0084): the ranges of the `$SYS` statistics
    /// and trace, the node id they put in a topic, and the admin listener a rules writer
    /// writes through.
    fn refuse_invalid_rules_watch(&self) -> Result<(), String> {
        let rules = &self.rules;
        if rules.sys_interval_secs > 3600 {
            return Err(format!(
                "rules.sys_interval_secs (MQTTD_RULES_SYS_INTERVAL) must be 0 (off) or \
                 1..=3600 seconds, got {}",
                rules.sys_interval_secs
            ));
        }
        if !(1..=100_000).contains(&rules.state_expiry_per_sec) {
            return Err(format!(
                "rules.state_expiry_per_sec (MQTTD_RULES_STATE_EXPIRY_PER_SEC) must be \
                 1..=100000 events per second, got {}",
                rules.state_expiry_per_sec
            ));
        }
        if !(1..=1000).contains(&rules.trace_rate) {
            return Err(format!(
                "rules.trace_rate (MQTTD_RULES_TRACE_RATE) must be 1..=1000 records per rule \
                 per second, got {}",
                rules.trace_rate
            ));
        }
        // `$SYS/brokers/<node>/…`: a node id that is not one topic level would publish
        // somewhere else entirely, or nowhere a subscriber's filter can name.
        let id = &self.node.id;
        if (rules.sys_interval_secs > 0 || rules.trace)
            && (id.is_empty() || id.contains(['/', '+', '#', '\0']))
        {
            return Err(format!(
                "node.id (MQTTD_NODE_ID) {id:?} is not a single topic level, and the rule \
                 statistics and trace publish on $SYS/brokers/<node>/…: use an id without \
                 '/', '+', '#' or NUL, or turn rules.sys_interval_secs and rules.trace off"
            ));
        }
        if !rules.admin_writers.is_empty() && self.admin.bind.is_none() {
            return Err(
                "rules.admin_writers (MQTTD_RULES_ADMIN_WRITERS) is set but admin.bind is \
                 not: rules are written through the admin API, which is off"
                    .to_string(),
            );
        }
        // The ceiling on one call of a sandboxed function, and what must fit under it
        // (ADR 0086, amendment of 2026-10-11): `jq/2` could otherwise never be given
        // what the configuration says it gets.
        if !(1..=600_000).contains(&rules.function_max_ms) {
            return Err(format!(
                "rules.function_max_ms (MQTTD_RULES_FUNCTION_MAX_MS) must be 1..=600000 \
                 milliseconds, got {}",
                rules.function_max_ms
            ));
        }
        // Asked only where `jq` is on: a broker that runs modules alone lowers the
        // ceiling without having to say what a function it does not have would get.
        if rules.jq && rules.jq_default_timeout_ms > rules.function_max_ms {
            return Err(format!(
                "rules.jq_default_timeout_ms (MQTTD_RULES_JQ_DEFAULT_TIMEOUT_MS) is {}, more \
                 than rules.function_max_ms (MQTTD_RULES_FUNCTION_MAX_MS), the {} ms any one \
                 jq or module call may take: lower the first or raise the second",
                rules.jq_default_timeout_ms, rules.function_max_ms
            ));
        }
        // A name jq, or a module, could not be given, or a list that is a mistake (ADR
        // 0086 D8).
        for (key, names) in [
            ("rules.jq_env (MQTTD_RULES_JQ_ENV)", &rules.jq_env),
            (
                "rules.functions_env (MQTTD_RULES_FUNCTIONS_ENV)",
                &rules.functions_env,
            ),
        ] {
            if names.len() > 64 {
                return Err(format!("{key} lists {} variables; at most 64", names.len()));
            }
            if let Some(bad) = names
                .iter()
                .find(|name| name.is_empty() || name.contains(['=', '\0']))
            {
                return Err(format!(
                    "{key} names {bad:?}: an environment variable's name is not empty and has \
                     no `=` or NUL (list names, not NAME=value)"
                ));
            }
        }
        Ok(())
    }
}

impl Config {
    /// A copy of this config that is safe to print or serve (ADR 0081): every value that can
    /// carry secret material is replaced by `fingerprint(value)`, so two nodes can still be
    /// compared ("same key?") without the key itself leaving the process.
    ///
    /// Key material normally lives in files (ADR 0046 T5) and paths are not secret, so this
    /// covers the values that are inline:
    /// - `cluster.swim.key` and every `cluster.swim.key_accept` entry (raw gossip keys);
    /// - the credentials and query of every URL setting (`security.http_auth.url`,
    ///   `security.oidc.issuer`, `observability.otlp_endpoint`): a `user:password@` part
    ///   and a `?token=…` query are replaced; scheme, host and path stay readable.
    ///
    /// The hashing is the caller's (`mqttd` supplies a SHA-256 fingerprint), so this crate
    /// takes no crypto dependency.
    #[must_use]
    pub fn redacted(&self, fingerprint: &dyn Fn(&str) -> String) -> Config {
        let mut c = self.clone();
        if let Some(key) = &mut c.cluster.swim.key {
            *key = fingerprint(key);
        }
        for key in &mut c.cluster.swim.key_accept {
            *key = fingerprint(key);
        }
        for url in [
            &mut c.security.http_auth.url,
            &mut c.security.oidc.issuer,
            &mut c.observability.otlp_endpoint,
        ]
        .into_iter()
        .flatten()
        {
            *url = redact_url(url, fingerprint);
        }
        c
    }
}

/// Whether the unknown config key `key` is a table under `[rules]` in the config `text`
/// (`[rules.<id>]`, or `[[rules.<id>]]`): the shape of a rule written into the config, as
/// opposed to a misspelt `[rules]` key such as `trace_rat = 5`.
fn is_rule_table(text: &str, key: &str) -> bool {
    let Some(name) = key.strip_prefix("rules.") else {
        return false;
    };
    let Ok(doc) = text.parse::<toml::Table>() else {
        return false;
    };
    match doc.get("rules").and_then(|r| r.get(name)) {
        Some(toml::Value::Table(_)) => true,
        Some(toml::Value::Array(a)) => !a.is_empty() && a.iter().all(toml::Value::is_table),
        _ => false,
    }
}

/// Replace the userinfo (`user:password@`) and the query/fragment of `url` with
/// fingerprints, leaving scheme, host and path as they were. A value with neither is
/// returned unchanged.
fn redact_url(url: &str, fingerprint: &dyn Fn(&str) -> String) -> String {
    let (scheme, rest) = match url.find("://") {
        Some(i) => url.split_at(i + 3),
        None => ("", url),
    };
    // Everything from the first `?` or `#` on is fingerprinted as one; the separator that
    // was found is kept, so a fragment-only URL still reads as a fragment.
    let (before_query, query) = match rest.find(['?', '#']) {
        Some(i) => (&rest[..i], Some((&rest[i..=i], &rest[i + 1..]))),
        None => (rest, None),
    };
    let authority_end = before_query.find('/').unwrap_or(before_query.len());
    let (authority, path) = before_query.split_at(authority_end);
    let authority = match authority.rfind('@') {
        Some(i) => format!("{}@{}", fingerprint(&authority[..i]), &authority[i + 1..]),
        None => authority.to_string(),
    };
    let mut out = format!("{scheme}{authority}{path}");
    if let Some((separator, q)) = query {
        out.push_str(separator);
        out.push_str(&fingerprint(q));
    }
    out
}

/// The authoritative `MQTTD_*` environment surface — every variable
/// [`Config::overlay_from`] consumes, in declaration order. This is the single list the
/// binary's env↔config mapping is checked against (the bijection test below). Adding a config
/// field that an env var should set means adding the var here *and* wiring it in `overlay_from`.
///
/// **Documented exceptions** (a config key with no env var, or an env var with no config key):
/// - [`Security::require_client_cert`] is *derived*, not env-set — it has no variable by design.
/// - `MQTTD_CONFIG` is the meta variable naming the config *file*; it is read by the binary to
///   locate the file, not overlaid as a field, so it is deliberately absent here.
pub const ENV_VARS: &[&str] = &[
    // node
    "MQTTD_NODE_ID",
    "MQTTD_DATA_DIR",
    "MQTTD_FAILURE_DOMAIN",
    "MQTTD_FAILURE_DOMAINS",
    // listeners
    "MQTTD_TLS_BIND",
    "MQTTD_PLAINTEXT_BIND",
    "MQTTD_WS_BIND",
    "MQTTD_WSS_BIND",
    "MQTTD_QUIC_BIND",
    "MQTTD_HEALTH_BIND",
    "MQTTD_METRICS_BIND",
    "MQTTD_TLS_ALLOW_ANONYMOUS",
    "MQTTD_PLAINTEXT_ALLOW_ANONYMOUS",
    "MQTTD_WS_ALLOW_ANONYMOUS",
    "MQTTD_WSS_ALLOW_ANONYMOUS",
    "MQTTD_QUIC_ALLOW_ANONYMOUS",
    // tls
    "MQTTD_TLS_CERT",
    "MQTTD_TLS_KEY",
    "MQTTD_TLS_CLIENT_CA",
    "MQTTD_TLS_CRL",
    "MQTTD_TLS_SESSION_CACHE",
    "MQTTD_TLS_ALLOW_TLS12",
    "MQTTD_TLS_ALLOW_UNSAFE_TLS12_FEATURES",
    "MQTTD_TLS_EXPIRY_WARN_PERMILLE",
    "MQTTD_TLS_END_SESSIONS_AT_CERT_EXPIRY",
    // security
    "MQTTD_ALLOW_ANONYMOUS",
    "MQTTD_MTLS_IDENTITY_SOURCE",
    "MQTTD_PASSWORD_FILE",
    "MQTTD_REQUIRE_PASSWORD_WITH_CERTIFICATE",
    "MQTTD_ACL_FILE",
    "MQTTD_JWT_HS256_SECRET_FILE",
    "MQTTD_JWT_RS256_PEM",
    "MQTTD_JWT_ISSUER",
    "MQTTD_JWT_AUDIENCE",
    "MQTTD_OIDC_ISSUER",
    "MQTTD_OIDC_AUDIENCE",
    "MQTTD_OIDC_JWKS_REFRESH",
    "MQTTD_OIDC_MAX_STALE",
    "MQTTD_OIDC_ALLOW_HTTP",
    "MQTTD_OIDC_GROUPS_CLAIM",
    "MQTTD_OIDC_REQUIRE_AT_JWT",
    "MQTTD_AUTH_TIMEOUT",
    "MQTTD_AUTH_PENALTY_THRESHOLD",
    "MQTTD_AUTH_PENALTY_DECAY_SECS",
    // cluster
    "MQTTD_PEER_BIND",
    "MQTTD_PEER_ADVERTISE",
    "MQTTD_PEERS",
    "MQTTD_PEER_TLS_CA",
    "MQTTD_PEER_TLS_CERT",
    "MQTTD_PEER_TLS_KEY",
    "MQTTD_PEER_TLS_CRL",
    "MQTTD_SWIM_BIND",
    "MQTTD_SWIM_ADVERTISE",
    "MQTTD_SWIM_SEEDS",
    "MQTTD_SWIM_KEY",
    "MQTTD_SWIM_KEY_FILE",
    "MQTTD_SWIM_KEY_ACCEPT",
    "MQTTD_SWIM_SIGNED",
    "MQTTD_SWIM_REPLAY",
    "MQTTD_REFOUND_GUARD",
    // durable
    "MQTTD_DURABLE_SESSIONS",
    "MQTTD_LEASE_VOTERS",
    "MQTTD_REPLICAS",
    "MQTTD_MIN_REPLICAS",
    "MQTTD_DURABLE_WRITE_ELISION_MS",
    "MQTTD_STORE_MAX_BYTES",
    "MQTTD_ALLOW_EPHEMERAL_DURABILITY",
    "MQTTD_ALLOW_RELAXED_PUBLISH",
    "MQTTD_SHARED_PREFER_LOCAL",
    "MQTTD_SHARED_LOCAL_BIAS",
    "MQTTD_HUB_THREAD",
    "MQTTD_HUB_CORE",
    "MQTTD_HUB_SHARDS",
    "MQTTD_HUB_HANDOFF_WAKE",
    "MQTTD_HUB_HANDOFF_INFLIGHT",
    "MQTTD_HUB_YIELD_DEEP",
    "MQTTD_OWNERSHIP_DOMAIN",
    // limits
    "MQTTD_MAX_CONNECTIONS",
    "MQTTD_MAX_CONNECTIONS_PER_IP",
    "MQTTD_MAX_PACKET_SIZE",
    "MQTTD_MAX_PUBLISH_RATE",
    "MQTTD_MAX_QUEUED_MESSAGES",
    "MQTTD_MAX_BACKLOG_MESSAGES",
    "MQTTD_MAX_BACKLOG_BYTES",
    "MQTTD_BACKLOG_OVERFLOW",
    "MQTTD_MAX_OUTBOUND_BYTES",
    "MQTTD_MAX_INFLIGHT_MESSAGES",
    "MQTTD_WRITE_STALL_KEEPALIVES",
    "MQTTD_WRITE_STALL_TIMEOUT",
    "MQTTD_MAX_RETAINED_MESSAGES",
    "MQTTD_MAX_SESSIONS",
    "MQTTD_MAX_SUBSCRIPTIONS_PER_CLIENT",
    "MQTTD_RECEIVE_MAXIMUM",
    "MQTTD_TOPIC_ALIAS_MAX",
    "MQTTD_QUEUE_OVERFLOW",
    "MQTTD_MEMORY_MAX_BYTES",
    "MQTTD_HUB_INGRESS_BYTES",
    "MQTTD_CONN_INGRESS_BYTES",
    "MQTTD_INGRESS_OVERLOAD",
    "MQTTD_WATERMARK_POLL",
    "MQTTD_LIMITS_DEFAULTS",
    "MQTTD_HTTP_AUTH_URL",
    "MQTTD_HTTP_AUTH_TIMEOUT",
    "MQTTD_HTTP_AUTH_CACHE_SECS",
    "MQTTD_HTTP_AUTH_CACHE_MAX",
    "MQTTD_HTTP_AUTH_ALLOW_HTTP",
    // observability
    "MQTTD_OTLP_ENDPOINT",
    "MQTTD_OTLP_INTERVAL",
    // runtime
    "MQTTD_SHUTDOWN_GRACE",
    "MQTTD_READY_MIN_MEMBERS",
    "MQTTD_CONFIG_WATCH",
    "MQTTD_CONFIG_UNKNOWN_KEYS",
    // audit (ADR 0066 T3)
    "MQTTD_AUDIT_SYSLOG",
    // rule engine (ADR 0083)
    "MQTTD_RULES_FILE",
    // watching and editing rules live (ADR 0084)
    "MQTTD_RULES_SYS_INTERVAL",
    "MQTTD_RULES_TRACE",
    "MQTTD_RULES_TRACE_RATE",
    "MQTTD_RULES_ADMIN_WRITERS",
    // the jq rule function (ADR 0086)
    "MQTTD_RULES_JQ",
    "MQTTD_RULES_JQ_DEFAULT_TIMEOUT_MS",
    "MQTTD_RULES_JQ_ENV",
    "MQTTD_RULES_FUNCTIONS_ENV",
    "MQTTD_RULES_FUNCTION_MAX_MS",
    // rule state (ADR 0085)
    "MQTTD_RULES_STATE_MAX_BYTES",
    "MQTTD_RULES_STATE_EXPIRY_PER_SEC",
    // admin API (ADR 0081)
    "MQTTD_ADMIN_BIND",
    "MQTTD_ADMIN_CERT",
    "MQTTD_ADMIN_KEY",
    "MQTTD_ADMIN_CLIENT_CA",
    "MQTTD_ADMIN_VIEWERS",
    "MQTTD_ADMIN_OPERATORS",
    "MQTTD_ADMIN_PEER_PORT",
    // backup (ADR 0062)
    "MQTTD_BACKUP_DIR",
    "MQTTD_BACKUP_EVERY",
    "MQTTD_BACKUP_KEEP",
    "MQTTD_RESTORE_FROM",
    "MQTTD_RESTORE_TIMEOUT",
    "MQTTD_RESTORE_PARTIAL_ACCEPT_DATA_LOSS",
];

#[cfg(test)]
mod tests {
    use super::{Config, ENV_VARS};

    /// ADR 0081 T11: a config with every inline secret set serializes with none of them —
    /// only their fingerprints — while the non-secret parts of each URL stay readable.
    #[test]
    fn redacted_config_prints_no_secret() {
        let mut c = Config::default();
        c.cluster.swim.key = Some("a1".repeat(32));
        c.cluster.swim.key_accept = vec!["b2".repeat(32), "c3".repeat(32)];
        c.security.http_auth.url =
            Some("https://hookuser:hookpass@auth.example:8443/check?token=hooktoken".into());
        c.security.oidc.issuer = Some("https://idp.example/realms/r?secret=oidcsecret".into());
        c.observability.otlp_endpoint = Some("http://otlpuser:otlppass@collector:4318".into());
        let fp = |s: &str| format!("fp({})", s.len());
        let out = toml::to_string(&c.redacted(&fp)).expect("serializes");
        // The failure messages name a fixture by position, never by value: an assertion
        // that echoed a fixture would itself be a secret written to the test log.
        let fixtures = [
            "a1a1",
            "b2b2",
            "c3c3",
            "hookuser",
            "hookpass",
            "hooktoken",
            "oidcsecret",
            "otlpuser",
            "otlppass",
        ];
        for (i, fixture) in fixtures.iter().enumerate() {
            assert!(!out.contains(fixture), "fixture #{i} survived redaction");
        }
        for (i, readable) in [
            "auth.example:8443/check",
            "idp.example/realms/r",
            "collector:4318",
        ]
        .iter()
        .enumerate()
        {
            assert!(out.contains(readable), "readable part #{i} was lost");
        }
        // Values with nothing secret in them pass through untouched.
        c.security.http_auth.url = Some("https://auth.example/check".into());
        assert_eq!(
            c.redacted(&fp).security.http_auth.url.as_deref(),
            Some("https://auth.example/check")
        );
        // A fragment-only URL keeps its `#`: the separator that was found is re-emitted.
        c.security.oidc.issuer = Some("https://idp.example/realms/r#frag".into());
        assert_eq!(
            c.redacted(&fp).security.oidc.issuer.as_deref(),
            Some("https://idp.example/realms/r#fp(4)")
        );
        c.security.oidc.issuer = Some("https://idp.example/realms/r?q=1".into());
        assert_eq!(
            c.redacted(&fp).security.oidc.issuer.as_deref(),
            Some("https://idp.example/realms/r?fp(3)")
        );
    }

    #[test]
    fn defaults_are_secure() {
        let c = Config::default();
        assert!(!c.security.allow_anonymous);
        assert!(c.security.require_client_cert);
        assert!(c.listeners.plaintext_bind.is_none());
        assert!(c.listeners.tls_bind.is_none());
        assert!(c.durable.enabled, "durable is the default (ADR 0029)");
        assert_eq!(c.durable.lease_voters, 5);
        assert!(
            !c.durable.allow_ephemeral,
            "ephemeral durability is opt-in (#240)"
        );
        // Bare defaults are durable-on with no data dir — ephemeral durability, REFUSED
        // since #240 (the dedicated test below pins the message). With a data dir the
        // same defaults validate.
        assert!(c.validate().is_err());
        let mut c = c;
        c.node.data_dir = Some("/var/lib/mqttd".into());
        assert!(c.validate().is_ok());
    }

    #[test]
    fn a_full_toml_round_trips() {
        let toml = r#"
            [node]
            id = "n1"
            data_dir = "/data"

            [listeners]
            tls_bind = "0.0.0.0:8883"
            plaintext_bind = "127.0.0.1:1883"

            [tls]
            cert = "/etc/mqttd/cert.pem"
            key = "/etc/mqttd/key.pem"
            client_ca = "/etc/mqttd/ca.pem"

            [security]
            allow_anonymous = false

            [durable]
            lease_voters = 3

            [limits]
            max_connections = 10000
            queue_overflow = "drop-oldest"
            max_backlog_messages = 20000
            max_backlog_bytes = 67108864
            max_outbound_bytes = 33554432
            max_inflight_messages = 64
        "#;
        let c = Config::from_toml(toml).expect("valid config");
        assert_eq!(c.node.id, "n1");
        assert_eq!(c.listeners.tls_bind.as_deref(), Some("0.0.0.0:8883"));
        assert_eq!(c.durable.lease_voters, 3);
        assert_eq!(c.limits.max_connections, Some(10000));
        assert_eq!(c.limits.max_backlog_messages, Some(20000));
        assert_eq!(c.limits.max_backlog_bytes, Some(67_108_864));
        assert_eq!(c.limits.max_outbound_bytes, Some(33_554_432));
        assert_eq!(c.limits.max_inflight_messages, Some(64));
    }

    #[test]
    fn an_unknown_key_is_rejected() {
        // A typo must fail the load, not be silently ignored — and the error must
        // NAME the key and the escape hatch (issue #230).
        let err = Config::from_toml("[security]\nallow_anonymus = true\n")
            .expect_err("unknown key must be rejected");
        let msg = err.to_string();
        assert!(msg.contains("security.allow_anonymus"), "{msg}");
        assert!(msg.contains("config_unknown_keys"), "{msg}");
    }

    /// ADR 0083: a rule written straight into the config — `[rules.<id>]` beside
    /// `[rules]`, which share a name — is refused with where rules go instead.
    #[test]
    fn a_rule_written_into_the_config_is_refused_with_where_rules_go() {
        let err = Config::from_toml("[rules.high_temp]\nsql = 'SELECT * FROM \"t\"'\n")
            .expect_err("a rule is not a config key");
        let msg = err.to_string();
        assert!(msg.contains("rules.high_temp"), "{msg}");
        assert!(msg.contains("rules file of their own"), "{msg}");
        let typo = Config::from_toml("[security]\nallow_anonymus = true\n")
            .expect_err("unknown key")
            .to_string();
        assert!(
            !typo.contains("rules file"),
            "only a rules key gets the hint: {typo}"
        );
        // ADR 0084: `[rules]` has keys of its own now, so a misspelt one is a typo, not a
        // rule: only a table under `[rules]` gets the hint.
        let typo = Config::from_toml("[rules]\ntrace_rat = 5\n")
            .expect_err("unknown key")
            .to_string();
        assert!(typo.contains("rules.trace_rat"), "{typo}");
        assert!(
            !typo.contains("rules file"),
            "a [rules] key typo is not a rule: {typo}"
        );
        let array = Config::from_toml("[[rules.high_temp]]\nsql = 'SELECT 1'\n")
            .expect_err("a rule is not a config key")
            .to_string();
        assert!(array.contains("rules file of their own"), "{array}");
    }

    /// ADR 0084: the four `[rules]` keys for watching and editing rules live, from the
    /// file and from the environment, with their defaults.
    #[test]
    fn the_hub_thread_keys_load_from_file_and_environment() {
        // ADR 0092 D1, withdrawn by Amendment 1: the loop is a task of the shared runtime
        // by default; its own thread is an experiment the operator asks for, unpinned.
        let d = Config::default().node;
        assert!(!d.hub_thread);
        assert_eq!(d.hub_core, None);
        // ADR 0092 T5: one loop unless the prototype's shards are asked for.
        assert_eq!(d.hub_shards, 1);
        // ADR 0093 D4: a hand-off's wake is the sender's worker's unless asked otherwise.
        assert_eq!(d.hub_handoff_wake, "local");
        // ADR 0093 D3: the per-pair credit's cap.
        assert_eq!(d.hub_handoff_inflight, 16_384);
        // ADR 0093 Amendment 3: a loop yields less often from one ingest batch queued.
        assert_eq!(d.hub_yield_deep, 1024);
        let c = Config::from_toml(
            "[node]\nhub_thread = true\nhub_core = 3\nhub_shards = 2\nhub_handoff_wake = \"remote\"\nhub_handoff_inflight = 4096\nhub_yield_deep = 256\n[durable]\nallow_ephemeral = true\n",
        )
        .unwrap();
        assert!(c.node.hub_thread);
        assert_eq!(c.node.hub_core, Some(3));
        assert_eq!(c.node.hub_shards, 2);
        assert_eq!(c.node.hub_handoff_wake, "remote");
        assert_eq!(c.node.hub_handoff_inflight, 4096);
        assert_eq!(c.node.hub_yield_deep, 256);

        let mut c = Config::default();
        c.overlay_from(getter(&[
            ("MQTTD_HUB_THREAD", "on"),
            ("MQTTD_HUB_CORE", "2"),
            ("MQTTD_HUB_SHARDS", "2"),
            ("MQTTD_HUB_HANDOFF_WAKE", " Remote "),
            ("MQTTD_HUB_HANDOFF_INFLIGHT", "0"),
            ("MQTTD_HUB_YIELD_DEEP", "0"),
        ]))
        .unwrap();
        assert!(c.node.hub_thread);
        assert_eq!(c.node.hub_core, Some(2));
        assert_eq!(c.node.hub_shards, 2);
        assert_eq!(c.node.hub_handoff_wake, "remote", "trimmed and lower-cased");
        assert_eq!(c.node.hub_handoff_inflight, 0, "0 removes the cap");
        assert_eq!(c.node.hub_yield_deep, 0, "0 turns the rule off");

        // An explicit on/off, never a guess; a core is a number.
        let mut c = Config::default();
        let err = c
            .overlay_from(getter(&[("MQTTD_HUB_THREAD", "maybe")]))
            .unwrap_err();
        assert!(err.to_string().contains("MQTTD_HUB_THREAD"), "{err}");
        let mut c = Config::default();
        let err = c
            .overlay_from(getter(&[("MQTTD_HUB_CORE", "two")]))
            .unwrap_err();
        assert!(err.to_string().contains("MQTTD_HUB_CORE"), "{err}");
    }

    #[test]
    fn the_rules_watch_keys_load_from_file_and_environment() {
        let d = Config::default().rules;
        assert_eq!(
            (
                d.sys_interval_secs,
                d.trace,
                d.trace_rate,
                d.admin_writers.len()
            ),
            (0, false, 20, 0),
            "statistics and trace off, 20 records a second, no writers"
        );
        let c = Config::from_toml(
            "[rules]\nsys_interval_secs = 5\ntrace = true\ntrace_rate = 50\n\
             [durable]\nallow_ephemeral = true\n",
        )
        .unwrap();
        assert_eq!(c.rules.sys_interval_secs, 5);
        assert!(c.rules.trace);
        assert_eq!(c.rules.trace_rate, 50);

        let mut c = Config::default();
        c.overlay_from(getter(&[
            ("MQTTD_RULES_SYS_INTERVAL", "2"),
            ("MQTTD_RULES_TRACE", "on"),
            ("MQTTD_RULES_TRACE_RATE", "5"),
            // `;` separates subjects, because a subject contains commas.
            (
                "MQTTD_RULES_ADMIN_WRITERS",
                "CN=rules-ui ; CN=ops, O=example ;",
            ),
        ]))
        .unwrap();
        assert_eq!(c.rules.sys_interval_secs, 2);
        assert!(c.rules.trace);
        assert_eq!(c.rules.trace_rate, 5);
        assert_eq!(
            c.rules.admin_writers,
            vec!["CN=rules-ui", "CN=ops, O=example"]
        );
        let mut c = Config::default();
        c.overlay_from(getter(&[("MQTTD_RULES_TRACE", "0")]))
            .unwrap();
        assert!(!c.rules.trace);

        // A trace switch is on or off, never a guess; a number is a number.
        for (var, bad) in [
            ("MQTTD_RULES_TRACE", "maybe"),
            ("MQTTD_RULES_SYS_INTERVAL", "soon"),
            ("MQTTD_RULES_TRACE_RATE", "-1"),
        ] {
            let err = Config::default()
                .overlay_from(getter(&[(var, bad)]))
                .expect_err("an unparseable value must not be ignored");
            assert!(err.to_string().contains(var), "{err}");
        }
    }

    /// ADR 0086 D13, D8: `jq` is off unless switched on; `jq/2`'s timeout is EMQX's ten
    /// seconds; jq sees no environment variable unless it is listed by name.
    #[test]
    fn the_jq_keys_load_from_file_and_environment() {
        let d = Config::default().rules;
        assert_eq!(
            (d.jq, d.jq_default_timeout_ms, d.jq_env.len()),
            (false, 10_000, 0),
            "off, EMQX's default timeout, an empty environment"
        );
        let c = Config::from_toml(
            "[rules]\njq = true\njq_default_timeout_ms = 250\njq_env = [\"SITE\", \"REGION\"]\n\
             [durable]\nallow_ephemeral = true\n",
        )
        .unwrap();
        assert!(c.rules.jq);
        assert_eq!(c.rules.jq_default_timeout_ms, 250);
        assert_eq!(c.rules.jq_env, vec!["SITE", "REGION"]);

        let mut c = Config::default();
        c.overlay_from(getter(&[
            ("MQTTD_RULES_JQ", "on"),
            ("MQTTD_RULES_JQ_DEFAULT_TIMEOUT_MS", "0"),
            ("MQTTD_RULES_JQ_ENV", "SITE, REGION,"),
        ]))
        .unwrap();
        assert!(c.rules.jq);
        assert_eq!(c.rules.jq_default_timeout_ms, 0);
        assert_eq!(c.rules.jq_env, vec!["SITE", "REGION"]);

        for (var, bad) in [
            ("MQTTD_RULES_JQ", "compiled"),
            ("MQTTD_RULES_JQ_DEFAULT_TIMEOUT_MS", "10s"),
            ("MQTTD_RULES_JQ_DEFAULT_TIMEOUT_MS", "-1"),
        ] {
            let err = Config::default()
                .overlay_from(getter(&[(var, bad)]))
                .expect_err("an unparseable value must not be ignored");
            assert!(err.to_string().contains(var), "{err}");
        }
        // A list of names, never of NAME=value pairs: a value belongs in the environment.
        for bad in ["[\"SITE=plant-7\"]", "[\"\"]"] {
            let err = Config::from_toml(&format!(
                "[rules]\njq_env = {bad}\n[durable]\nallow_ephemeral = true\n"
            ))
            .expect_err("not a variable's name");
            assert!(err.to_string().contains("MQTTD_RULES_JQ_ENV"), "{err}");
        }
    }

    /// ADR 0086 D8, D9: a module declared in the rules file sees no environment
    /// variable unless the broker's own configuration lists it by name.
    #[test]
    fn the_rule_state_ceiling_loads_from_file_and_environment() {
        assert_eq!(Config::default().rules.state_max_bytes, 256 << 20);
        let c = Config::from_toml(
            "[rules]\nstate_max_bytes = 1048576\n[durable]\nallow_ephemeral = true\n",
        )
        .unwrap();
        assert_eq!(c.rules.state_max_bytes, 1 << 20);
        let mut c = Config::default();
        c.overlay_from(getter(&[("MQTTD_RULES_STATE_MAX_BYTES", "0")]))
            .unwrap();
        assert_eq!(c.rules.state_max_bytes, 0, "0 switches rule state off");
        let err = Config::default()
            .overlay_from(getter(&[("MQTTD_RULES_STATE_MAX_BYTES", "64MiB")]))
            .expect_err("a number of bytes");
        assert!(
            err.to_string().contains("MQTTD_RULES_STATE_MAX_BYTES"),
            "{err}"
        );
    }

    #[test]
    fn the_functions_env_key_loads_from_file_and_environment() {
        assert!(Config::default().rules.functions_env.is_empty());
        let c = Config::from_toml(
            "[rules]\nfunctions_env = [\"SITE\"]\n[durable]\nallow_ephemeral = true\n",
        )
        .unwrap();
        assert_eq!(c.rules.functions_env, vec!["SITE"]);
        assert!(c.rules.jq_env.is_empty(), "a list of its own");
        let mut c = Config::default();
        c.overlay_from(getter(&[("MQTTD_RULES_FUNCTIONS_ENV", "SITE, REGION,")]))
            .unwrap();
        assert_eq!(c.rules.functions_env, vec!["SITE", "REGION"]);
        for bad in ["[\"SITE=plant-7\"]", "[\"\"]"] {
            let err = Config::from_toml(&format!(
                "[rules]\nfunctions_env = {bad}\n[durable]\nallow_ephemeral = true\n"
            ))
            .expect_err("not a variable's name");
            assert!(
                err.to_string().contains("MQTTD_RULES_FUNCTIONS_ENV"),
                "{err}"
            );
        }
    }

    /// ADR 0086 (amendment of 2026-10-11): the ceiling on one call of a sandboxed
    /// function is EMQX's ten seconds unless set, has a range, and nothing the
    /// configuration gives `jq/2` may be above it: the error names both keys.
    #[test]
    fn the_function_ceiling_loads_has_a_range_and_bounds_the_jq_default_timeout() {
        let toml = |rules: &str| format!("[rules]\n{rules}\n[durable]\nallow_ephemeral = true\n");
        assert_eq!(Config::default().rules.function_max_ms, 10_000);
        let c = Config::from_toml(&toml("function_max_ms = 250\njq_default_timeout_ms = 250"))
            .expect("a default timeout equal to the ceiling fits under it");
        assert_eq!(c.rules.function_max_ms, 250);
        let mut c = Config::default();
        c.overlay_from(getter(&[("MQTTD_RULES_FUNCTION_MAX_MS", "600000")]))
            .unwrap();
        assert_eq!(c.rules.function_max_ms, 600_000);
        Config::from_toml(&toml("function_max_ms = 600000\njq = true"))
            .expect("the largest ceiling");
        let err = Config::default()
            .overlay_from(getter(&[("MQTTD_RULES_FUNCTION_MAX_MS", "10s")]))
            .expect_err("a number of milliseconds");
        assert!(
            err.to_string().contains("MQTTD_RULES_FUNCTION_MAX_MS"),
            "{err}"
        );
        for bad in ["0", "600001"] {
            let err = Config::from_toml(&toml(&format!(
                "function_max_ms = {bad}\njq_default_timeout_ms = 0"
            )))
            .expect_err("outside the range");
            assert_eq!(
                err.to_string(),
                format!(
                    "invalid configuration: rules.function_max_ms (MQTTD_RULES_FUNCTION_MAX_MS) must \
                     be 1..=600000 milliseconds, got {bad}"
                )
            );
        }
        // With `jq` on, lowering the ceiling under the default timeout of `jq/2` is
        // refused too: the operator who wants a low ceiling says what `jq/2` gets
        // under it. With `jq` off there is no `jq/2` to give anything.
        Config::from_toml(&toml("function_max_ms = 500")).expect("jq is off");
        for rules in [
            "jq = true\nfunction_max_ms = 500",
            "jq = true\nfunction_max_ms = 500\njq_default_timeout_ms = 501",
            "jq = true\njq_default_timeout_ms = 10001",
        ] {
            let err = Config::from_toml(&toml(rules)).expect_err("more than the ceiling");
            let text = err.to_string();
            assert!(
                text.contains("rules.jq_default_timeout_ms (MQTTD_RULES_JQ_DEFAULT_TIMEOUT_MS)")
                    && text.contains("rules.function_max_ms (MQTTD_RULES_FUNCTION_MAX_MS)")
                    && text.contains("lower the first or raise the second"),
                "{rules}: {text}"
            );
        }
    }

    /// ADR 0084: the statistics interval and the trace rate are refused outside their
    /// ranges, at startup, in `--check-config` and in a reload's precheck alike.
    #[test]
    fn the_rules_watch_ranges_are_refused_outside_their_bounds() {
        let toml = |key: &str, v: &str| {
            format!("[rules]\n{key} = {v}\n[durable]\nallow_ephemeral = true\n")
        };
        for (key, bad, named) in [
            ("sys_interval_secs", "3601", "MQTTD_RULES_SYS_INTERVAL"),
            ("trace_rate", "0", "MQTTD_RULES_TRACE_RATE"),
            ("trace_rate", "1001", "MQTTD_RULES_TRACE_RATE"),
            (
                "state_expiry_per_sec",
                "0",
                "MQTTD_RULES_STATE_EXPIRY_PER_SEC",
            ),
            (
                "state_expiry_per_sec",
                "100001",
                "MQTTD_RULES_STATE_EXPIRY_PER_SEC",
            ),
        ] {
            let err = Config::from_toml(&toml(key, bad)).expect_err("must be refused");
            assert!(err.to_string().contains(named), "{key} = {bad}: {err}");
        }
        for (key, good) in [
            ("sys_interval_secs", "0"),
            ("sys_interval_secs", "1"),
            ("sys_interval_secs", "3600"),
            ("trace_rate", "1"),
            ("trace_rate", "1000"),
            ("state_expiry_per_sec", "1"),
            ("state_expiry_per_sec", "100000"),
        ] {
            assert!(
                Config::from_toml(&toml(key, good)).is_ok(),
                "{key} = {good} is inside the range"
            );
        }
    }

    /// ADR 0084: the statistics and the trace publish on `$SYS/brokers/<node>/…`, so with
    /// either on the node id must be one topic level; with both off any id still boots.
    #[test]
    fn rule_statistics_and_trace_need_a_node_id_that_is_one_topic_level() {
        let mut c = Config::default();
        c.node.data_dir = Some("/var/lib/mqttd".into());
        for id in ["a/b", "a+", "#", "a\0b", ""] {
            c.node.id = id.into();
            c.rules.sys_interval_secs = 0;
            c.rules.trace = false;
            assert!(c.validate().is_ok(), "{id:?} is fine while both are off");
            c.rules.sys_interval_secs = 2;
            let err = c.validate().expect_err("statistics need a topic-level id");
            assert!(err.to_string().contains("node.id"), "{id:?}: {err}");
            c.rules.sys_interval_secs = 0;
            c.rules.trace = true;
            let err = c.validate().expect_err("the trace needs a topic-level id");
            assert!(
                err.to_string().contains("single topic level"),
                "{id:?}: {err}"
            );
        }
        for id in ["node-local", "n1", "$weird but one level"] {
            c.node.id = id.into();
            c.rules.sys_interval_secs = 2;
            c.rules.trace = true;
            assert!(c.validate().is_ok(), "{id:?} is one topic level");
        }
    }

    /// ADR 0084: rules are written through the admin API, so writers without the admin
    /// listener could never write — refused, like every inert setting.
    #[test]
    fn rules_writers_need_the_admin_listener() {
        let mut c = Config::default();
        c.node.data_dir = Some("/var/lib/mqttd".into());
        c.rules.admin_writers = vec!["CN=rules-ui".into()];
        let err = c.validate().expect_err("writers without an admin API");
        assert!(
            err.to_string().contains("MQTTD_RULES_ADMIN_WRITERS"),
            "{err}"
        );
        c.admin.bind = Some("0.0.0.0:9443".into());
        c.admin.cert = Some("cert.pem".into());
        c.admin.key = Some("key.pem".into());
        c.admin.client_ca = Some("ca.pem".into());
        c.admin.operators = vec!["CN=rules-ui".into()];
        assert!(c.validate().is_ok());
        c.rules.admin_writers.clear();
        c.admin.bind = None;
        assert!(c.validate().is_ok(), "no writers = writes off, valid");
    }

    /// Issue #230 / ADR 0058 T4: the refusal lists EVERY unknown key at once —
    /// first-error-only made fixing a rolled-back fleet's config a guess loop.
    #[test]
    fn the_refusal_lists_all_unknown_keys() {
        let err = Config::from_toml("[security]\nallow_anonymus = true\nfuture_knob = 1\n")
            .expect_err("unknown keys must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("security.allow_anonymus") && msg.contains("security.future_knob"),
            "{msg}"
        );
    }

    /// Issue #230 / ADR 0058 T4, the rollback shape: a config written for a NEWER
    /// broker (a key this binary has never heard of) boots an OLDER binary when the
    /// warn posture is set — in the file itself, or by the env layer — with the
    /// ignored keys reported for loud logging. Type mismatches still always fail.
    #[test]
    fn warn_mode_boots_a_newer_config_and_reports_the_ignored_keys() {
        // The knob in the file: the newer config ships its own skew posture.
        let c = Config::from_toml(
            "[runtime]\nconfig_unknown_keys = \"warn\"\n[durable]\nallow_ephemeral = true\n\
             knob_from_the_future = 7\n",
        )
        .expect("warn mode must boot a newer config");
        assert_eq!(c.ignored_keys, vec!["durable.knob_from_the_future"]);
        // The env layer wins even when the file says nothing.
        let c = Config::parse_toml(
            "[durable]\nknob_from_the_future = 7\n",
            Some(super::UnknownConfigKeys::Warn),
        )
        .expect("the env policy must apply to the file parse");
        assert_eq!(c.ignored_keys, vec!["durable.knob_from_the_future"]);
        // A type mismatch is never ignorable — it is not an unknown key.
        assert!(Config::parse_toml(
            "[durable]\nlease_voters = \"three\"\n",
            Some(super::UnknownConfigKeys::Warn)
        )
        .is_err());
        // And a bad env value is a loud error, not a silent default.
        assert!(super::parse_unknown_keys_policy("wran").is_err());
    }

    #[test]
    fn an_unknown_top_level_table_is_rejected() {
        let err = Config::from_toml("[nonsense]\nx = 1\n").expect_err("unknown table rejected");
        assert!(matches!(err, super::ConfigError::Parse(_)));
    }

    #[test]
    fn a_type_mismatch_is_rejected() {
        let err = Config::from_toml("[durable]\nlease_voters = \"three\"\n")
            .expect_err("string for an int must be rejected");
        assert!(matches!(err, super::ConfigError::Parse(_)));
    }

    #[test]
    fn out_of_range_values_are_rejected() {
        assert!(Config::from_toml("[durable]\nlease_voters = 0\n").is_err());
        assert!(Config::from_toml("[runtime]\nready_min_members = 0\n").is_err());
        // 0 would refuse every durable write unconditionally; "no floor" is 1 (#167).
        assert!(Config::from_toml("[durable]\nmin_replicas = 0\n").is_err());
        // Only the exact word `majority` is a valid non-numeric floor (issue #239) —
        // a plausible-sounding synonym must not silently become some other posture.
        assert!(Config::from_toml("[durable]\nmin_replicas = \"quorum\"\n").is_err());
        // shutdown_grace_secs = 0 is *valid* (drain immediately) — not out of range.
        assert!(Config::from_toml(
            "[runtime]\nshutdown_grace_secs = 0\n[durable]\nallow_ephemeral = true\n"
        )
        .is_ok());
    }

    /// ADR 0080: `durable.replicas` is the factor a new cluster is founded with —
    /// 2 to 7 copies — and an absolute write floor above it could never be met.
    #[test]
    fn the_replication_factor_is_bounded_and_bounds_the_floor() {
        let base = "[durable]\nallow_ephemeral = true\n";
        assert_eq!(Config::from_toml(base).unwrap().durable.replicas, 2);
        for r in 2..=7 {
            let c = Config::from_toml(&format!("{base}replicas = {r}\n"))
                .unwrap_or_else(|e| panic!("replicas = {r} is valid: {e:?}"));
            assert_eq!(c.durable.replicas, r);
        }
        for bad in [0, 1, 8] {
            assert!(
                Config::from_toml(&format!("{base}replicas = {bad}\n")).is_err(),
                "replicas = {bad} must be refused"
            );
        }
        assert!(Config::from_toml(&format!("{base}replicas = 2\nmin_replicas = 3\n")).is_err());
        assert!(Config::from_toml(&format!("{base}replicas = 2\nmin_replicas = 2\n")).is_ok());
        assert!(Config::from_toml(&format!(
            "{base}replicas = 2\nmin_replicas = \"majority\"\n"
        ))
        .is_ok());
        // The env spelling (`MQTTD_REPLICAS`) overlays the file; overlay parses, and
        // validation (what startup, --check-config and reload run) refuses a bad one.
        let env = |v: &'static str| {
            let mut c = Config::from_toml(base).unwrap();
            c.overlay_from(|k| (k == "MQTTD_REPLICAS").then(|| v.to_string()))
                .map(|()| c)
        };
        assert_eq!(env("2").unwrap().durable.replicas, 2);
        assert!(env("two").is_err(), "a non-number is loud");
        assert!(
            env("9").unwrap().validate().is_err(),
            "out of range is refused"
        );
    }

    /// Issue #241 — the four per-subscriber in-memory bounds are refused out of range in
    /// `validate()`, which is what makes startup, `--check-config` and the reload
    /// precheck all covered by construction (they each run `validate()`; there is
    /// deliberately no separate startup-only check).
    #[test]
    fn a_zero_write_stall_bound_is_refused() {
        // Issue #1117: 0 would close a client the moment the broker had a byte for it.
        let base =
            || Config::from_toml("[durable]\nallow_ephemeral = true\n").expect("base parses");
        let mut c = base();
        c.limits.write_stall_keepalives = Some(0);
        assert!(c.validate().is_err());
        let mut c = base();
        c.limits.write_stall_timeout_secs = Some(0);
        assert!(c.validate().is_err());
        let mut c = base();
        c.limits.write_stall_keepalives = Some(1);
        c.limits.write_stall_timeout_secs = Some(1);
        assert!(c.validate().is_ok());
    }

    #[test]
    fn the_new_per_subscriber_bounds_are_refused_out_of_range() {
        let cfg = |body: &str| {
            let mut c =
                Config::from_toml("[durable]\nallow_ephemeral = true\n").expect("base parses");
            let extra: super::Limits =
                toml::from_str(body).expect("the limits fragment must parse");
            c.limits = super::Limits {
                max_backlog_messages: extra.max_backlog_messages,
                max_backlog_bytes: extra.max_backlog_bytes,
                max_outbound_bytes: extra.max_outbound_bytes,
                max_inflight_messages: extra.max_inflight_messages,
                ..c.limits
            };
            c
        };

        // A zero count is refused, and the message says WHY there is no unbounded
        // setting — an operator reaching for 0 wants "off", and off does not exist here.
        let err = cfg("max_backlog_messages = 0")
            .validate()
            .expect_err("0 must be refused");
        let msg = err.to_string();
        assert!(msg.contains("max_backlog_messages"), "{msg}");
        assert!(msg.contains("ADR 0012"), "{msg}");
        assert!(cfg("max_backlog_messages = 10000001").validate().is_err());
        // Both boundaries accept.
        assert!(cfg("max_backlog_messages = 1").validate().is_ok());
        assert!(cfg("max_backlog_messages = 10000000").validate().is_ok());

        // A byte cap below one message is a mistake, not a tight budget.
        for field in ["max_backlog_bytes", "max_outbound_bytes"] {
            let err = cfg(&format!("{field} = 1024"))
                .validate()
                .expect_err("a sub-4096 byte cap must be refused");
            assert!(err.to_string().contains(field), "{err}");
            assert!(cfg(&format!("{field} = 4096")).validate().is_ok());
        }

        // The in-flight ceiling: 0 could never put a QoS>0 message on the wire, and
        // 65 535 (the protocol maximum) is the top of the range.
        assert!(cfg("max_inflight_messages = 0").validate().is_err());
        assert!(cfg("max_inflight_messages = 1").validate().is_ok());
        assert!(cfg("max_inflight_messages = 65535").validate().is_ok());
        // Above u16 the TOML does not even deserialise — the type is the check.
        assert!(toml::from_str::<super::Limits>("max_inflight_messages = 65536").is_err());

        // And the unset shape — every deployment that changes nothing — validates.
        assert!(cfg("").validate().is_ok());
    }

    /// Issue #239 — the min-replicas write floor is ON by default, as the *derived*
    /// majority posture (`"majority"`), and an explicit integer still sets #167's
    /// absolute floor. Both spellings come from TOML and from the env.
    #[test]
    fn min_replicas_defaults_to_the_derived_majority_floor_and_accepts_explicit_floors() {
        assert_eq!(
            Config::default().durable.min_replicas,
            super::MinReplicas::Majority,
            "the shipped default must be the derived majority floor, not 1"
        );
        let c = Config::from_toml("[durable]\nallow_ephemeral = true\nmin_replicas = 2\n").unwrap();
        assert_eq!(c.durable.min_replicas, super::MinReplicas::Count(2));
        let c =
            Config::from_toml("[durable]\nallow_ephemeral = true\nmin_replicas = \"majority\"\n")
                .unwrap();
        assert_eq!(c.durable.min_replicas, super::MinReplicas::Majority);
        // The opt-out is still spelled 1.
        let c = Config::from_toml("[durable]\nallow_ephemeral = true\nmin_replicas = 1\n").unwrap();
        assert_eq!(c.durable.min_replicas, super::MinReplicas::Count(1));

        let env = |v: &'static str| {
            let mut c = Config::default();
            c.overlay_from(|k| (k == "MQTTD_MIN_REPLICAS").then(|| v.to_string()))
                .map(|()| c.durable.min_replicas)
        };
        assert_eq!(env("3").unwrap(), super::MinReplicas::Count(3));
        assert_eq!(env("majority").unwrap(), super::MinReplicas::Majority);
        assert_eq!(env("MAJORITY").unwrap(), super::MinReplicas::Majority);
        assert!(env("sometimes").is_err(), "a bad env word must be loud");
        assert!(env("0").is_err(), "0 is not a floor");

        // Display round-trips into logs and error text.
        assert_eq!(super::MinReplicas::Majority.to_string(), "majority");
        assert_eq!(super::MinReplicas::Count(2).to_string(), "2");
    }

    #[test]
    fn a_crl_without_its_ca_is_rejected() {
        let err =
            Config::from_toml("[tls]\ncrl = \"/etc/crl.pem\"\n").expect_err("crl needs client_ca");
        assert!(matches!(err, super::ConfigError::Invalid(_)));
    }

    #[test]
    fn a_bad_enum_value_is_rejected() {
        assert!(Config::from_toml("[cluster.swim]\nsigned = \"maybe\"\n").is_err());
        assert!(Config::from_toml("[limits]\nqueue_overflow = \"drop-middle\"\n").is_err());
        assert!(Config::from_toml("[limits]\nbacklog_overflow = \"reject-newest\"\n").is_err());
        for bad in ["1.5", "1.4.0", "1", "new"] {
            // Otherwise valid, so the refusal is this field's and not the store's.
            let err = Config::from_toml(&format!(
                "[limits]\ndefaults = \"{bad}\"\n[durable]\nallow_ephemeral = true\n"
            ))
            .expect_err(bad);
            assert!(err.to_string().contains("limits.defaults"), "{bad}: {err}");
        }
        for ok in ["1.3", "1.4"] {
            let cfg = Config::from_toml(&format!(
                "[limits]\ndefaults = \"{ok}\"\n[durable]\nallow_ephemeral = true\n"
            ))
            .expect("a valid limits.defaults");
            assert_eq!(cfg.limits.defaults.as_deref(), Some(ok));
        }
        for ok in ["drop-oldest", "read-back"] {
            let cfg = Config::from_toml(&format!(
                "[limits]\nbacklog_overflow = \"{ok}\"\n[durable]\nallow_ephemeral = true\n"
            ))
            .expect("a valid backlog_overflow");
            assert_eq!(cfg.limits.backlog_overflow.as_deref(), Some(ok));
        }
        assert!(Config::from_toml(
            "[limits]\nqueue_overflow = \"reject-newest\"\n[durable]\nallow_ephemeral = true\n"
        )
        .is_ok());
    }

    // --- ADR 0046 T2: env overlay + precedence ---

    /// Build a getter from key→value pairs, for injecting an environment without touching
    /// the real process env.
    fn getter<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |k| {
            pairs
                .iter()
                .find(|(kk, _)| *kk == k)
                .map(|(_, v)| (*v).to_string())
        }
    }

    #[test]
    fn env_overlay_wins_over_the_file() {
        // File sets node id + lease voters; env overrides both (env is the higher layer).
        let mut c = Config::from_toml(
            "[node]\nid = \"from-file\"\n[durable]\nallow_ephemeral = true\nlease_voters = 3\n",
        )
        .unwrap();
        c.overlay_from(getter(&[
            ("MQTTD_NODE_ID", "from-env"),
            ("MQTTD_LEASE_VOTERS", "5"),
        ]))
        .unwrap();
        assert_eq!(c.node.id, "from-env");
        assert_eq!(c.durable.lease_voters, 5);
    }

    /// The watermark poll is the operator's detection-lag knob (issue #243), so a
    /// nonsensical value must be a startup error rather than a silently useless
    /// watcher: `0` would spin, and a watermark sampled less often than every five
    /// minutes is decoration. `validate()` is the single refusal point, which is what
    /// makes it cover startup, `--check-config` and the reload precheck alike.
    #[test]
    fn the_watermark_poll_is_bounded_between_one_second_and_five_minutes() {
        let toml = |v: &str| {
            format!("[limits]\nwatermark_poll_secs = {v}\n[durable]\nallow_ephemeral = true\n")
        };
        for bad in ["0", "301", "86400"] {
            let err = Config::from_toml(&toml(bad)).expect_err("must be refused");
            assert!(
                err.to_string()
                    .contains("watermark_poll_secs must be between 1 and 300"),
                "the error must name the field and the range: {err}"
            );
        }
        for good in ["1", "10", "300"] {
            assert!(
                Config::from_toml(&toml(good)).is_ok(),
                "{good} is inside the range"
            );
        }
        assert_eq!(
            Config::default().limits.watermark_poll_secs,
            10,
            "the default cadence is the one the docs and the ADR quote"
        );
    }

    /// Env → config for the poll knob, plus the numeric-parse refusal. The count and
    /// `distinct_value` companions live in the two sweep tests below; this one pins the
    /// value itself.
    #[test]
    fn the_watermark_poll_overlays_from_the_environment() {
        let mut c = Config::default();
        c.overlay_from(getter(&[("MQTTD_WATERMARK_POLL", "3")]))
            .unwrap();
        assert_eq!(c.limits.watermark_poll_secs, 3);
        let mut c = Config::default();
        let err = c
            .overlay_from(getter(&[("MQTTD_WATERMARK_POLL", "soon")]))
            .expect_err("a non-numeric cadence must not be ignored");
        assert!(
            err.to_string().contains("MQTTD_WATERMARK_POLL"),
            "the error must name the variable: {err}"
        );
    }

    /// Issue #670: requiring both factors is refused when it could never apply — no client
    /// CA (no certificate is ever verified) or no password verifier (no password could
    /// pass) — and accepted with either verifier.
    #[test]
    fn requiring_both_factors_needs_a_client_ca_and_a_password_verifier() {
        let flag = "[durable]\nallow_ephemeral = true\n";
        let invalid = |toml: &str| match Config::from_toml(&format!("{toml}{flag}")) {
            Err(super::ConfigError::Invalid(m)) => m,
            other => panic!("expected a validation error for:\n{toml}\ngot {other:?}"),
        };
        let m = invalid(
            "[security]\nrequire_password_with_certificate = true\n\
             password_file = \"/etc/mqttd/passwd\"\n",
        );
        assert!(m.contains("requires tls.client_ca"), "{m}");
        let m = invalid(
            "[tls]\nclient_ca = \"/etc/mqttd/ca.pem\"\n\
             [security]\nrequire_password_with_certificate = true\n",
        );
        assert!(m.contains("requires a password verifier"), "{m}");
        for verifier in [
            "password_file = \"/etc/mqttd/passwd\"\n",
            "[security.http_auth]\nurl = \"https://auth.example/mqtt\"\n",
        ] {
            let toml = format!(
                "[tls]\nclient_ca = \"/etc/mqttd/ca.pem\"\n\
                 [security]\nrequire_password_with_certificate = true\n{verifier}{flag}"
            );
            let c = Config::from_toml(&toml).unwrap_or_else(|e| panic!("{toml}: {e}"));
            assert!(c.security.require_password_with_certificate);
        }
        // Off by default, and the env overlay's off-spellings keep it off.
        assert!(!Config::default().security.require_password_with_certificate);
        for (v, want) in [("1", true), ("true", true), ("0", false), ("off", false)] {
            let mut c = Config::default();
            c.overlay_from(getter(&[("MQTTD_REQUIRE_PASSWORD_WITH_CERTIFICATE", v)]))
                .unwrap();
            assert_eq!(c.security.require_password_with_certificate, want, "{v}");
        }
    }

    /// Issue #669: each listener's anonymous override is tri-state — unset inherits
    /// `security.allow_anonymous` — parses from TOML, and from the env only as an explicit
    /// on/off (a typo in a security toggle is an error, not a guess).
    #[test]
    fn per_listener_anonymous_overrides_are_tri_state() {
        let c = Config::default();
        assert_eq!(
            c.listeners.plaintext_allow_anonymous, None,
            "unset = inherit"
        );
        let c = Config::from_toml(
            "[listeners]\nplaintext_allow_anonymous = true\ntls_allow_anonymous = false\n\
             [durable]\nallow_ephemeral = true\n",
        )
        .unwrap();
        assert_eq!(c.listeners.plaintext_allow_anonymous, Some(true));
        assert_eq!(c.listeners.tls_allow_anonymous, Some(false));
        assert_eq!(c.listeners.ws_allow_anonymous, None);
        for (v, want) in [("1", true), ("yes", true), ("off", false), ("FALSE", false)] {
            let mut c = Config::default();
            c.overlay_from(getter(&[("MQTTD_WSS_ALLOW_ANONYMOUS", v)]))
                .unwrap();
            assert_eq!(c.listeners.wss_allow_anonymous, Some(want), "{v}");
        }
        let err = Config::default()
            .overlay_from(getter(&[("MQTTD_QUIC_ALLOW_ANONYMOUS", "maybe")]))
            .unwrap_err();
        assert!(
            err.to_string().contains("MQTTD_QUIC_ALLOW_ANONYMOUS"),
            "{err}"
        );
    }

    #[test]
    fn per_var_boolean_conventions_are_honoured() {
        // MQTTD_ALLOW_ANONYMOUS: *any* value means "on" (the footgun a naive flatten hits).
        let mut c = Config::default();
        c.overlay_from(getter(&[("MQTTD_ALLOW_ANONYMOUS", "0")]))
            .unwrap();
        assert!(c.security.allow_anonymous, "any value enables anonymous");

        // MQTTD_DURABLE_SESSIONS: 0/false/off/no = off, anything else = on.
        for (v, want) in [
            ("0", false),
            ("false", false),
            ("OFF", false),
            ("no", false),
            ("1", true),
            ("yes", true),
        ] {
            let mut c = Config::default();
            c.overlay_from(getter(&[("MQTTD_DURABLE_SESSIONS", v)]))
                .unwrap();
            assert_eq!(c.durable.enabled, want, "MQTTD_DURABLE_SESSIONS={v:?}");
        }
    }

    /// The re-found guard is ON by default and takes the same falsey vocabulary. It must
    /// be reachable by ENV specifically: the escape hatch is used mid-incident, when
    /// editing a mounted config and rolling the pod is the thing you cannot do.
    #[test]
    fn the_refound_guard_defaults_on_and_env_can_disable_it() {
        assert!(
            Config::default().cluster.refound_guard,
            "a node must not serve from an empty store after re-founding unless told to"
        );
        for (v, want) in [
            ("0", false),
            ("false", false),
            ("OFF", false),
            ("no", false),
            ("1", true),
            ("yes", true),
        ] {
            let mut c = Config::default();
            c.overlay_from(getter(&[("MQTTD_REFOUND_GUARD", v)]))
                .unwrap();
            assert_eq!(c.cluster.refound_guard, want, "MQTTD_REFOUND_GUARD={v:?}");
        }
        // And from the file, for a deliberate, reviewed opt-out.
        let c = Config::from_toml(
            "[cluster]\nrefound_guard = false\n[durable]\nallow_ephemeral = true\n",
        )
        .unwrap();
        assert!(!c.cluster.refound_guard);
    }

    /// Issue #613: `MQTTD_SHARED_LOCAL_BIAS` turns `MQTTD_SHARED_PREFER_LOCAL`'s on/off
    /// into a fraction. It is the first fraction on the MQTTD_* surface, so this pins
    /// the three decisions that make it safe: the default is EXACTLY today's behaviour,
    /// it is stored as integer per mille (no float on the selection hot path, and
    /// `Cluster`/`Config` keep `Eq`), and an out-of-range value is REFUSED rather than
    /// clamped — a knob that moves where messages go must not accept "50" meaning 50%
    /// and quietly deliver 5%.
    #[test]
    fn the_shared_local_bias_is_a_fraction_stored_as_permille() {
        assert_eq!(
            Config::default().cluster.shared_local_bias_permille,
            1000,
            "the default must reproduce prefer-local exactly, or this is a silent \
             distribution change on upgrade"
        );
        for (v, want) in [
            ("1.0", 1000),
            ("1", 1000),
            ("0.5", 500),
            ("0.125", 125),
            ("0", 0),
        ] {
            let mut c = Config::default();
            c.overlay_from(getter(&[("MQTTD_SHARED_LOCAL_BIAS", v)]))
                .unwrap_or_else(|e| panic!("MQTTD_SHARED_LOCAL_BIAS={v:?}: {e}"));
            assert_eq!(c.cluster.shared_local_bias_permille, want, "bias={v:?}");
        }
        // Refused, not clamped — including the two floats that are neither in nor out
        // of range by comparison (NaN, inf), which the range test rejects for free.
        for bad in ["1.5", "-0.1", "50", "half", "nan", "inf"] {
            let mut c = Config::default();
            let err = c
                .overlay_from(getter(&[("MQTTD_SHARED_LOCAL_BIAS", bad)]))
                .expect_err("an out-of-range bias must stop startup");
            assert!(
                err.to_string().contains("MQTTD_SHARED_LOCAL_BIAS"),
                "{bad:?}: the error must name the variable: {err}"
            );
            assert_eq!(
                c.cluster.shared_local_bias_permille, 1000,
                "{bad:?}: a refused value must not have been half-applied"
            );
        }
        // The TOML path sets the stored per-mille field directly, so `validate()` is
        // what keeps a file from smuggling in a value the env parser would refuse.
        let flag = "\n[durable]\nallow_ephemeral = true\n";
        let c = Config::from_toml(&format!(
            "[cluster]\nshared_local_bias_permille = 250{flag}"
        ))
        .expect("an in-range per-mille value is valid from a file");
        assert_eq!(c.cluster.shared_local_bias_permille, 250);
        let err = Config::from_toml(&format!(
            "[cluster]\nshared_local_bias_permille = 5000{flag}"
        ))
        .expect_err("out of range must be refused, not clamped");
        assert!(
            err.to_string().contains("shared_local_bias_permille"),
            "the error must name the field: {err}"
        );
        // The older boolean folds in: prefer-local off IS bias 0, so the hub consults
        // one number and the two knobs can never disagree.
        let mut c = Config::default();
        assert_eq!(c.cluster.effective_shared_local_bias_permille(), 1000);
        c.cluster.shared_prefer_local = false;
        assert_eq!(
            c.cluster.effective_shared_local_bias_permille(),
            0,
            "MQTTD_SHARED_PREFER_LOCAL=0 must fold in as bias 0"
        );
        c.cluster.shared_prefer_local = true;
        c.cluster.shared_local_bias_permille = 0;
        assert_eq!(c.cluster.effective_shared_local_bias_permille(), 0);
    }

    #[test]
    fn comma_lists_and_the_domain_map_parse() {
        let mut c = Config::default();
        c.overlay_from(getter(&[
            ("MQTTD_PEERS", "a:1, b:2 ,c:3"),
            ("MQTTD_SWIM_SEEDS", "s1:7946,s2:7946"),
            ("MQTTD_FAILURE_DOMAINS", "n1=rack-a, n2=rack-b"),
        ]))
        .unwrap();
        assert_eq!(c.cluster.peers, vec!["a:1", "b:2", "c:3"]);
        assert_eq!(c.cluster.swim.seeds.len(), 2);
        assert_eq!(
            c.node.failure_domains.get("n1").map(String::as_str),
            Some("rack-a")
        );
        assert_eq!(
            c.node.failure_domains.get("n2").map(String::as_str),
            Some("rack-b")
        );
    }

    #[test]
    fn a_bad_numeric_env_value_is_a_located_error() {
        let mut c = Config::default();
        let err = c
            .overlay_from(getter(&[("MQTTD_LEASE_VOTERS", "five")]))
            .expect_err("non-numeric must fail");
        match err {
            super::ConfigError::Invalid(m) => assert!(m.contains("MQTTD_LEASE_VOTERS")),
            super::ConfigError::Parse(m) => panic!("wrong error kind: {m}"),
        }
    }

    /// ADR 0073: `MQTTD_OWNERSHIP_DOMAIN` accepts exactly "members" (the default)
    /// and "voters" (the escape hatch); anything else is refused naming the values.
    #[test]
    fn ownership_domain_parses_both_values_and_refuses_others() {
        let mut c = Config::default();
        c.overlay_from(getter(&[("MQTTD_OWNERSHIP_DOMAIN", "voters")]))
            .unwrap();
        assert_eq!(c.durable.ownership_domain, super::OwnershipDomain::Voters);
        c.overlay_from(getter(&[("MQTTD_OWNERSHIP_DOMAIN", "members")]))
            .unwrap();
        assert_eq!(c.durable.ownership_domain, super::OwnershipDomain::Members);
        let err = Config::default()
            .overlay_from(getter(&[("MQTTD_OWNERSHIP_DOMAIN", "domains")]))
            .expect_err("an unknown domain must be refused");
        let msg = err.to_string();
        assert!(msg.contains("members") && msg.contains("voters"), "{msg}");
        // And the TOML side round-trips the same enum.
        let c = Config::from_toml(
            "[node]\ndata_dir = \"/tmp/x\"\n[durable]\nownership_domain = \"voters\"\n",
        )
        .unwrap();
        assert_eq!(c.durable.ownership_domain, super::OwnershipDomain::Voters);
    }

    #[test]
    fn an_unset_env_leaves_file_and_defaults_intact() {
        // Overlaying an empty environment changes nothing.
        let base = Config::from_toml(
            "[node]\nid = \"keep\"\n[limits]\nmax_connections = 42\n\
                 [durable]\nallow_ephemeral = true\n",
        )
        .unwrap();
        let mut c = base.clone();
        c.overlay_from(getter(&[])).unwrap();
        assert_eq!(c, base);
    }

    /// A value guaranteed to *differ from the default* for `var`, so overlaying it alone must
    /// mutate the config. Booleans/enums need a specific opposite-of-default value; numerics need
    /// a parseable one; everything else takes an arbitrary non-empty string.
    fn distinct_value(var: &str) -> &'static str {
        match var {
            // Data-safe defaults are ON, so only a falsey value *changes* them; the per-listener
            // anonymous overrides are tri-state (unset = inherit), so any explicit value does.
            "MQTTD_DURABLE_SESSIONS"
            | "MQTTD_REFOUND_GUARD"
            | "MQTTD_SHARED_PREFER_LOCAL"
            | "MQTTD_TLS_ALLOW_ANONYMOUS"
            | "MQTTD_PLAINTEXT_ALLOW_ANONYMOUS"
            | "MQTTD_WS_ALLOW_ANONYMOUS"
            | "MQTTD_WSS_ALLOW_ANONYMOUS"
            | "MQTTD_QUIC_ALLOW_ANONYMOUS" => "off",
            // A fraction whose default is 1.0 (= today's behaviour), so only a SMALLER
            // fraction moves the config. Quantised to per mille on the way in: 0.5 -> 500.
            "MQTTD_SHARED_LOCAL_BIAS" => "0.5",
            // Presence flips these on (default off).
            "MQTTD_ALLOW_ANONYMOUS"
            | "MQTTD_OIDC_ALLOW_HTTP"
            | "MQTTD_RESTORE_PARTIAL_ACCEPT_DATA_LOSS"
            | "MQTTD_ALLOW_EPHEMERAL_DURABILITY"
            | "MQTTD_ALLOW_RELAXED_PUBLISH"
            | "MQTTD_TLS_ALLOW_TLS12"
            | "MQTTD_TLS_ALLOW_UNSAFE_TLS12_FEATURES"
            // An explicit on/off (anything else is refused) whose default is off.
            | "MQTTD_TLS_END_SESSIONS_AT_CERT_EXPIRY"
            | "MQTTD_RULES_TRACE"
            | "MQTTD_HUB_THREAD"
            | "MQTTD_OIDC_REQUIRE_AT_JWT"
            | "MQTTD_RULES_JQ" => "1",
            // Enums: any valid, non-default (default None) member.
            "MQTTD_SWIM_SIGNED" | "MQTTD_SWIM_REPLAY" => "require",
            "MQTTD_QUEUE_OVERFLOW" => "reject-newest",
            "MQTTD_BACKLOG_OVERFLOW" => "read-back",
            "MQTTD_LIMITS_DEFAULTS" => "1.4",
            "MQTTD_INGRESS_OVERLOAD" => "shed-qos0",
            "MQTTD_MTLS_IDENTITY_SOURCE" => "san-dns",
            // Default is "members" (ADR 0073), so only the escape hatch *changes* it.
            "MQTTD_OWNERSHIP_DOMAIN" => "voters",
            "MQTTD_CONFIG_UNKNOWN_KEYS" => "warn",
            // The default is the derived `majority` posture (#239), so only an
            // explicit integer *changes* it.
            "MQTTD_MIN_REPLICAS" => "2",
            // Byte caps are refused below 4096 (a value under one message is a
            // configuration mistake, not a tight budget), so "7" would not validate.
            "MQTTD_MAX_BACKLOG_BYTES"
            | "MQTTD_MAX_OUTBOUND_BYTES"
            | "MQTTD_HUB_INGRESS_BYTES"
            | "MQTTD_CONN_INGRESS_BYTES" => "8192",
            // The node=domain map needs a well-formed entry.
            "MQTTD_FAILURE_DOMAINS" => "n1=rack-a",
            // Numerics (all widths parse "7").
            "MQTTD_AUTH_TIMEOUT"
            | "MQTTD_AUTH_PENALTY_THRESHOLD"
            | "MQTTD_AUTH_PENALTY_DECAY_SECS"
            | "MQTTD_LEASE_VOTERS"
            | "MQTTD_STORE_MAX_BYTES"
            | "MQTTD_MAX_CONNECTIONS"
            | "MQTTD_MAX_CONNECTIONS_PER_IP"
            | "MQTTD_MAX_PACKET_SIZE"
            | "MQTTD_MAX_PUBLISH_RATE"
            | "MQTTD_MAX_QUEUED_MESSAGES"
            | "MQTTD_MAX_INFLIGHT_MESSAGES"
            | "MQTTD_WRITE_STALL_KEEPALIVES"
            | "MQTTD_WRITE_STALL_TIMEOUT"
            | "MQTTD_MAX_BACKLOG_MESSAGES"
            | "MQTTD_MAX_RETAINED_MESSAGES"
            | "MQTTD_MAX_SESSIONS"
            | "MQTTD_MAX_SUBSCRIPTIONS_PER_CLIENT"
            | "MQTTD_RECEIVE_MAXIMUM"
            | "MQTTD_TOPIC_ALIAS_MAX"
            | "MQTTD_MEMORY_MAX_BYTES"
            | "MQTTD_WATERMARK_POLL"
            | "MQTTD_HTTP_AUTH_TIMEOUT"
            | "MQTTD_HTTP_AUTH_CACHE_SECS"
            | "MQTTD_HTTP_AUTH_CACHE_MAX"
            | "MQTTD_OTLP_INTERVAL"
            | "MQTTD_SHUTDOWN_GRACE"
            | "MQTTD_DURABLE_WRITE_ELISION_MS"
            | "MQTTD_HUB_CORE"
            | "MQTTD_READY_MIN_MEMBERS"
            | "MQTTD_CONFIG_WATCH"
            | "MQTTD_OIDC_JWKS_REFRESH"
            | "MQTTD_OIDC_MAX_STALE"
            | "MQTTD_BACKUP_EVERY"
            | "MQTTD_TLS_SESSION_CACHE"
            | "MQTTD_TLS_EXPIRY_WARN_PERMILLE"
            | "MQTTD_ADMIN_PEER_PORT"
            | "MQTTD_RULES_SYS_INTERVAL"
            | "MQTTD_RULES_TRACE_RATE"
            | "MQTTD_RULES_JQ_DEFAULT_TIMEOUT_MS"
            | "MQTTD_RULES_FUNCTION_MAX_MS"
            | "MQTTD_RULES_STATE_MAX_BYTES"
            | "MQTTD_RULES_STATE_EXPIRY_PER_SEC" => "7",
            // The default is already 7 (backup.keep) / 300 (restore timeout), so "7" would
            // change nothing and the totality sweep would read as a missing mapping.
            // MQTTD_REPLICAS (ADR 0080): a valid factor that is not the default (2).
            "MQTTD_BACKUP_KEEP" | "MQTTD_RESTORE_TIMEOUT" | "MQTTD_REPLICAS" => "3",
            // MQTTD_HUB_SHARDS (ADR 0092 T5): the default is one loop, and the node refuses
            // more than eight (ADR 0093 Amendment 3); four is a count every build ran.
            "MQTTD_HUB_SHARDS" => "4",
            // MQTTD_HUB_HANDOFF_INFLIGHT (ADR 0093 D3): a cap that is not the default.
            "MQTTD_HUB_HANDOFF_INFLIGHT" => "4096",
            // MQTTD_HUB_YIELD_DEEP (ADR 0093 Amendment 3): a depth that is not the default.
            "MQTTD_HUB_YIELD_DEEP" => "512",
            // Paths / addresses / lists / keys.
            _ => "x-sentinel",
        }
    }

    #[test]
    fn oidc_env_maps_and_is_https_gated_at_use_not_parse() {
        let mut c = Config::default();
        c.overlay_from(|k| match k {
            "MQTTD_OIDC_ISSUER" => Some("https://idp.test/realms/iot".to_string()),
            "MQTTD_OIDC_AUDIENCE" => Some("mqttd".to_string()),
            "MQTTD_OIDC_JWKS_REFRESH" => Some("120".to_string()),
            "MQTTD_OIDC_MAX_STALE" => Some("3600".to_string()),
            "MQTTD_OIDC_GROUPS_CLAIM" => Some("roles".to_string()),
            "MQTTD_OIDC_ALLOW_HTTP" => Some("1".to_string()),
            _ => None,
        })
        .unwrap();
        assert_eq!(
            c.security.oidc.issuer.as_deref(),
            Some("https://idp.test/realms/iot")
        );
        assert_eq!(c.security.oidc.audience.as_deref(), Some("mqttd"));
        assert_eq!(c.security.oidc.jwks_refresh_secs, Some(120));
        assert_eq!(c.security.oidc.max_stale_secs, Some(3600));
        assert_eq!(c.security.oidc.groups_claim.as_deref(), Some("roles"));
        assert!(c.security.oidc.allow_http, "presence sets the flag");
    }

    /// A typo in the identity source must be a startup error, never a silent fall back to
    /// the CN default — a SAN-keyed ACL evaluated against a CA-chosen Common Name is a
    /// privilege change, not a cosmetic one (ADR 0004 T11).
    #[test]
    fn an_unknown_mtls_identity_source_is_rejected_rather_than_defaulted() {
        for good in ["cn", "san-dns", "san-uri", "san-email", " SAN-DNS "] {
            let toml = format!(
                "[security]\nmtls_identity_source = \"{good}\"\n[durable]\nallow_ephemeral = true\n"
            );
            assert!(Config::from_toml(&toml).is_ok(), "{good:?} should be valid");
        }
        for bad in ["", "san", "dns", "common-name", "san_dns"] {
            let toml = format!("[security]\nmtls_identity_source = \"{bad}\"\n");
            let err = Config::from_toml(&toml).expect_err("must be rejected");
            assert!(
                err.to_string().contains("mtls_identity_source"),
                "error should name the field: {err}"
            );
        }
        // Unset is the CN default, and stays representable as "absent" rather than a string.
        assert!(Config::default().security.mtls_identity_source.is_none());
        let mut c = Config::default();
        c.overlay_from(|k| (k == "MQTTD_MTLS_IDENTITY_SOURCE").then(|| "san-uri".to_string()))
            .unwrap();
        assert_eq!(c.security.mtls_identity_source.as_deref(), Some("san-uri"));
    }

    /// Issue #671: gossip advertises the peer-link address, so a SWIM bind without a peer
    /// bind is refused at validation — by startup, reload and `--check-config` alike —
    /// rather than first at SWIM startup.
    #[test]
    fn a_swim_bind_requires_a_peer_bind() {
        let flag = "\n[durable]\nallow_ephemeral = true\n";
        let err = Config::from_toml(&format!("[cluster.swim]\nbind = \"127.0.0.1:7946\"{flag}"))
            .unwrap_err();
        match err {
            super::ConfigError::Invalid(m) => assert!(m.contains("requires cluster.peer_bind")),
            super::ConfigError::Parse(m) => panic!("wrong error kind: {m}"),
        }
        assert!(Config::from_toml(&format!(
            "[cluster]\npeer_bind = \"127.0.0.1:7001\"\n\
             [cluster.swim]\nbind = \"127.0.0.1:7946\"{flag}"
        ))
        .is_ok());
    }

    #[test]
    fn the_gossip_key_is_inline_xor_by_reference() {
        // Either form alone validates; both together is rejected (ADR 0046 T5).
        let flag = "\n[durable]\nallow_ephemeral = true\n";
        assert!(Config::from_toml(&format!("[cluster.swim]\nkey = \"deadbeef\"{flag}")).is_ok());
        assert!(Config::from_toml(&format!(
            "[cluster.swim]\nkey_file = \"/run/secrets/swim\"{flag}"
        ))
        .is_ok());
        let err = Config::from_toml(
            "[cluster.swim]\nkey = \"deadbeef\"\nkey_file = \"/run/secrets/swim\"\n",
        )
        .unwrap_err();
        match err {
            super::ConfigError::Invalid(m) => assert!(m.contains("mutually exclusive")),
            super::ConfigError::Parse(m) => panic!("wrong error kind: {m}"),
        }
    }

    #[test]
    fn an_unspecified_swim_advertise_is_refused() {
        // The advertise exists to be dialed by PEERS (issue #396): the unspecified
        // host loops back to the dialer's own socket, so claiming it is always a
        // misconfiguration. A routable advertise validates; 0.0.0.0/[::] do not.
        let flag = "\n[durable]\nallow_ephemeral = true\n";
        assert!(Config::from_toml(&format!(
            "[cluster.swim]\nadvertise = \"node-1.internal:7946\"{flag}"
        ))
        .is_ok());
        for bad in ["0.0.0.0:7946", "[::]:7946", ":::7946"] {
            let err = Config::from_toml(&format!("[cluster.swim]\nadvertise = \"{bad}\"{flag}"))
                .unwrap_err();
            match err {
                super::ConfigError::Invalid(m) => {
                    assert!(m.contains("peers can dial"), "{bad}: {m}");
                }
                super::ConfigError::Parse(m) => panic!("wrong error kind for {bad}: {m}"),
            }
        }
    }

    /// ADR 0088 D2 (O8): the expiry warning's threshold defaults to two thirds of a
    /// lifetime and is a fraction in (0, 1], per mille, in the file and the environment.
    #[test]
    fn the_tls_expiry_warning_threshold_defaults_to_two_thirds_and_is_bounded() {
        let flag = "\n[durable]\nallow_ephemeral = true\n";
        assert_eq!(Config::default().tls.expiry_warn_permille, 667);
        assert_eq!(
            Config::from_toml(&format!("[tls]\ncert = \"/x\"{flag}"))
                .unwrap()
                .tls
                .expiry_warn_permille,
            667,
            "a [tls] section that does not name it keeps the default"
        );
        for good in [1, 500, 1000] {
            let c = Config::from_toml(&format!("[tls]\nexpiry_warn_permille = {good}{flag}"))
                .unwrap_or_else(|e| panic!("{good}: {e}"));
            assert_eq!(c.tls.expiry_warn_permille, good);
        }
        for bad in [0, 1001, 6670] {
            let err = Config::from_toml(&format!("[tls]\nexpiry_warn_permille = {bad}{flag}"))
                .expect_err("out of range");
            assert!(
                err.to_string().contains("tls.expiry_warn_permille"),
                "{bad}: {err}"
            );
        }
        let mut c = Config::default();
        c.overlay_from(getter(&[("MQTTD_TLS_EXPIRY_WARN_PERMILLE", "800")]))
            .unwrap();
        assert_eq!(c.tls.expiry_warn_permille, 800);
        let err = Config::default()
            .overlay_from(getter(&[("MQTTD_TLS_EXPIRY_WARN_PERMILLE", "0.667")]))
            .expect_err("a fraction is not per mille");
        assert!(err.to_string().contains("MQTTD_TLS_EXPIRY_WARN_PERMILLE"));
    }

    /// ADR 0088 O2: ending client sessions at their certificate's expiry is a setting,
    /// off unless asked for, in the file and the environment.
    #[test]
    fn ending_client_sessions_at_certificate_expiry_is_off_by_default() {
        assert!(!Config::default().tls.end_sessions_at_cert_expiry);
        let flag = "\n[durable]\nallow_ephemeral = true\n";
        let c =
            Config::from_toml(&format!("[tls]\nend_sessions_at_cert_expiry = true{flag}")).unwrap();
        assert!(c.tls.end_sessions_at_cert_expiry);
        let mut c = Config::default();
        c.overlay_from(getter(&[("MQTTD_TLS_END_SESSIONS_AT_CERT_EXPIRY", "on")]))
            .unwrap();
        assert!(c.tls.end_sessions_at_cert_expiry);
        let err = Config::default()
            .overlay_from(getter(&[(
                "MQTTD_TLS_END_SESSIONS_AT_CERT_EXPIRY",
                "maybe",
            )]))
            .expect_err("on or off");
        assert!(err
            .to_string()
            .contains("MQTTD_TLS_END_SESSIONS_AT_CERT_EXPIRY"));
    }

    #[test]
    fn the_env_surface_is_a_deduplicated_curated_list() {
        // Every var appears exactly once — a duplicate would be a copy/paste bug that hides a
        // missing mapping.
        let mut seen = std::collections::BTreeSet::new();
        for v in ENV_VARS {
            assert!(seen.insert(*v), "{v} is listed twice in ENV_VARS");
            assert!(v.starts_with("MQTTD_"), "{v} is not an MQTTD_* var");
        }
        // Guards the count so adding/removing a field forces a deliberate list update.
        assert_eq!(
            seen.len(),
            // 79 before #249 (which itself included #241's four backlog/in-flight knobs)
            // plus this change's six MQTTD_BACKUP_* / MQTTD_RESTORE_* variables,
            // plus MQTTD_ALLOW_RELAXED_PUBLISH (ADR 0072),
            // plus MQTTD_OWNERSHIP_DOMAIN (ADR 0073),
            // plus MQTTD_SWIM_ADVERTISE (issue #396),
            // plus MQTTD_SHARED_PREFER_LOCAL (ADR 0077 T4 follow-up),
            // plus MQTTD_TLS_SESSION_CACHE / MQTTD_TLS_ALLOW_TLS12 /
            // MQTTD_TLS_ALLOW_UNSAFE_TLS12_FEATURES / MQTTD_CONFIG_UNKNOWN_KEYS /
            // MQTTD_AUDIT_SYSLOG (0070-T3: overlay already consumed them),
            // plus MQTTD_SHARED_LOCAL_BIAS (issue #613 item 3.4: the locality dial
            // that turns MQTTD_SHARED_PREFER_LOCAL's on/off into a fraction),
            // plus MQTTD_REQUIRE_PASSWORD_WITH_CERTIFICATE (issue #670),
            // plus the five MQTTD_<LISTENER>_ALLOW_ANONYMOUS overrides (issue #669),
            // plus MQTTD_REPLICAS (ADR 0080),
            // plus the seven MQTTD_ADMIN_* variables (ADR 0081).
            // plus MQTTD_HUB_INGRESS_BYTES, MQTTD_CONN_INGRESS_BYTES and
            // MQTTD_INGRESS_OVERLOAD (ADR 0082 T3),
            // plus MQTTD_RULES_FILE (ADR 0083),
            // plus MQTTD_RULES_SYS_INTERVAL, MQTTD_RULES_TRACE, MQTTD_RULES_TRACE_RATE and
            // MQTTD_RULES_ADMIN_WRITERS (ADR 0084),
            // plus MQTTD_RULES_JQ, MQTTD_RULES_JQ_DEFAULT_TIMEOUT_MS, MQTTD_RULES_JQ_ENV
            // and MQTTD_RULES_FUNCTIONS_ENV (ADR 0086),
            // plus MQTTD_RULES_STATE_MAX_BYTES and MQTTD_RULES_STATE_EXPIRY_PER_SEC
            // (ADR 0085),
            // plus MQTTD_RULES_FUNCTION_MAX_MS (ADR 0086, the ceiling on one call),
            // plus MQTTD_TLS_EXPIRY_WARN_PERMILLE (ADR 0088 D2),
            // plus MQTTD_TLS_END_SESSIONS_AT_CERT_EXPIRY (ADR 0088 O2),
            // plus MQTTD_DURABLE_WRITE_ELISION_MS (ADR 0089),
            // plus MQTTD_WRITE_STALL_KEEPALIVES and MQTTD_WRITE_STALL_TIMEOUT (#1117),
            // plus MQTTD_HUB_THREAD and MQTTD_HUB_CORE (ADR 0092 D1),
            // plus MQTTD_HUB_SHARDS (ADR 0092 T5),
            // plus MQTTD_HUB_HANDOFF_WAKE (ADR 0093 D4),
            // plus MQTTD_HUB_HANDOFF_INFLIGHT (ADR 0093 D3),
            // plus MQTTD_HUB_YIELD_DEEP (ADR 0093 Amendment 3),
            // plus MQTTD_OIDC_REQUIRE_AT_JWT (ADR 0050, the 2026-11-19 amendment),
            // plus MQTTD_BACKLOG_OVERFLOW (ADR 0041, 0041-T19),
            // plus MQTTD_LIMITS_DEFAULTS (ADR 0041, 0041-T21a).
            138,
            "the MQTTD_* surface changed — update ENV_VARS"
        );
        // Issue #239: MQTTD_MIN_REPLICAS was wired in `overlay_from` but never
        // inventoried here, so the totality sweep below never touched it.
        assert!(seen.contains("MQTTD_MIN_REPLICAS"));
    }

    #[test]
    fn every_env_var_maps_to_a_config_key() {
        // Totality (env → config): setting *one* listed var, alone, must move the config off its
        // default. If overlay_from ever dropped a mapping, that var's overlay would be a no-op
        // and this fails — the var would silently do nothing.
        for var in ENV_VARS {
            let mut c = Config::default();
            c.overlay_from(getter(&[(var, distinct_value(var))]))
                .unwrap_or_else(|e| panic!("overlay of {var} errored: {e}"));
            assert_ne!(
                c,
                Config::default(),
                "{var} is in ENV_VARS but overlaying it changed nothing — the mapping is missing"
            );
        }
    }

    #[test]
    fn the_whole_env_surface_overlays_without_collision() {
        // Setting the entire surface at once produces a config that differs from default in every
        // section and still round-trips through validate for the numeric/enistence-only fields
        // (the relational checks that a full env would trip — crl-without-ca etc. — are exercised
        // by the dedicated tests above; here every var carries a self-consistent value).
        let pairs: Vec<(&str, &str)> = ENV_VARS.iter().map(|v| (*v, distinct_value(v))).collect();
        let mut c = Config::default();
        c.overlay_from(getter(&pairs)).unwrap();
        // A representative field from each section moved.
        assert_eq!(c.node.id, "x-sentinel");
        assert!(c.listeners.tls_bind.is_some());
        assert!(c.tls.cert.is_some());
        assert!(c.security.allow_anonymous);
        assert!(c.cluster.peer_bind.is_some());
        assert!(!c.durable.enabled);
        assert_eq!(c.limits.max_connections, Some(7));
        assert!(c.observability.otlp_endpoint.is_some());
        assert_eq!(c.runtime.ready_min_members, 7);
    }

    /// Issue #240: durable ON (the default) with no data dir is REFUSED at validation —
    /// a warning log is not a substitute for refusing the configuration — and the
    /// refusal names both ways out.
    /// Issue #513: a clustered node may not accept packets it cannot forward.
    ///
    /// The three cases matter separately. STANDALONE with a huge packet size is
    /// valid and must stay valid — the refusal is about the cluster bus, not about
    /// large messages. CLUSTERED at or below the frame limit is fine. Only
    /// clustered ABOVE it is refused, because there the broker would deliver to
    /// local subscribers and silently drop the peer frame, which presents as a
    /// consistency bug rather than a limit.
    /// ADR 0081 §1: the admin listener is TLS with a client certificate and at least one
    /// role, on its own bind — each missing piece is refused, and off stays valid.
    #[test]
    fn the_admin_listener_needs_tls_a_role_and_its_own_bind() {
        let mut c = Config::default();
        c.node.data_dir = Some("/var/lib/mqttd".into());
        assert!(c.validate().is_ok(), "no admin.bind = no admin API, valid");
        c.admin.bind = Some("0.0.0.0:9443".into());
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("admin.cert"), "{err}");
        c.admin.cert = Some("cert.pem".into());
        c.admin.key = Some("key.pem".into());
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("admin.client_ca"), "{err}");
        c.admin.client_ca = Some("ca.pem".into());
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("admin.viewers"), "{err}");
        c.admin.operators = vec!["CN=root".into()];
        assert!(c.validate().is_ok());
        c.listeners.health_bind = Some("0.0.0.0:9443".into());
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("health/metrics bind"), "{err}");

        // `;` separates subjects, because a subject contains commas.
        let mut c = Config::default();
        c.overlay_from(getter(&[("MQTTD_ADMIN_VIEWERS", "CN=a, O=x ; CN=b")]))
            .unwrap();
        assert_eq!(c.admin.viewers, vec!["CN=a, O=x", "CN=b"]);
    }

    #[test]
    fn a_clustered_node_refuses_a_packet_size_it_cannot_forward() {
        const OVER: u64 = 32 * 1024 * 1024;
        const AT_LIMIT: u64 = 16 * 1024 * 1024;

        let mut standalone = Config::default();
        standalone.node.data_dir = Some("/var/lib/mqttd".into());
        standalone.limits.max_packet_size = Some(OVER);
        assert!(
            standalone.validate().is_ok(),
            "a standalone broker may accept packets larger than a peer frame"
        );

        let mut clustered = standalone.clone();
        clustered.cluster.peer_bind = Some("0.0.0.0:7001".into());
        let err = clustered
            .validate()
            .expect_err("clustered + oversized must be refused");
        let msg = err.to_string();
        for named in ["MQTTD_MAX_PACKET_SIZE", "16777216", "standalone"] {
            assert!(msg.contains(named), "the refusal must name {named}: {msg}");
        }

        let mut at_limit = clustered.clone();
        at_limit.limits.max_packet_size = Some(AT_LIMIT);
        assert!(
            at_limit.validate().is_ok(),
            "exactly at the frame limit is forwardable, so it is allowed"
        );

        // The DEFAULT clustered configuration must pass: `max_packet_size` is None
        // there and the enforced ceiling is 1 MiB, far under the limit. A check
        // that refused the default would be the mirror of the bug main.rs
        // documents — one that could never fire in it.
        let mut default_clustered = Config::default();
        default_clustered.node.data_dir = Some("/var/lib/mqttd".into());
        default_clustered.cluster.peer_bind = Some("0.0.0.0:7001".into());
        assert!(
            default_clustered.validate().is_ok(),
            "the default clustered configuration must not be refused"
        );
    }

    #[test]
    fn durable_on_without_a_data_dir_refuses_naming_both_remedies() {
        let err = Config::default()
            .validate()
            .expect_err("bare defaults are ephemeral durability and must be refused");
        assert!(matches!(err, super::ConfigError::Invalid(_)));
        let msg = err.to_string();
        for remedy in [
            "MQTTD_DATA_DIR",
            "MQTTD_ALLOW_EPHEMERAL_DURABILITY",
            "allow_ephemeral",
        ] {
            assert!(msg.contains(remedy), "must name {remedy}; message: {msg}");
        }
    }

    /// Issue #240: each documented remedy, alone, unblocks validation — the opt-in
    /// flag, a real data dir, or durable explicitly off (which needs no flag). Guards
    /// each against being accidentally narrowed later.
    #[test]
    fn each_remedy_individually_unblocks_validation() {
        let mut c = Config::default();
        c.durable.allow_ephemeral = true;
        assert!(c.validate().is_ok(), "the explicit ephemeral opt-in passes");

        let mut c = Config::default();
        c.node.data_dir = Some("/var/lib/mqttd".into());
        assert!(c.validate().is_ok(), "a data dir is real durability");

        let mut c = Config::default();
        c.durable.enabled = false;
        assert!(
            c.validate().is_ok(),
            "durable OFF is an explicit choice already — no flag needed"
        );

        // And from the env, the same three postures (the flag is presence = on).
        for pairs in [
            &[("MQTTD_ALLOW_EPHEMERAL_DURABILITY", "1")][..],
            &[("MQTTD_DATA_DIR", "/var/lib/mqttd")][..],
            &[("MQTTD_DURABLE_SESSIONS", "0")][..],
        ] {
            let mut c = Config::default();
            c.overlay_from(getter(pairs)).unwrap();
            assert!(c.validate().is_ok(), "{pairs:?} must validate");
        }
        // Presence = on even for a falsey-looking value, per the pinned dangerous-
        // opt-in convention (MQTTD_ALLOW_ANONYMOUS / MQTTD_OIDC_ALLOW_HTTP).
        let mut c = Config::default();
        c.overlay_from(getter(&[("MQTTD_ALLOW_EPHEMERAL_DURABILITY", "0")]))
            .unwrap();
        assert!(c.durable.allow_ephemeral, "any value enables the opt-in");
    }

    /// #166 — the ephemeral-durability predicate: durable ON + no `data_dir` is the one
    /// dangerous combination (quorum-of-RAM), and only that one.
    #[test]
    fn ephemeral_durability_is_exactly_durable_on_without_a_data_dir() {
        let mut c = Config::default(); // durable defaults ON, data_dir None
        assert!(c.node.data_dir.is_none() && c.durable.enabled);
        assert!(
            c.durability_is_ephemeral(),
            "durable ON + no data_dir = ephemeral"
        );

        // #240: the opt-in flag PERMITS ephemeral mode — it must not redefine it, or
        // the startup EPHEMERAL warning would fall silent exactly when it matters.
        c.durable.allow_ephemeral = true;
        assert!(
            c.durability_is_ephemeral(),
            "the opt-in permits ephemeral mode; it does not redefine it"
        );
        c.durable.allow_ephemeral = false;

        c.node.data_dir = Some("/var/lib/mqttd".into());
        assert!(
            !c.durability_is_ephemeral(),
            "a data_dir makes it real durability"
        );

        c.node.data_dir = None;
        c.durable.enabled = false;
        assert!(
            !c.durability_is_ephemeral(),
            "durable OFF is not ephemeral — it is in-memory by design"
        );
    }

    /// ADR 0062: the three backup misconfigurations `--check-config` must catch before a
    /// rollout, each naming the keys involved. The containment check is the load-bearing
    /// one: exports written inside the data dir grow the volume the disk watermark
    /// protects while being counted by nothing, so the node browns out from BACKUPS.
    #[test]
    fn a_backup_dir_inside_the_data_dir_is_a_config_error() {
        let base = || {
            let mut c = Config::default();
            c.node.data_dir = Some("/var/lib/mqttd".into());
            c
        };

        // Equal to the data dir.
        let mut c = base();
        c.backup.dir = Some("/var/lib/mqttd".into());
        let msg = c
            .validate()
            .expect_err("equal paths must refuse")
            .to_string();
        assert!(msg.contains("backup.dir"), "{msg}");
        assert!(msg.contains("node.data_dir"), "{msg}");

        // Nested under it.
        let mut c = base();
        c.backup.dir = Some("/var/lib/mqttd/backups".into());
        let msg = c
            .validate()
            .expect_err("a nested path must refuse")
            .to_string();
        assert!(msg.contains("/var/lib/mqttd/backups"), "{msg}");

        // Beside it: fine.
        let mut c = base();
        c.backup.dir = Some("/var/backups/mqttd".into());
        c.validate()
            .expect("a separate volume is the supported shape");

        // A destination on a node with no durable store.
        let mut c = Config::default();
        c.node.data_dir = None;
        c.durable.enabled = false;
        c.backup.dir = Some("/var/backups/mqttd".into());
        let msg = c
            .validate()
            .expect_err("a backup of a node with no durable store must refuse")
            .to_string();
        assert!(msg.contains("backup.dir requires node.data_dir"), "{msg}");

        // A schedule with no destination.
        let mut c = base();
        c.backup.every_secs = 900;
        let msg = c
            .validate()
            .expect_err("a schedule with no destination must refuse")
            .to_string();
        assert!(msg.contains("backup.every_secs"), "{msg}");
        assert!(msg.contains("MQTTD_BACKUP_DIR"), "{msg}");

        // Retention that keeps nothing.
        let mut c = base();
        c.backup.dir = Some("/var/backups/mqttd".into());
        c.backup.keep = 0;
        let msg = c.validate().expect_err("keep = 0 must refuse").to_string();
        assert!(msg.contains("backup.keep"), "{msg}");
    }
}
