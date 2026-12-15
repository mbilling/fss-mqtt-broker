# How mqttd compares — Mosquitto · EMQX · NanoMQ · VerneMQ

**Dated 2026-10-12.** Versions compared: **mqttd** `v1.0.0` (released — signed,
reproducible, SBOM-attested; the [ADR 0039](adr/0039-versioning-and-upgrade-policy.md)
compatibility promise is **in force** from this tag: adjacent-release version skew,
migrations shipped with every schema bump, patches for the three most recent minor
lines) · **Mosquitto** 2.0.22 / 2.1.2 (cells note where the lines
differ) · **EMQX** 6.2.2 (documentation cells; the benchmark ran 5.8.6, the last
Apache-licensed line — its single-node results **are now published in-tree**, on
cloud hardware with a control arm, in
[`docs/benchmarks/SINGLE-NODE-COMPARISON.md`](benchmarks/SINGLE-NODE-COMPARISON.md);
issue #244 tracks the remaining multi-host run) · **NanoMQ** 0.25.5 ·
**VerneMQ** 2.2.1 (2026-09-17).

This document obeys [ADR 0048](adr/0048-comparative-benchmarking.md)'s honesty rules,
applied to prose: versions pinned, claims dated, **losing cells printed as prominently
as winning ones**, and deliberate absences distinguished from not-yet. Legend:

- ✅ supported / solid · ⚠️ partial (note says how) · ✖ absent
- **by design** — a recorded decision not to build it (the ADR is cited)
- **n/v** — not verified in this pass. We would rather print n/v than guess. Cells are
  re-verified at each cross-broker benchmark re-run (ADR 0048 §5).

mqttd cells were verified against this repository's source; competitor cells against
their documentation, release notes, changelogs, and source, researched 2026-07-29 →
2026-08-03. Corrections are welcome and will be applied with a dated changelog line.

## The short version

**Choose mqttd when** the broker is part of your security perimeter (deny-by-default
everything, mTLS/OIDC identity, policy reload that evicts live sessions on revocation,
tamper-evident audit, signed reproducible artifacts) and when durable sessions must
survive node loss without an ops runbook — quorum replication and data-safe resize are
the defaults, not add-ons.

**Choose Mosquitto when** you want the smallest, most battle-tested single-node broker
in existence and clustering is out of scope. **Choose EMQX when** you want the largest
feature surface (dashboard, rule engine, gateways) and accept BSL licensing with
commercially-licensed clustering. **Choose NanoMQ when** the broker runs at the edge
next to the sensor and kilobytes matter. **Choose VerneMQ when** you want
Erlang-ecosystem clustering and can accept node-local queue durability and EULA'd
production binaries. Its 2.2 line is aimed at high-fanout load: publishes to many
subscribers can be sharded across processes (`fanout.shard_count`), and each listener
can carry its own auth plugins.

**Do not choose mqttd (yet) if** you need a built-in web dashboard (there is an
authenticated admin API and CLI, not a UI), rule-engine **data sinks** (mqttd runs
EMQX's rule SQL in the broker — [RULES.md](RULES.md) — but its actions stay inside the
broker; delivery to Kafka, HTTP or a database is an external consumer group you operate,
documented and CI-tested in [INTEGRATION.md](INTEGRATION.md)), MQTT-SN
or CoAP gateways — or a broker with a production track record:
mqttd has released versions (`v1.0.0` current) but **no production users**. What it offers
against that last, honestly disqualifying-for-some fact is verifiability: reproducible
builds, signed artifacts, SBOM, continuous fuzzing, and conformance CI against foreign
clients — trust that can be checked instead of assumed.

## The matrix at a glance

One row per capability, six brokers, HiveMQ Community Edition among them. This was the
README's feature matrix until 2026-10-25; the README now shows a subset of these rows
and links here. The sections below carry the notes, sources and the version detail each
cell stands for. The HiveMQ CE column has no table of its own below: 💰 there marks a feature
HiveMQ sells in its commercial edition, as
[the HiveMQ section](#the-two-names-newcomers-ask-about-hivemq-and-aws-iot-core) describes.

✅ open build · 💰 **paid edition only** · ⚠️ partial · ✖ absent · n/v not verified. Sources and notes: the sections below.

| Feature | mqttd | Mosquitto 2.x | EMQX 6.x | HiveMQ CE | VerneMQ 2.2 | NanoMQ 0.25 |
|---|---|---|---|---|---|---|
| **Protocol** | | | | | | |
| MQTT 3.1.1 + 5.0 | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| QoS 0/1/2, retained, LWT | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Shared subscriptions | ✅ cluster-wide | ✅ node | ✅ | ✅ node | ⚠️ | ⚠️ |
| WebSocket | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| QUIC | ✅ | ✖ | ✅ | ✖ | ✖ | ⚠️ |
| MQTT-SN gateway | ✖ | ✖ | ✅ | ✖ | ✖ | ✖ |
| CoAP gateway | ✖ | ✖ | ✅ | ✖ | ✖ | ✖ |
| **Security** | | | | | | |
| TLS 1.3 by default | ✅ | ⚠️ | ⚠️ | n/v | ⚠️ | ⚠️ |
| mTLS | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| JWT client auth | ✅ | ✖ | ✅ | 💰 | ✖ | ✖ |
| OIDC (JWKS discovery) | ✅ | ✖ | ⚠️ JWKS URL | 💰 | ✖ | ✖ |
| Hot reload: policy + certs | ✅ | ⚠️ certs from 2.1 | ✅ | ⚠️ certs only | ✅ | ⚠️ no TLS |
| Revocation reaches live sessions | ✅ | ⚠️ dynsec only | n/v | ✖ | ✖ | n/v |
| Tamper-evident audit | ✅ | ✖ | n/v | n/v | ✖ | ✖ |
| **Clustering & durability** | | | | | | |
| Clustering | ✅ | ✖ | 💰 BSL | 💰 | ✅ (💰 binaries) | ✖ |
| Replicated sessions | ✅ default | n/a | ⚠️ opt-in | 💰 | ✖ | ✖ |
| Acked msg survives node loss | ✅ proven | n/a | n/v | 💰 | ✖ | ✖ |
| Data-safe resize | ✅ | n/a | n/v | 💰 | ⚠️ | n/a |
| Online backup/restore | ✅ | ⚠️ | n/v | 💰 | n/v | n/v |
| **Operations** | | | | | | |
| Prometheus metrics | ✅ (+ opt-in rule stats on `$SYS`) | ✖ `$SYS` only | ✅ | ✅ free extension | ✅ | ✅ |
| OpenTelemetry export | ✅ | ✖ | ✅ | 💰 | ✖ | ✖ |
| Helm chart | ✅ | ✖ | ✅ | 💰 | ✅ | ✖ |
| Kubernetes operator | ✅ | ✖ | ✅ | 💰 | ⚠️ unmaintained | ✖ |
| Admin API | ✅ mTLS, roles, audited | ⚠️ 2.1: experimental, no auth | ✅ | 💰 | ✅ | ✅ |
| Admin CLI | ✅ `mqttd --admin` | ⚠️ `mosquitto_ctrl`: security config | ✅ `emqx ctl` | ✖ | ✅ `vmq-admin` | ⚠️ start/reload |
| Admin dashboard | ✖ by design | ⚠️ 2.1: experimental | ✅ | 💰 | ⚠️ status page | ✖ |
| **Integration** | | | | | | |
| Bridge | ✅ | ✅ | ✅ | ✖ | ✅ | ✅ |
| Rule engine | ✅ EMQX rule SQL, no sinks | ✖ | ✅ | ✖ | ✖ | ✅ |
| **Build & licence** | | | | | | |
| Signed reproducible builds + SBOM | ✅ | ✖ | n/v | n/v | ✖ | ✖ |
| FIPS variant | ✅ ([OpenSSL acknowledgments](../licenses/README.md#the-fips-variant)) | ✖ | n/v | 💰 | ✖ | ✖ |
| Language | Rust | C | Erlang | Java | Erlang | C |
| **License** | **Apache-2.0** | EPL/EDL | BSL 1.1 | Apache-2.0 | Apache src / EULA bin | MIT |

## mqttd's feature list

What one mqttd build contains, by area. This was the README's Features section until
2026-10-25.

| Protocol | |
|---|---|
| Versions | MQTT 3.1.1 + 5.0, full semantics; CI-conformant against Mosquitto CLI + Paho |
| QoS | 0 / 1 / 2; QoS 2 handshake resumes under the same packet id across a crash |
| Retained | durable, single-owner, consensus-ordered — no wall-clock in correctness |
| Shared subscriptions | `$share/<group>/<filter>`, **cluster-wide** |
| MQTT 5 | session/message expiry, topic aliases, flow control, user properties, subscription ids, request/response, enhanced `AUTH`, reason codes |
| Transports | TCP · TLS 1.3 · WebSocket (ws/wss) · **QUIC** (multi-stream) |

| Security | |
|---|---|
| TLS | 1.3 default (rustls / aws-lc-rs); hardened 1.2 opt-in; fleet-sized resumption cache |
| Identity | mTLS (CN/SAN, CRL) · Argon2id passwords · JWT · **OIDC** with JWKS rotation · fail-closed HTTP auth hook |
| Authorization | deny-by-default TOML ACL, `%i` / `%c` substitution, `0x87` on denied v5 publish |
| Session binding | a session cannot be resumed by a different principal |
| Hot reload | `SIGHUP` / file watch; validate-before-swap; **sweeps live sessions, grants, peer links** |
| Cluster | mTLS bus, one cert per node; signed, replay-protected gossip |
| Audit | hash-chained, SIEM schema, offline verifier |
| Code | Rust, `#![forbid(unsafe_code)]`, every parser fuzzed |

| Scale & HA | |
|---|---|
| Mesh | masterless; SWIM membership; auto mTLS peer links; interest-based routing; HRW placement |
| Durability | openraft lease group + epoch-fenced quorum replication + an on-disk segment log (new data dirs; existing ones keep redb) — **default** |
| Resize | grow / shrink (`SIGUSR1` drain) / replace with zero acked loss, verified under SIGKILL + partition |
| Partition | CP: minority serves committed state, retained writes queue until heal |
| Upgrades | adjacent-release skew (N ↔ N+1), nightly-tested both directions |
| Backup | online per-node export/restore, window measured |

| Operations | |
|---|---|
| Metrics | Prometheus `GET /metrics` + OTLP push; bounded labels |
| Health | `/livez` · `/readyz` · `/statusz` · `mqttd --probe` |
| Governance | connection caps (global, per-IP), auth penalty box, quotas, rate limit by backpressure, retained cap, disk/memory watermarks → brownout (refuse, never silent-drop) |
| Admin | signals + files + `--check-config`; an mTLS admin API and CLI (`mqttd --admin`); **no dashboard, by design** |
| Packaging | Helm chart · Kubernetes operator (`MqttdCluster` CRD) · Compose · hardened systemd |

| Integrations | |
|---|---|
| Bridge | `mqtt-bridge`: separate signed binary/image, deny-by-default directional rules, loop prevention, bounded spool, HA pairs |
| Rule engine | EMQX-compatible rule SQL: filter, transform and re-route at QoS 0/1/2, evaluated once per message on the node it arrived at; opt-in per-rule statistics and trace on `$SYS`, rules editable through the admin API; EMQX's `jq` function (the real jq, in a WebAssembly sandbox, off unless switched on) and functions of your own as WebAssembly modules pinned by hash; rules that remember, experimental until durable (a keyed, bounded, expiring in-memory store read and written from SQL: duration, change, counts with idempotency keys, silence as an event, distinct counts; per node or replicated to every node; EMQX's `kv_store_*` and `proc_dict_*`); since 1.2.0, rule state experimental ([RULES.md](RULES.md), [cookbook](RULES-COOKBOOK.md), [live demo](../demo/rules-live/README.md)) |
| Kafka / webhook / DB | `$share` consumer group on durable sessions ([INTEGRATION.md](INTEGRATION.md)); the rule engine has no sinks, by design |
| Migration | converters for Mosquitto, EMQX, HiveMQ configs + ACLs → reviewed draft ([MIGRATION.md](MIGRATION.md)) |
| Plugins | HTTP auth hook; `Authenticator` / `Authorizer` traits; no dynamic loader |

### Open == Enterprise

- **One build.** Clustering, quorum durability, mTLS/OIDC, live eviction, audit chain, metrics, Helm, operator, bridge, FIPS variant — all in it.
- **License:** [Apache-2.0](../LICENSE), binaries and images included; the third-party code compiled in keeps its own permissive licences, whose texts ship with every release from 1.4.0 ([licenses/](../licenses/README.md)). Commercial use, modification, embedding, redistribution: yes.
- **Paid, ever:** support, SLAs, certified builds. **Never features.**
- **Procurement:** [SUPPORT.md](../SUPPORT.md) · [compliance/](compliance/) (EU CRA, IEC 62443, SOC 2 / ISO 27001) · SBOM + [VEX](../security/vex/) + SLSA per release.

## Protocol: MQTT 3.1.1 + 5.0

All five serve MQTT 3.1.1 and 5.0. The differences are in the v5 details:

| Feature | mqttd | Mosquitto 2.0→2.1 | EMQX 6.2 | NanoMQ 0.25 | VerneMQ 2.2 |
|---|---|---|---|---|---|
| Session expiry | ✅ | ✅ | ✅ | ⚠️ offline redelivery bug open (nanomq#1934) | ⚠️ subscriptions survive node loss; queued messages don't (documented) |
| Message expiry | ✅ | ✅ | ✅ | ✖ broker-side undocumented | ✅ |
| Topic aliases | ✅ both directions | ⚠️ 2.0 inbound-only → ✅ 2.1 both | ✅ | ✅ | ✅ both |
| Flow control (Receive Maximum) | ✅ enforced (`0x93`) | ⚠️ 2.0 outbound-only → ✅ 2.1 enforced | ✅ | ✖ inflight window marked "unsupported now" in shipped config | ✅ both directions |
| Shared subscriptions | ✅ incl. **cluster-wide** (ADR 0010/0015) | ✅ (single node) | ✅ cluster-wide | ⚠️ `$share`+wildcard protocol error (nanomq#1883) | ⚠️ cluster-wide; recurring cluster bugs 2018→2025 (vernemq#1570, #2405); 2.2.1 fixed stale local shared subscriptions after a trie restart, a 2.1.0 regression |
| Subscription identifiers | **✖ not delivered — and the wire says so**: CONNACK advertises `Subscription Identifiers Available = 0`, a SUBSCRIBE carrying one is refused with DISCONNECT `0xA1` (§3.2.2.3.12), so a client fails fast instead of silently losing its demux. Delivery tracked. | ✅ | ✅ | ✅ | ✅ |
| User properties | ✅ end-to-end | ✅ | ✅ | ⚠️ property size cap (default 32) | ✅ |
| Enhanced auth (AUTH) | ⚠️ **built-in** challenge/response; server-initiated re-auth deferred (0013-T8) | ⚠️ plugin events only, no built-in | ✅ | ✖ documented unsupported | ⚠️ plugin-provided only, no built-in |
| Will delay | ✅ | ✅ | ✅ | n/v (documented for bridges only) | ⚠️ lost across netsplit "window of uncertainty" (documented) |
| Request/response forwarding | ✅ Response Topic + Correlation Data | ✅ | ✅ | ✅ | ✅ |
| Assigned client id (empty-id clients) | ✅ for clean sessions (MQTT 5 `AssignedClientIdentifier` returned); **✖ refused for persistent ones** — a generated id has no session to resume (`crates/mqttd/src/conn.rs`) | ✅ | ✅ | n/v | ✅ |
| Maximum packet size | ✅ advertised + enforced both ways | ✅ | ✅ | ✅ configurable | ⚠️ inbound yes; outbound enforcement unverified in source |

Neither mqttd nor VerneMQ sends CONNACK Response Information or Server Keep Alive;
other brokers n/v — none of these is commonly load-bearing.

**Transports:** TCP + TLS + WebSocket (ws/wss) on all five (NanoMQ TLS requires the
`-slim`/`-full` build; Mosquitto 2.1 made WebSockets built-in). **QUIC**: mqttd ✅
listener (multi-stream; non-standard, EMQX-style) · EMQX ✅ listener (GA, disabled by
default) · NanoMQ ⚠️ bridge-client only · Mosquitto ✖ · VerneMQ ✖.

## Clustering & durability

The load-bearing differences. mqttd's own weak spot is printed first: **durable-session
serving capacity scales with the lease voter set (`MQTTD_LEASE_VOTERS`, default 5), not
the node count** (ADR 0021/0049) — connections, fan-out, and shared-subscription
throughput scale with nodes; durable ownership does not. Tested envelope to date: 3–5
node clusters under kill/partition/upgrade/soak harnesses, and throughput measured at 3
and 10 nodes ([RIG2-RESULTS.md](benchmarks/RIG2-RESULTS.md)).

| | mqttd | Mosquitto | EMQX 6.2 | NanoMQ | VerneMQ 2.2 |
|---|---|---|---|---|---|
| Clustering model | masterless mesh (authenticated SWIM + HRW placement); Raft lease group for config only | ✖ none (bridges only) | Mria: core nodes (full mesh) + replicants; **production clustering requires a commercial license** (BSL) | ✖ single node (bridge to cloud) | masterless; fully-replicated EC metadata (SWC) |
| Session queues replicated across nodes | ✅ **default** (2 copies, both ack — configurable 2–7 per cluster, ADR 0080; epoch-fenced) | n/a (single-node disk persistence) | ⚠️ opt-in "durable sessions" feature, non-default (per EMQX docs) | ⚠️ single-node SQLite cache | ✖ node-local only; **documented: lost on node death** |
| Acked QoS 1/2 survives node loss | ✅ proven under SIGKILL/partition harnesses (acked-facts oracle) — a group holding fewer copies than a majority of the members the node knows about — **capped at the replication factor**, so 2 copies on a 3-node cluster and still 2 on 5 or 7 — **REFUSES** new durable promises by default (QoS≥1 acks withheld so sources redeliver; retained mutations queue) rather than acking on a shrunken quorum; a node that has never known peers still serves fully, a publish for a durable session whose owner is gone is still acked-and-dropped by the no-known-subscriber path (and on a co-subscribed filter the ack rides ANY one subscriber's storage — `Accepted` = stored for at least one owed subscriber, not every one, issue #305), and a correlated restart of a quorum still loses; per ADR 0072 an MQTT 5 publisher may additionally weaken **its own** ack per message (`mqttd-durability: local|relaxed`) — but only when the operator opted in with `MQTTD_ALLOW_RELAXED_PUBLISH`, and never weaker than requested. See [GUIDE Limitations](../GUIDE.md#limitations) | n/a | n/v | ✖ | ✖ documented |
| Elastic resize without data loss | ✅ grow/shrink/replace (ADR 0043; decommission drain verified) | n/a | n/v | n/a | ⚠️ graceful leave migrates queues; node death loses them |
| Partition behavior | CP, documented: minority retained writes queue-until-heal; sessions keep serving (ADR 0037) | n/a | n/v | n/a | default **fails closed cluster-wide** on detected netsplit; opt-in AP flags; documented "window of uncertainty" (lost wills, possible duplicate client ids); 2.2.0 bounds the metadata anti-entropy's sync calls and repair writes with timeouts, so a stalled peer no longer blocks it |
| Cross-node delivery under backpressure | TCP backpressure — nothing dropped | n/a | n/v | n/a | bounded buffer (default 10 KB), **drop + counter**; 2.2 adds a connect-ack handshake on internode links and write batching (`outgoing_clustering_flush_threshold`) |
| Session takeover safety | ✅ single-owner + identity-bound sessions (ADR 0031) | n/a | ✅ | n/a | ⚠️ leader-coordinated registration; duplicate ids possible during splits (documented); 2.2.0 fixed a takeover wedge during session draining |

## Security

| | mqttd | Mosquitto | EMQX 6.2 | NanoMQ | VerneMQ 2.2 |
|---|---|---|---|---|---|
| TLS stack | rustls on aws-lc-rs, **TLS 1.3 by default**; hardened 1.2 opt-in (ECDHE+AEAD allowlist, EMS required, loudly logged) | OpenSSL | OTP ssl | mbedTLS (1.3 n/v) | OTP ssl |
| mTLS client certs | ✅ identity from CN/SAN, no-fallback (ADR 0004) | ✅ | ✅ | ✅ | ✅ |
| Built-in authentication | mTLS + Argon2id passwords + JWT + **OIDC with live JWKS rotation** | password file + dynamic-security plugin | extensive built-ins (DB, JWT, HTTP, LDAP, …) | password file + HTTP auth | files/DB via plugins, chosen per listener since 2.2.0 (`auth_n` / `auth_z`); no built-in OIDC |
| Authorization | deny-by-default TOML ACLs, `%i`/`%c`, connect ACL; a denied MQTT 5 publish is answered `0x87 Not authorized` | `acl_file` + dynsec | built-in authz sources | HOCON ACL | `vmq_acl` file / DB plugins |
| Policy hot reload | ✅ validate-before-swap, **and the reload sweeps live state** — revoked cert/user/grant evicts running sessions and flows (ADR 0040) | ⚠️ SIGHUP reloads ACL and password files (TLS certificates too from 2.1); dynsec delete/disable disconnects the client, but file changes leave connected clients alone | ✅ authn/authz changes via API or dashboard; certificate files re-read every 120 s; the effect on connected clients is not documented | ⚠️ `nanomq reload` covers basic/sqlite/auth/log sections, not TLS; live effect not documented | ✅ ACL/password files re-read every 10 s, certificates via `vmq-admin tls clear-pem-cache` — and documented: active subscriptions and running TLS sessions are **not** affected |
| Audit trail | ✅ hash-chained, tamper-evident | not documented | n/v | not documented | not documented |
| Memory safety | Rust, `#![forbid(unsafe_code)]` | C | Erlang/BEAM | C | Erlang/BEAM |
| Release integrity | reproducible builds, keyless cosign signatures, SLSA provenance, SBOM — shipped with `v0.9.0` (15 signed assets) | — | n/v | — | — |

Every mqttd insecure mode (plaintext, anonymous, unenforced ACL) is opt-in and loudly
logged; the same is not uniformly true elsewhere (e.g. NanoMQ defaults to
`allow_anonymous = true`, as does Mosquitto below 2.0).

## Operations, observability, integration

The three admin rows, the policy-reload row and the Kubernetes row were re-verified on 2026-10-01 against each project's own documentation
(Mosquitto 2.1 `mosquitto.conf(5)` and release review, HiveMQ's edition docs, NanoMQ's CLI and
HTTP API pages, VerneMQ's status page and HTTP listener docs).

| | mqttd | Mosquitto | EMQX 6.2 | NanoMQ | VerneMQ 2.2 |
|---|---|---|---|---|---|
| Metrics | Prometheus + OTLP push + k8s probes; opt-in per-rule statistics and an opt-in rule trace on `$SYS` — no broker statistics there ([ADR 0084](adr/0084-watching-and-editing-rules-live.md)) | `$SYS` topics | dashboard + Prometheus + `$SYS` | HTTP API + Prometheus endpoint + limited `$SYS` events | Prometheus + `vmq-admin` |
| Admin API (HTTP) | ✅ its own mTLS listener, viewer/operator roles, every request audited; the cluster view from any node, clients/sessions/subscribers, an ACL dry run, reload with outcome, kick/purge, cordon, the rules with a check and a dry run; writes no config except the rules file, for a subject listed in `[rules] admin_writers` (off by default, ADR 0084) ([ADR 0081](adr/0081-admin-api.md), [ADMIN-API.md](ADMIN-API.md)) | ⚠️ 2.0: none (dynsec is over MQTT `$CONTROL` topics); 2.1: an **experimental** `http_api` listener with read-only broker-info endpoints and **no authentication** — the manual says to front it with a reverse proxy | ✅ REST API | ✅ HTTP API (stats, clients, subscriptions, config reload) | ✅ HTTP management API |
| Admin CLI | ✅ `mqttd --admin`, the same binary (works in the distroless image) ([ADMIN-CLI.md](ADMIN-CLI.md)) | ⚠️ `mosquitto_ctrl`: dynamic-security users/roles/ACLs and plugin listing, not runtime inspection | ✅ `emqx ctl` | ⚠️ `nanomq` start/reload; `nanomq_cli` is a client/rules tool | ✅ `vmq-admin` (sessions, cluster, config) |
| Admin dashboard (web UI) | ✖ **by design** — the admin API and CLI instead; a provisioned Grafana demo for metrics (ADR 0020, 0081); the live rules demo's editor is a separate container on the admin API, not part of the broker (ADR 0084) | ⚠️ 2.1: an **experimental** dashboard served by the `http_api` listener | ✅ | ✖ (third-party projects only) | ⚠️ built-in read-only **status page**; full UIs are third-party |
| Rule engine | ✅ EMQX rule SQL, no sinks — since `v1.2.0` ([RULES.md](RULES.md), ADR 0083): `SELECT`/`FOREACH` with EMQX's built-in functions, `republish` and `console`, evaluated once per message on its landing node's connection task (scales with the cluster), a QoS 1/2 ack waits for the derived messages; opt-in per-rule statistics and trace on `$SYS`, and rules editable through the admin API (ADR 0084); data sinks remain the CI-tested **external-consumer pattern** ([INTEGRATION.md](INTEGRATION.md), ADR 0063) | ✖ | ✅ SQL | ✅ SQL (full build) | ✖ |
| Bridging | ✅ standalone bridge, deny-by-default directional rules, hop-count loop prevention, spool (ADR 0025) | ✅ built-in (the reference implementation) | ✅ data-integration bridges | ✅ TCP/QUIC/AWS bridges | ✅ basic `vmq_bridge` |
| MQTT-SN / CoAP gateways | ✖ | ✖ (separate projects) | ✅ (SN, CoAP, LwM2M, …) | ✖ (DDS/SOME-IP/ZMQ instead) | ✖ |
| Kubernetes | Helm chart: StatefulSet, per-pod PV, decommission-draining scale-down, automatic cert/policy rotation via file-watch, PVC lifecycle on shrink (ADR 0047). A Kubernetes **operator** (`MqttdCluster` CRD, split-brain detection and fencing, brownout PVC expansion — ADR 0055) is end-to-end tested and **packaged**: an install chart (`deploy/helm/mqttd-operator`) plus a signed, SBOM-attested image cut by the release pipeline (first published at v0.9.1). The chart-only path stays fully supported; the CRD is v1alpha1, schema-pinned in CI | — | Operator + Helm | container image only (no official chart or operator) | official Helm chart (`docker-vernemq`, 2.2.0 in 2026-08); `vmq-operator` sees only dependency bumps (last 2025-08) |
| Config | TOML + env, strict schema, `--check-config`, whole-config hot reload | conf file, SIGHUP | HOCON + dashboard/API | HOCON + env, hot reload | conf file + env mapping, live reconfig |

## Operational limits & resource governance

What an operator can *bound*. mqttd's quota layer is ADR 0041
(refuse-at-the-edge: reason codes and backpressure, never silent drops); every knob
below ships **unset = unbounded** except where a default is printed — the sizing
consequences and a bounded-node recipe live in [SIZING.md](SIZING.md).
Packet-size enforcement is compared in the Protocol table above.

| | mqttd | Mosquitto | EMQX 6.2 | NanoMQ | VerneMQ 2.2 |
|---|---|---|---|---|---|
| Max connections | ✅ global + per-IP (`MQTTD_MAX_CONNECTIONS`, `_PER_IP`), refused at accept before TLS work | ✅ `max_connections` | ✅ per-listener | n/v | ✅ `listener.max_connections` (default 10 000) |
| Queued/offline messages per session | ✅ count, default 100 000, overflow `drop-oldest` or `reject-newest` (`MQTTD_MAX_QUEUED_MESSAGES`, `MQTTD_QUEUE_OVERFLOW`) — both overflow policies **ack-and-drop** at the cap: the default `drop-oldest` truncates the oldest *already-acked* entries out of the durable queue, `reject-newest` acks and sheds the newest (counted `publish_dropped{reason="queue-overflow"}`); ✖ **no byte-based cap** — accepted, tracked (ADR 0041 amendment T6; issue #241 byte-bounded the in-memory backlog and deliberately did **not** claim this one, because an exact byte total on disk needs a *persisted* per-session counter). The same ack-and-drop arm is now also reachable at the in-memory backlog's byte bound (`publish_dropped{reason="backlog-overflow"}`), which an operator can set low enough to make routine | ✅ count (`max_queued_messages`, default 1000) **and bytes** (`max_queued_bytes`) | ✅ `max_mqueue_len` (default 1000); byte variant n/v | ⚠️ `msq_len`; byte variant n/v | ✅ `max_online_messages` / `max_offline_messages` (1000/1000) |
| Subscriptions per client | ✅ `MQTTD_MAX_SUBSCRIPTIONS_PER_CLIENT` (per-slot `0x97`) | n/v | ✅ | n/v | ✅ `max_subscriptions_per_client` (global, 2.2.0) |
| Publish rate limiting | ✅ token bucket + TCP backpressure — pause, not drop (`MQTTD_MAX_PUBLISH_RATE`) | ✖ | ✅ rate limiters | n/v | n/v |
| Retained-store bound | ✅ topic count (`MQTTD_MAX_RETAINED_MESSAGES`); overwrite/clear always allowed | ✖ | ✅ retainer limits | n/v | n/v |
| Sessions cap | ✅ `MQTTD_MAX_SESSIONS` (new refused; resume never refused) | ✖ | ✅ | n/v | n/v |
| Disk bound / full-disk behavior | ⚠️ one aggregate high-water mark (`MQTTD_STORE_MAX_BYTES`) → **brownout**: growth writes refused — subscriber acks/reads/expiry continue, while a `QoS` ≥ 1 publisher is **refused** (v5 `0x97`, v3.1.1 no ack + close) rather than acked for a message the store will not take — cross-node too, as a peer-bus verdict; mid-rolling-upgrade an older link degrades to a withheld ack + close (issue #238); disk-full itself fails closed, crash-tested mid-write (ADR 0044 P2). Detection lag ≤ `MQTTD_WATERMARK_POLL` (shipped `v0.9.1`; default 10 s, 1 s within 10% of the mark), so the total can overshoot by one interval's growth. ✖ no per-store quota (ADR 0041 amendment T9) — the aggregate is the enforcement point **because** two of the four stores have no refusable client write (`replicas` grows from peers' committed appends, `lease` from consensus); a WARN naming any store above 70% of the mark is the visibility half | ⚠️ persistence file + autosave, no quota | n/v | n/v | n/v (node-local LevelDB) |
| Total-memory limit | ⚠️ **watermark, not a ceiling**: `MQTTD_MEMORY_MAX_BYTES` → brownout (growth refused; subscriber acks/reads/expiry/resumes continue, while a `QoS` ≥ 1 publisher is refused — v5 `0x97`, v3.1.1 no ack + close, cross-node as a peer-bus verdict (older links mid-upgrade: withheld ack + close) — ADR 0041 T8/T11/T12). Cannot stop RSS rising: the mark is sampled, so overshoot ≤ `MQTTD_WATERMARK_POLL x allocation rate` (shipped `v0.9.1`; default 10 s, 1 s within 10% of the mark) — the container limit is still the hard bound, and it needs `/proc` (Linux). **A genuine loss against mosquitto**: it has a hard cap and we have none, by decision — though the cap is on mosquitto's own tracked allocations rather than on RSS, so it too leaves the container limit as the true bound; it pays for that with failing allocations (refused packets, lost messages), where brownout keeps standing state and tells the publisher | ✅ `memory_limit` (hard cap on its own TRACKED allocations — enforced in mosquitto's allocator wrappers, so it does not bound RSS: library allocations, stacks and fragmentation sit outside it; allocation failures are the cost) | ⚠️ per-connection `force_shutdown` (heap default 32 MiB + mailbox 1000) — kills the connection, not a broker-wide cap | n/v | n/v |
| Per-connection write buffering | ✅ (all four knob names shipped `v0.9.1`) all **three** per-subscriber in-memory structures are operator-lowerable (issue #241, ADR 0041 amendment T10): the flow-control backlog in **messages and bytes** with exact accounting (`MQTTD_MAX_BACKLOG_MESSAGES` default 10 000, `MQTTD_MAX_BACKLOG_BYTES` off by default, drop-oldest, `publish_dropped{reason="backlog-overflow"}`, the WARN naming which bound fired); the **in-flight window** via a ceiling on the effective outbound Receive Maximum (`MQTTD_MAX_INFLIGHT_MESSAGES` — a gate on the wire window, which sheds nothing itself, though the surplus it holds back waits in the drop-oldest backlog, so it is not loss-free end to end; unset it is 65 535, which was the *largest* of the three and previously had no knob at all); and the outbound channel's bytes (`MQTTD_MAX_OUTBOUND_BYTES`, `QoS` 0 shed only) beside its fixed 10 000-packet cap. Unset, the worst case is `(65 535 + 10 000 + 10 000) x MQTTD_MAX_PACKET_SIZE` ≈ 84 GiB per stalled subscriber — the number this row used to state as ~10 GiB counted the backlog alone. ⚠️ the backlog byte bound **sheds already-acked messages without telling the publisher** (the arm below, reached earlier); refusing the publisher instead is accepted as strictly better and tracked (0041-T15). Note the axis split against mosquitto: its `max_queued_bytes` bounds the **offline (disk)** queue, which is our still-open T6 — this is parity on the RAM axis, not on disk; its `max_inflight_messages` is the analogue of our new ceiling | ⚠️ bounded by `max_queued_bytes` (which is the OFFLINE queue) + `max_inflight_messages` | ⚠️ per-connection `force_shutdown` heap cap | n/v | n/v |
| Auth-failure penalty | ✅ per-source threshold + decay, bounded table (`MQTTD_AUTH_PENALTY_*`; default off) | ✖ | ✅ flapping detect / banning | n/v | n/v |

## Licensing & distribution

| | mqttd | Mosquitto | EMQX | NanoMQ | VerneMQ |
|---|---|---|---|---|---|
| License | **Apache-2.0, everything** | EPL-2.0 / EDL-1.0 | **BSL 1.1** since 5.9 (2025): single node free, production clustering commercial, each release converts to Apache-2.0 after 4 years; last Apache line (5.8) EOL 2026-02-28 | MIT | Apache-2.0 **source**; official binaries/images under EULA — paid for commercial production since 1.10 (2019) |
| Binaries | signed (keyless cosign), reproducible, SBOM-attested, multi-arch, free — shipped with `v0.9.0` | free | free image; features licensed | free | EULA (free to test) |
| Paid tier | support/SLA only — no gated features (project principle) | none (foundation project) | license-gated production features | none | binary packages + support |

## The two names newcomers ask about: HiveMQ and AWS IoT Core

Neither is in the benchmark set (ADR 0048 compares self-hostable, like-for-like brokers),
but they are the names most evaluations start from, so their shape belongs here. Claims
below are limited to each vendor's own published positioning. Their **published cluster
benchmark figures** (HiveMQ's 1M msg/s on 40 nodes; EMQX's 1M msg/s on 23 × 64 cores) are
quoted — **not reproduced**, with every workload difference beside them — in
[EVIDENCE.md § Against published cluster benchmarks](benchmarks/EVIDENCE.md#against-published-cluster-benchmarks).

- **HiveMQ** is an enterprise MQTT platform: full MQTT 5, mature tooling, and clustering —
  in the **commercial** edition. The Apache-2.0 HiveMQ Community Edition is single-node
  (clustering, and most of the operational platform, are enterprise features). If the
  comparison is "open-source clustered broker", HiveMQ CE is not in that category; the
  commercial edition competes on maturity and support, which this project does not claim
  to match.
- **AWS IoT Core** is a managed MQTT-compatible service, not a broker you run: no cluster
  to operate, per-message pricing, deep AWS integration — and a **protocol subset**. Most
  notably it does not support QoS 2 (publishes at QoS 2 are rejected), and its retained
  messages, session lifetimes and payload sizes are governed by service quotas rather than
  configuration. If exactly-once delivery, self-hosting, data locality, or broker-level
  control matter, it is a different product category; if "no broker to operate" is the
  requirement, nothing self-hosted competes with it.

## Footprint & maturity — where we lose

- **Footprint:** NanoMQ (sub-MB binary claims, ~4.6 MB image) and Mosquitto (a few-MB
  single-threaded C daemon) beat everyone; mqttd's distroless image is ~14 MB; EMQX and
  VerneMQ carry a BEAM runtime. If kilobytes decide, mqttd is not the answer.
- **Maturity:** Mosquitto has been ubiquitous since ~2010; EMQX runs enormous fleets;
  VerneMQ has a decade of production; NanoMQ is LF Edge-backed. **mqttd has a
  release (`v0.9.0`) but no operational track record and no production users.** The mitigations are verifiability (reproduce the
  build, check the signature, read the SBOM), two foreign-client conformance oracles in
  CI, and a continuous-assurance program (fuzzing, soak, fault/upgrade harnesses) — but
  a mitigations list is not a track record, and pretending otherwise would break this
  document's own rules.
- **Performance:** no cross-broker numbers are printed here, deliberately.
  - **mqttd's own figures** are in [RIG2-RESULTS.md](benchmarks/RIG2-RESULTS.md), the
    benchmark rig of ADR 0090. Durable QoS 1, ack after fsync and a quorum copy, carries
    142,800 msg/s on 3 nodes with the 1.3.0 release and 292,200 on 10 with its candidate,
    with no message lost. QoS 1 with clean
    sessions carries 270,800 and 875,900, and QoS 0 340,300 and 973,200.
  - **Comparing with the vendors** is done in [EVIDENCE.md](benchmarks/EVIDENCE.md), next
    to their published figures. It isn't a reproduction.
  - **No other broker has been measured on this rig yet.** The earlier single-node
    comparison is kept as a dated record in
    [SINGLE-NODE-COMPARISON.md](benchmarks/SINGLE-NODE-COMPARISON.md).
  - **Micro-baselines** are in [BASELINE.md](benchmarks/BASELINE.md).

## Sources & staleness

Competitor facts: official docs, changelogs, release notes, Docker Hub metadata, and
source (researched 2026-07-29 → 2026-08-03; VerneMQ cluster behavior additionally from
its documented netsplit semantics and public issue tracker). mqttd facts: this
repository at `v0.9.0`. Cells marked n/v were not verified and are treated as unknown,
not as absent. This file is re-checked at every cross-broker benchmark re-run
(per release, ADR 0048 §5); staleness beyond one release cycle is a defect.

## Changelog

- 2026-10-28 — VerneMQ re-checked against 2.2.1 (2.2.0 on 2026-08-09, 2.2.1 on 2026-09-17), and the column renamed 2.2.
  - **Better in 2.2:** per-listener auth plugin chains, a per-client subscription cap, fanout sharding, a connect-ack handshake and write batching on internode links, bounded anti-entropy timeouts, a takeover wedge fixed, and stale shared subscriptions after a trie restart fixed.
  - **Unchanged:** session queues are still node-local (the clustering docs: persisted QoS 1/2 messages "aren't replicated to the other nodes", and offline messages on a leaving node are lost), the operator still sees only dependency bumps, and commercial use of the binaries still needs a yearly subscription.
- 2026-10-28 — Performance: mqttd's figures now come from the benchmark rig of ADR 0090
  ([RIG2-RESULTS.md](benchmarks/RIG2-RESULTS.md), 3 and 10 nodes, 1.3.0 candidate). The
  single-node comparison and the earlier scale-out cards stay as dated records. The
  Durability row names the segment log, the default for new data dirs from 1.3.0.
- 2026-10-25 — The README's feature matrix (with its HiveMQ CE column), its feature list and
  its Open == Enterprise section moved here unchanged, as *The matrix at a glance* and
  *mqttd's feature list*; the README keeps a subset of the matrix rows. No cell changed, so
  the date above stays.
- 2026-10-12 — `v1.2.0` is the first release with the rule engine: the Rule engine row's
  "unreleased" marker is dropped. Nothing else in the row changed.
- 2026-10-08 — ADR 0084: the Metrics, Admin API, Admin dashboard and Rule engine rows say
  what mqttd now publishes on `$SYS` (opt-in rule statistics and trace, no broker
  statistics) and that the admin API can write the rules file for a listed writer; the
  date above moves with them.
- 2026-10-07 — Rule-engine row and the "do not choose mqttd (yet)" paragraph rewritten for
  ADR 0083: mqttd runs EMQX's rule SQL in the broker (`republish`/`console`, no sinks),
  unreleased and so marked; data sinks remain the external-consumer pattern. ADR 0063 §1's
  "no rule engine" clause is superseded in part.
- 2026-08-19 — `v1.0.0` released: the header compares it, and the ADR 0039 promise
  moves from "what the freeze will put in force" to **in force**.
- 2026-08-18 — Version refresh for the `v0.9.1` release and the 1.0 freeze: header
  now compares `v0.9.1` and states the ADR 0039 promise that `v1.0.0` puts in force;
  the watermark-poll and write-buffering knobs shipped in `v0.9.1`, so their
  "unreleased" markers are dropped.
- 2026-08-15 — Per-connection write-buffering row rewritten for issue #241 (ADR 0041 T10): all
  three per-subscriber in-memory structures are now operator-lowerable, and the row's old
  "~10 GiB per stalled subscriber" understated the worst case — it counted the flow-control
  backlog alone, while the in-flight window (unset: 65 535 messages, previously with no knob at
  all) is the largest of the three, so the honest unset figure is ~84 GiB. All four knob names
  post-date `v0.9.0` and are marked unreleased accordingly. Corrected on review: the in-flight
  ceiling was described as "a pure gate, nothing dropped", which is true of the gate itself but
  not end to end — the surplus it holds back waits in the drop-oldest backlog, so a tight
  ceiling paired with a tight backlog bound sheds MORE, not less. mosquitto's `max_queued_bytes`
  bounds the OFFLINE queue (our still-open T6), so this is parity on the RAM axis only.
- 2026-08-14 — Kubernetes row: the operator is packaged (install chart + release-pipeline
  image, ADR 0055 T8 / issue #252); "built but not installable" removed.
- 2026-08-14 — The durable path now has published numbers (issue #244): the Performance
  bullet cites [DURABLE-PATH.md](benchmarks/DURABLE-PATH.md), a tracked artifact with
  end-to-end acked QoS 1/2 throughput and latency against a real quorum, measured
  single-host and labelled dev-grade in its first paragraph. Cross-broker numbers and
  the scaling curve remain unpublished and unrun; the multi-host invocation is now
  documented rather than merely owed. The citation guard in
  `scripts/check-readme-facts.py` widened from this file alone to the README and every
  `docs/benchmarks/*.md`.
- 2026-08-14 — Governance rows rewritten for issue #243 (0041-T14): the *Disk bound* and
  *Total-memory limit* cells gained the detection-lag numbers (`MQTTD_WATERMARK_POLL`,
  default 10 s and 1 s near the mark) and the argument for why the disk mark is aggregate
  **by design** (two of the four stores have no refusable client write), and the
  memory row now states the missing ceiling as a decision with its cost rather than an
  omission. Also narrowed on review: mosquitto's `memory_limit` caps its own *tracked*
  allocations inside its allocator wrappers, not process RSS — the earlier wording
  overstated a competitor's guarantee in the direction that flattered neither party
  accurately. Both knob names post-date `v0.9.0`, so they are marked as unreleased below.
- 2026-08-14 — Drift sweep from the 2026-08-13 panel (issue #253): the header's
  benchmark citation pointed at a results file under bench/results/ that is not
  tracked in this repository (that directory is gitignored) — the one document
  claiming verifiability had a dangling citation;
  it now says plainly that the results are unpublished and points at issue #244. The
  2026-08-11 changelog bullet below asserted "v0.9.0 shipped 2026-07-22", which is the
  **RC** date — the release itself shipped 2026-08-07 (verified against the GitHub
  release list); corrected in place. `scripts/check-readme-facts.py` now asserts this
  file's citations resolve to tracked files and that the README's stated date matches
  this header, so both classes fail CI instead of waiting for the next panel.
- 2026-08-13 — The subscription-identifiers cell is rewritten (issue #245): it read
  "not delivered (codec-only; tracked)", which was true of the *feature* but omitted that
  the wire actively claimed the opposite — MQTT 5.0 §3.2.2.3.12 makes an absent CONNACK
  `0x29` mean "supported". mqttd now advertises `0x29 = 0`, refuses an identifier-bearing
  SUBSCRIBE with DISCONNECT `0xA1`, and refuses a client PUBLISH carrying one with `0x82`
  ([MQTT-3.3.4-6]). Delivery itself remains unimplemented and is tracked by #266.
- 2026-08-11 — Corrections from the review-panel re-run, which found this file stale in
  seven checkable places (all five reviewers hit at least one): release status
  ("unreleased"/"first tag pending" — v0.9.0 shipped 2026-08-07; its RC on
  2026-07-22), the date header, the
  assigned-client-id cell (the code ASSIGNS for clean sessions and refuses only
  persistent ones — the cell under-claimed against ourselves), the TLS cell (1.2
  hardened opt-in shipped), the overflow modes (`reject-newest`, not `disconnect`), and
  the EMQX version framing (docs cells 6.2.2, benchmark 5.8.6).
- 2026-08-11 — Added the HiveMQ / AWS IoT Core section (the two names newcomers ask
  about were absent). Claims limited to vendor-published positioning; both are outside
  the ADR 0048 benchmark set (not self-hostable like-for-like).
- 2026-08-04 — Kubernetes row: chart hardening (file-watch rotation, PVC lifecycle)
  and the recorded no-operator decision with reopen triggers (ADR 0047 amendment).
- 2026-08-04 — Added "Operational limits & resource governance" (the ADR 0041 surface
  was implemented but absent here). Competitor limit cells verified against mosquitto
  man pages, EMQX 5.x/latest MQTT config docs, and VerneMQ options/listeners docs this
  date; unverified cells print n/v. mqttd's missing byte-based queue cap and
  total-memory limit are printed as losses with their tracking tasks.
