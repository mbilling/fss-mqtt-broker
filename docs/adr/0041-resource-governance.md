# ADR 0041 — Resource governance (admission caps, per-client quotas, bounded state)

- **Status:** Accepted
- **Date:** 2026-07-05
- **Deciders:** project maintainers
- **Delivery:** [docs/delivery/0041-resource-governance.md](../delivery/0041-resource-governance.md) — plan, progress, and changelog
- **Related:** [ADR 0012](0012-flow-control.md) (Receive Maximum — the one per-client quota
  that exists; its inbound QoS 1 enforcement is finished here), [ADR 0011](0011-topic-aliases.md)
  (the bounded-alias-table precedent), [ADR 0017](0017-durable-attach-readiness.md) (the
  attach-storm mitigation — the recorded DoS framing this generalizes),
  [ADR 0009](0009-mqtt5-expiry.md) (expiry, the *time* bound complementing these *size*
  bounds), [ADR 0018](0018-on-disk-persistence.md) (the redb stores this puts under a
  disk watermark), [ADR 0020](0020-metrics-and-observability.md) (bounded-cardinality
  metrics; the pressure gauges land there), [ADR 0034](0034-foreign-client-interop-conformance.md)
  (reason-code conformance for the new rejections)

> This record states the decision only. How it is being built and how far along it is live
> in the [delivery doc](../delivery/0041-resource-governance.md).

## Context

The broker bounds what a **single frame, packet, or session object** can cost: the read
buffer (1 MiB), the peer frame (16 MiB), the flow-control backlog (10 000, drop-oldest —
two operator-set dimensions since the issue-#241 amendment below),
the offline queue (100 000, drop-oldest), the topic-alias table (16), the durable retained
mutation queue (1024), pre-CONNECT and auth-round timeouts. Each has a defined at-bound
behavior, and each is tested.

What is **not** bounded is everything an attacker — or an enthusiastic fleet — can have
*many* of:

- **Connections.** No cap on concurrent connections, none per source IP. Every accept
  loop spawns unconditionally; `SERVER_BUSY (0x89)`, `CONNECTION_RATE_EXCEEDED (0x9F)`,
  and `QUOTA_EXCEEDED (0x97)` exist in the codec and are never emitted.
- **Authentication attempts.** No rate limit, lockout, or backoff on failed CONNECTs.
  Argon2id makes each password check deliberately expensive — which, uncapped, hands an
  unauthenticated attacker a CPU lever, not just a brute-force one.
- **Per-client state.** Subscriptions per client are unbounded, and one SUBSCRIBE packet
  (bounded only by the 1 MiB frame) can carry hundreds of thousands of filters, each
  growing the routing table that every publish linearly scans. Publish rate is unbounded.
- **Global state.** The retained store accepts unbounded distinct topics from any client
  authorized to publish; total sessions (hence hub maps and durable rows) are unbounded.
  All of these *counts* are observable (ADR 0020) — none is *governed*.
- **Disk.** The redb stores grow with retained topics, sessions, and offline queues
  (100 000 messages *per session*); there is no size visibility and no watermark. On
  disk-full, the QoS ≥ 1 ack path fails closed (the publisher retries), but a cross-node
  offline enqueue failure is logged and dropped — inconsistent.
- **Operator control.** The one per-session anti-OOM lever that exists (`QueueLimits`)
  has no production configuration surface; the 1 MiB frame cap is a hard-coded
  placeholder that MQTT 5's Maximum Packet Size property was designed to negotiate.

The capability plan has carried this as an explicit bullet since day one ("rate limiting,
connection caps, max packet size, slow-loris protection; per-client and per-listener
quotas"). It is pre-release area ③ because at the first release these change from code
edits into operator-visible behavior contracts.

## Decision

**Every resource a client can multiply gets a cap; every cap gets a defined, tested
at-bound behavior and a metric. Caps are enforced at the cheapest possible point, prefer
pushback over punishment, and ship with generous defaults that an operator can tune with
env vars — in the same style as every bound the broker already has.**

### 1. Admission caps: refuse before spending

A global **max-connections** cap (default generous, `MQTTD_MAX_CONNECTIONS`) and a
**per-source-IP** cap (`MQTTD_MAX_CONNECTIONS_PER_IP`) are enforced **at accept, before
the TLS handshake**: an over-cap connection is closed immediately, counted, and logged.
Completing a TLS handshake (or an MQTT exchange) just to say `SERVER_BUSY` would spend
exactly the CPU the cap exists to protect — the polite CONNACK is reserved for caps that
require knowing who the client is. The per-IP table is itself bounded (an LRU of source
addresses), because an accounting structure that grows per-attacker would be the
vulnerability it guards against.

The existing pre-CONNECT timeout already covers slow-loris; it is unchanged.

### 2. Auth-failure pushback: failed attempts buy delay

Repeated authentication failures from a source IP put that IP in a decaying **penalty
box** (token bucket refilled over time): while penalized, new connections from it are
closed at accept, before any Argon2 work. This converts a brute-force or CPU-burn attempt
into a self-limiting trickle without any persistent lockout state to administer (and no
lockout lever an attacker can aim at a *victim's* credentials — the penalty keys on the
attacker's address, never on the username). Audited and counted; bounded like the per-IP
table.

### 3. Per-client quotas: the spec's own answer codes

- **Subscriptions per client** (`MQTTD_MAX_SUBSCRIPTIONS_PER_CLIENT`): a SUBSCRIBE filter
  that would exceed the cap is answered `0x97 Quota exceeded` (v5) / `0x80` failure
  (v3.1.1) in its SUBACK slot — per filter, so a partially-acceptable packet degrades
  instead of failing whole. The session keeps working.
- **Publish rate** (`MQTTD_MAX_PUBLISH_RATE`, messages/second, token bucket per
  connection): an over-rate publisher is **throttled by pausing the socket read** — TCP
  backpressure, the transport's native flow control. No packet is dropped, no session is
  killed, v3.1.1 and v5 behave identically, and a compliant-but-bursty client just slows
  down. Sustained abuse saturates its own connection, not the broker.
- **Inbound Receive Maximum, finished** (the ADR 0012 §3 deferral): QoS 1 overruns now
  count against the advertised quota exactly as QoS 2 already does — `DISCONNECT 0x93`.

### 4. Global state caps: growth is a grant

- **Retained topics** (`MQTTD_MAX_RETAINED_MESSAGES`, a global count): a retained publish
  that would create a **new** topic beyond the cap is refused — v5 gets
  `PUBACK/PUBREC 0x97 Quota exceeded`; v3.1.1 (which has no reason codes) delivers the
  message to live subscribers but does **not** retain it, loudly logged and counted.
  Overwriting or clearing an existing retained topic always works — the cap stops
  *growth*, never maintenance.
- **Total sessions** (`MQTTD_MAX_SESSIONS`): a CONNECT that would create a **new** session
  beyond the cap is refused with `0x97` (v5) / `0x03 Server unavailable` (v3.1.1);
  resuming an existing session always works — a full broker keeps serving its existing
  fleet and refuses only strangers.
- **Maximum Packet Size, negotiated** (`MQTTD_MAX_PACKET_SIZE`, default the current
  1 MiB): the transport read-buffer cap stops being a silent constant — the broker
  advertises it as the MQTT 5 Maximum Packet Size property in CONNACK, honors the
  *client's* advertised maximum on the outbound path (a message too large for the client
  is dropped for that subscriber, per spec, counted), and closes on inbound overrun as
  today. The placeholder becomes the contract.
- **Offline queue, operator-tunable**: `QueueLimits` gets its env vars
  (`MQTTD_MAX_QUEUED_MESSAGES`, and the drop policy), wiring the existing mechanism to
  the operator instead of only to tests.

### 5. Disk watermark: brownout, not blackout

Each redb store reports its file size as a gauge (ADR 0020). A soft **high-water mark**
(`MQTTD_STORE_MAX_BYTES`, off by default) puts the durable plane into **brownout** above
it: writes that *grow* state (new retained topics, new sessions, offline enqueues) are
refused with the same at-bound behaviors as §4, while acks, deletes, reads, expiry, and
resumes — everything that shrinks or maintains state — continue. Three growth writes are
deliberately exempt, each protecting an honesty property worth more than its bytes: the
inbound `QoS` 2 dedup record (written before the refusal is decided, #165's ordering),
SUBSCRIBE persistence, and the detach spill of already-accepted messages — so session
metadata still grows slowly under a sustained brownout (the enumeration in
`store_watch.rs`'s module doc is the authoritative list). A broker approaching
disk-full degrades to read-mostly instead of hitting the cliff where redb commits start
failing mid-write. The disk-full failure paths are made uniformly fail-closed while at
it (today a cross-node offline enqueue failure drops the message where the local ack
path correctly refuses to ack).

**As delivered — the cadence is a knob, and it bounds both overshoot and recovery
(0041-T14, issue #243).** The watcher interval is no longer the hard-coded 10 s this section
was first delivered with: `MQTTD_WATERMARK_POLL` / `[limits] watermark_poll_secs` (default
10, range 1-300, refused in `validate()`) sets it for BOTH axes, and each watcher
self-accelerates to `poll / 10` (floor 1 s, never longer than the configured value) while
its last sample sat within 10% of the mark. So the overshoot the mechanism concedes is
`interval x growth rate` plus the write in flight — a number the docs now print — and the
same interval bounds RECOVERY: a browned-out node is by definition inside the band, so this
is how long the T11 publish refusal outlives the pressure that caused it. The enumeration
of what "refused" means is unchanged, but it gains a FOURTH non-airtight edge, and unlike
the three above it can be full message payloads: a browned-out node keeps applying its
peers' already-committed appends into `replicas.redb` for groups it merely FOLLOWS, because
the refusal is decided at the group's session owner and `brownout` is consulted nowhere in
`mqtt-cluster`. Refusing there would thin the group's replica count rather than enforce a
watermark, which is `min_replicas`' business — so it stays, documented (`store_watch.rs`
remains the authoritative list). Also delivered: an edge-triggered WARN naming any single
store holding more than 70% of the aggregate mark (clearing below 60%), which is the
visibility half of T9.

**As delivered — the publisher's ack under brownout (0041-T11, issue #238).** The "acks …
continue" above meant ack *processing* — subscriber PUBACKs, deletes, truncation, the
things that **shrink** state. It was implemented as something else: a `QoS` ≥ 1 publisher
still received a PUBACK for a growth write brownout had refused, so for an offline
persistent subscriber the message existed nowhere and nobody was ever told. That is a
standing violation of the product's headline claim, and this section's own last sentence
already commits to the opposite reflex.

As delivered: **a `QoS` ≥ 1 publish that needs a durable append it cannot get is refused,
not acked** — for online and offline persistent subscribers alike (delivering live with no
durable record would promise a redelivery the store cannot honour, the rule the store-error
path already followed). v5 is answered `PUBACK`/`PUBREC 0x97 Quota exceeded`; v3.1.1, which
has no reason byte, gets no ack and a connection close, exactly as the store-error path
does today — and that close is a *broker-initiated* close, so a v3.1.1 publisher's Will
fires ([MQTT-3.14.4-3]). Counted as `quota_rejections_total{reason="brownout-publish"}` —
a refusal the publisher is *told about* is not a loss, so `publish_dropped{reason="brownout"}`
covers the losses nobody is told about: the `QoS` 0 offline enqueue (nothing was owed) and
the lost durable copy of an *ungated* publish — a Will, a settle-window back-fill — whose
**live delivery still happens**: suppressing a live send is only justified when a publisher
is being told, and a Will has no publisher left to tell.

The refusal is decided **before any effect**: nothing is stored, nothing is sent live to
anyone, no retained value is overwritten, no peer forward leaves the node, and a shared
subscription's round-robin turn is not consumed. And it **travels** (0041-T12): when the
refusing node is a peer — the *common* case for an offline persistent subscriber, whose
quorum-replicated session usually lives on another node — the refusal crosses the peer bus
as a verdict (peer proto 7) and the origin answers its publisher with the same per-version
answer above. On a link still negotiating an older proto (the rolling-upgrade skew window,
never a permanent state) the verdict degrades to a withheld ack and a connection close, so
a v5 publisher can briefly see the v3.1.1 answer mid-roll. A cross-node *shared* delivery
refused by its selected member re-selects within the group before the publisher is
refused; an unreadable or failed verdict withholds the ack — never a fabricated answer.

The honest cost: MQTT's acknowledgement is per-PUBLISH, not per-subscriber, so a publish
matching **any** persistent subscriber at `QoS` ≥ 1 is refused as a whole. Brownout is
therefore a partial *publish outage* for those topics rather than a silent lie — the trade
this ADR prefers, and the reason the watermark is off by default. It is bounded by
construction: a v5 reason ≥ 0x80 releases the send-quota slot and makes the packet id
reusable ([MQTT-3.3.4-9], §4.9), so each refusal terminates in O(1) with an application-
level delivery error and no accumulated state on either side; a v3.1.1 close costs the
broker no per-attempt state and is paced by the client's own backoff. And it is
self-healing: brownout refuses only *growth*, so consumption, deletes and expiry drain the
store until the edge lifts.

Unchanged: the retained-growth refusal keeps §4/T4's answer (v5 `0x97`; v3.1.1 delivered
live, not retained) — and brownout gates retained *growth* through the same check, so a
v3.1.1 retained publish under brownout that owes no durable enqueue is likewise answered
with a plain PUBACK, delivered live, and not retained. The offline-queue overflow policies
also keep their ack-and-drop: the **default** `drop-oldest` truncates the oldest
*already-acked* entries out of a full session queue (`publish_dropped{reason="queue-overflow"}`)
and the opt-in `reject-newest` acks and sheds the newest — a cap's shed is the stated
policy rather than a failure to honour one.

### 6. One config and observability story

Every cap: an `MQTTD_*` env var, a generous default (a cap nobody hits until they need
it), validation at startup (a nonsensical value is a startup error, not a silent
misconfiguration), a bounded-label metric for its rejections/throttles
(`admission_rejected_total{reason}`, `quota_rejections_total{reason}` — the Prometheus
label is `reason`; `kind` is only the OTel attribute name — throttle counters,
store-size gauges — never per-client labels, ADR 0020 §3), and a line in the README's
configuration table. Limits are read at startup; hot-reloading them is deliberately out
of scope until there is operational evidence it is needed (the reload machinery exists,
ADR 0032 — adding limits to it later is mechanical).

## Consequences

- **Good:** a single client, address, or credential-guesser can no longer grow broker
  memory, disk, or CPU without bound; every rejection is spec-shaped (reason codes,
  TCP backpressure) rather than invented; operators get levers *and* gauges; the
  ADR 0012 deferral and the frame-cap placeholder are both paid off.
- **Cost:** accept-path bookkeeping (two bounded maps, a semaphore), a token bucket per
  connection, cap checks on the subscribe/retain/attach paths — all O(1) per operation;
  a dozen new env vars to document; store-size polling.
- **Risk:** a mis-set cap is a self-inflicted outage lever (the ADR 0040 risk, again).
  Mitigations: defaults generous enough to be invisible; caps that refuse *new* growth
  but never evict existing state (no cap disconnects a connected client or deletes
  data); startup validation; every rejection counted and attributable. Built test-first:
  each cap gets an at-bound test plus an under-bound test proving normal traffic is
  untouched.

## Alternatives considered

- **A general-purpose rate-limiting/quota framework (per-tenant classes, weighted
  buckets).** The broker has one operator and one trust domain per deployment today;
  tenant classes would be speculative structure. Single global + per-client caps cover
  the pre-release threat model; a tenancy layer can subsume them later. Rejected for now.
- **CONNACK `SERVER_BUSY` for over-cap connections.** Spec-polite, but requires
  completing the TLS handshake — the expensive step — for a connection the broker already
  decided not to serve; an amplification lever. Rejected in favor of close-at-accept
  (the reason codes are used where identity is already established: quotas, session cap).
- **Disconnect (`0x96 Message rate too high`) for over-rate publishers.** Lossy for
  bursty-but-compliant clients and creates reconnect storms (the ADR 0017 problem);
  read-pause throttling is invisible to a well-behaved client and self-limiting for an
  abusive one. The reason code remains available for a future hard ceiling. Rejected as
  the primary mechanism.
- **Byte-based bandwidth quotas.** Message-rate plus the (now negotiated) packet-size cap
  bounds bandwidth to `rate × size` with two understandable knobs; a third byte-rate knob
  adds config surface without a distinct threat. Deferred until evidence.
- **Username-keyed auth lockout.** Lets an attacker lock out a *victim* by failing their
  username on purpose — a denial-of-service lever aimed at legitimate users. The penalty
  box keys on source address only. Rejected.
- **Evict-oldest when a global cap is hit (sessions, retained).** Turns a cap into silent
  data loss for existing users in favor of strangers; refusing *new* growth is the
  fail-safe direction (matches the ADR 0040 principle that caps never destroy standing
  state). Rejected.
- **Hot-reloadable limits.** The ADR 0032 machinery could carry them, but limits differ
  from security policy: they change rarely and a restart is acceptable; keeping them
  startup-only avoids sweep semantics for capacity (what would "sweep" a lowered
  connection cap mean — mass disconnect?). Deferred with a recorded path back.

## Amendment (2026-08-04): byte-based bounds and a memory watermark

The 2026-08-04 pre-release sizing review (docs/SIZING.md, and the operational-limits
section it added to docs/COMPARISON.md) produced the evidence this ADR's deferrals
asked for. Three additions are **accepted**; implementation is tracked as 0041-T6..T8
in the delivery doc and ships as its own reviewed feature work.

1. **Per-session byte bound on the offline queue** (`max_queued_bytes`, env
   `MQTTD_MAX_QUEUED_BYTES`; unset = unbounded, both bounds enforced when both set —
   first reached wins, mirroring mosquitto's pairing). The count cap alone bounds
   memory/disk only when multiplied by `max_packet_size`: 100 000 messages × 1 MiB
   default packets is ~100 GiB *per session*. A count is not a budget; a byte bound
   is. Same overflow semantics as the count bound (`queue_overflow`).

2. **Bridge-spool byte bound.** The mqtt-bridge spool bounds messages (default
   10 000) but not bytes; the same count-is-not-a-budget argument applies to a
   boundary link buffering large payloads. A `max_bytes` joins `max_messages`,
   drop-oldest, counted.

3. **Process-memory watermark → brownout** (`memory_max_bytes`, env
   `MQTTD_MEMORY_MAX_BYTES`; unset = off). The RSS analogue of the T5 disk
   watermark, reusing its shape: a poller samples process RSS, an edge-triggered
   brownout refuses growth (new sessions, new retained topics, offline enqueues —
   all already-built refusal paths) while acks, reads, deletes, expiry, and resumes
   continue, and dropping below the mark restores growth. The 0041-T11 correction
   above is axis-agnostic — the brownout flag is the OR across axes — so the memory
   watermark refuses a `QoS` ≥ 1 publisher's ack identically to the disk one, and
   "acks continue" here likewise means subscriber/maintenance acks. This is
   deliberately NOT mosquitto's allocation-failure model (deny malloc at a heap cap)
   nor EMQX's `force_shutdown` (kill the connection process over a per-connection heap/mailbox
   bound): both destroy standing state or sessions; brownout refuses new growth,
   consistent with this ADR's founding principle. Operators who prefer a hard
   ceiling keep the container limit — the watermark's job is to make the limit
   unnecessary in the common case. (The issue-#243 amendment below puts a number on
   "watermark, not a ceiling": overshoot ≤ the watcher interval × the allocation rate, so
   the container limit must sit at least that far above the mark.)

Reaffirmed as deferred: per-tenant/weighted quota classes, byte-*rate* bandwidth
quotas (`rate × size` still bounds bandwidth; the additions above bound *state*, a
distinct axis), and hot-reloadable limits (unchanged reasoning).

## Amendment (2026-08-14): the watermarks' three conceded gaps, decided (issue #243)

A review panel attacked resource governance on three fronts: the memory watermark is not a
ceiling, the disk watermark is aggregate-only, and both watchers polled every 10 s. One ends
in code, one splits, and one is refused on merit. Recorded here because two of the three are
now *stated* limitations rather than tracked work, and a limitation with no argument behind
it decays into an excuse.

1. **The poll interval — fixed in code** (0041-T14). `MQTTD_WATERMARK_POLL`, default 10 s,
   range 1-300 (`validate()` refuses outside it, per §6), one knob for both axes because a
   `/proc/self/status` read and four `stat` calls cost the same nothing, plus near-mark
   self-acceleration to `poll / 10` (floor 1 s). The overshoot bound
   (`interval x growth rate + the write in flight`) and the recovery tail are now numbers in
   SIZING and the README rather than the adjective "soft". Deliberately NOT done: charging
   the mark at append time, which would bound overshoot by ONE write instead of one interval.
   That is the correct mechanism for the residual and every decision point is in the hub's
   append path; it is recorded as work, not as a claim.

2. **No allocation ceiling for RSS — refused on merit.** Three mechanisms exist and all three
   destroy the property this ADR was written to protect. (i) Allocation denial (mosquitto's
   `memory_limit`) needs a custom `GlobalAlloc`, and the workspace sets
   `unsafe_code = "forbid"`; even with it, Rust's OOM path aborts by default and fallible
   allocation is unreachable across redb/tokio/rustls, so the delivered behaviour would be
   "abort somewhere" or "drop messages at malloc". (ii) EMQX's `force_shutdown` bounds a
   *per-connection* heap/mailbox; our dominant memory (offline queues, retained, hub maps)
   belongs to no connection, so it would cost a supervisor and still not bound the dominant
   term. (iii) The cgroup limit already IS the hard bound, and an OOM-kill under it is
   recoverable by design (ADR 0044). The exit is therefore documentation — but only counts as
   an exit because the docs now carry the arithmetic: the overshoot formula with worked
   instantiations, the watermark = 75-85%-of-container-limit mapping (the remaining 15-25% IS
   the overshoot allowance), two alert rules with thresholds, and the honest note that the
   Helm chart ships `resources: {}` so nothing sets that limit for you.

3. **The disk mark stays AGGREGATE — argued, with the visibility gap closed.** A per-store
   *share of the budget* is not enforceable as "refuse the growth writes to the over-share
   store" for half the enumeration: `retained` maps to a refusable client write, `sessions`
   maps partially (three growth writes are already deliberately exempt), but `replicas.redb`
   grows from other nodes' committed appends and `lease.redb` from consensus — a follower
   refusing committed entries would silently thin its group's replica count, which is the
   `min_replicas` floor's business, not a watermark's. Since the protected resource is one
   filesystem, the aggregate is the honest enforcement point. What the operator actually
   lacked — *which* store is eating the budget — is closed in code (the 70%/60% skew WARN)
   and in the docs (a per-store alert rule with numbers). **T9 is narrowed** to selective
   refusal for `sessions`/`retained` only, and blocked on giving `BrownoutAxis` a store
   dimension in the hub; `replicas`/`lease` map to the global axis by decision, stated so
   the semantics cannot become "some stores are enforceable and we never said which".

## Amendment (2026-08-15): the per-subscriber write path, byte-bounded (0041-T10 as delivered, issue #241)

Three reviewers from three broker backgrounds independently flagged the same thing: the
flow-control backlog's `MAX_BACKLOG = 10_000` was hard-coded, count-based, and drop-oldest of
already-acked messages, so at the 1 MiB default packet ceiling it allowed ~10 GiB per stalled
connection that **no setting could lower**. Mosquitto has `max_queued_bytes`; we had neither a
byte cap nor a knob.

**The finding that changed the scope.** The "~10 GiB" counted one of **three** per-subscriber
in-memory structures. A single stalled subscriber can hold:

1. the flow-control backlog (`MAX_BACKLOG`, 10 000, drop-oldest) — the structure the issue named;
2. the **in-flight window** (`Inflight::pending`), bounded only by the client's own Receive
   Maximum, which is `u16::MAX` for every v3.1.1 client and any v5 client that sends no
   property — **65 535 messages with no operator knob at all**, a bigger hole than the backlog
   and one neither README nor SIZING's bounds table mentioned;
3. the outbound socket channel (10 000 packets, `QoS` 0 shed only).

True worst case at the default packet ceiling: `(65 535 + 10 000 + 10 000) x 1 MiB ≈ 84 GiB`
per stalled subscriber. Byte-capping only (1) would have left a same-magnitude hole and made
the headline claim still false, so **all three got an operator-lowerable bound** — but only
where the mechanism can be honest:

| structure | new bound | mechanism | why this one |
|---|---|---|---|
| flow-control backlog (RAM) | `MQTTD_MAX_BACKLOG_MESSAGES` + `MQTTD_MAX_BACKLOG_BYTES`, exact accounting | drop-oldest, policy unchanged | the issue's target; mixed-size traffic is exactly where a count is not a budget |
| in-flight window (RAM) | `MQTTD_MAX_INFLIGHT_MESSAGES` — a ceiling on the *effective* outbound Receive Maximum | pure gate; the surplus diverts into the (byte-capped) backlog | an entry here is on the wire under a packet id, so shedding it would break DUP redelivery (`QoS` 1) and the PUBREC handshake (`QoS` 2). A byte cap could only *gate*, and a gate over a count-bounded set is fully expressed as `count x max_packet_size` — a knob with **no counter** beats a counter that can drift |
| outbound channel (RAM) | `MQTTD_MAX_OUTBOUND_BYTES` (the 10 000-packet count stays fixed) | shed `QoS` 0 only, at the existing gate site (#123) | shed-legal (at-most-once), already counted `outbound-full`; bytes were the missing dimension, not the count |
| durable offline queue (DISK) | **none — declined, T6 stays open** | — | below |
| refuse the publisher instead of shedding | **declined, filed as 0041-T15** | — | below |

**What a message's bytes are.** `256 + topic + payload + forwarded MQTT 5
application-property bytes` (payload-format flag, content type, response topic, correlation
data, and every user-property key and value). Not payload-only: those property bytes are
publisher-controlled and forwarded verbatim (ADR 0030), so a 20-byte payload with 8 KiB of
user properties is 8 KiB resident, and a payload-only counter could be evaded by a factor of
hundreds. Not the encoded packet length either: the encoding is version-dependent, and one
queued entry is delivered to subscribers on different protocol versions with different Maximum
Packet Sizes — "the encoded size" is a property of a `(subscriber, entry)` pair, not of the
entry, and a total that must be recomputed per observer cannot be the single running number an
operator's arithmetic needs. The `256` is the per-entry envelope, guarded by a compile-time
`size_of` assert so it cannot silently become an under-count. The counter is exactly the sum
of that function over the resident entries — **not a heap measurement**, so `SIZING.md` keeps
its RSS allowance rather than treating the cap as an RSS ceiling.

**Why it cannot drift.** Not a counter beside a `VecDeque` in an 18 000-line module: Rust
privacy is per-module, so such a field would be writable by all of `hub.rs` and exactness
would rest on discipline. The queue and its total live in a new module,
`crates/mqttd/src/backpressure.rs`, with **private fields** and a closed mutator set
(`push_back_capped`, `push_front_admitted`, `pop_front`, `drain_all`). Each mutator adjusts the
total in the same expression as its queue mutation; `hub.rs` cannot reach past them, and a
seventh mutation site cannot exist without a method. Two deliberate properties of the eviction
loop: the just-pushed entry is **never** evicted (`len > 1`), so a message larger than the
whole byte cap is delivered rather than dropped forever; and `push_front_admitted` never
evicts, because all three of its callers are re-parking an already-admitted delivery and
evicting there would lose an already-acked message or invert wire order. Both overshoots are in
the documented arithmetic. **No await was added to the `fn`-only send chain** (ADR 0061 §6):
the size function is pure arithmetic, and the two byte-capped push sites are the two `async`
sites that already existed.

**Defaults: an unset configuration is bit-for-bit today's behaviour.** `max_backlog_messages`
defaults to the same literal `10_000`, moved rather than copied so the number keeps one
definition; the other three default to **off**. This is the load-bearing refusal to pick a
number: the byte cap's only enforcement mechanism is evicting already-acked, already-durable
messages, so *any* finite default would mean an operator upgrades, changes nothing, and the
broker starts silently discarding messages it previously delivered — the one direction that
also breaks a durability claim. A finite `max_inflight_messages` default would additionally
push the surplus into the backlog, i.e. make the drop arm *more* likely; a default that
increases data loss is disqualified. `Limits` gains four `Option`-shaped fields under
`#[serde(default)]`, so a config file that does not mention them deserialises to today's
values, and the fields are **not** in `requires_restart`'s live-swap mask, so a reload that
changes them is reported as requires-restart (§6) rather than half-applying a bound
mid-flight. Ranges are refused in `Config::validate()`, which covers startup,
`--check-config` and the reload precheck by construction; a count of `0` is refused outright,
because ADR 0012 requires this structure be bounded and there is no "unbounded" setting.

**Honesty: this is the existing ack-and-drop arm reached earlier, not a new one.** An entry
evicted by the byte bound is one that was already durably stored and whose publisher was
already acked (or whose obligation was already met at `AppendDone`); its offset is released and
truncated. Nothing is acked that was not stored, so ADR 0057/#124 and the #238 rule are
untouched, and the arriving message is admitted and acked normally. The counter is the existing
`publish_dropped{reason="backlog-overflow"}`, unchanged in name and label set — the bound that
fired (`bound="messages"`, `"bytes"`, or `"messages+bytes"`) and the number shed are **log fields**, not new label
values, so cardinality discipline holds. (The issue text asked that
`publish_dropped{reason="queue-overflow"}` stay unchanged: that reason belongs to the *durable*
queue, which this change does not touch at all; the backlog's reason has always been
`backlog-overflow`. Both are unchanged.) README and COMPARISON keep their ack-and-drop
statements and gain one clause: the arm is now reachable at an operator-set byte bound too, and
a low bound makes it routine. **No refusal surface was added or removed**, so §5 and
`store_watch.rs`'s "growth is refused" enumeration are deliberately untouched — the eviction is
a *delete* plus a shed of in-memory state, both already permitted under brownout, and no
publisher's answer changes. Recorded here so the next reader need not re-derive it.

**Declined: a byte cap for the durable offline queue (T6 stays open).**
`ReplicatedSessionStore::enqueue_with_expiry` enforces the count cap from the log's
`live_range()` — O(1), never materializing the queue. There is no byte total, and an exact one
costs a **persisted per-session counter** that must stay exact across append, `truncate`, crash
recovery, quorum replication, and on nodes that merely *follow* a group. A persisted counter
that drifts fires the cap at the wrong time and makes the operator's disk arithmetic wrong,
which is the bar this amendment sets for "exact". `MemorySessionStore` could do it trivially,
and that is precisely the trap: a byte knob exact on the ephemeral backend and absent on the
durable default is worse than no knob, because the number would silently mean nothing on the
deployment that matters. So `MQTTD_MAX_QUEUED_BYTES` is left unclaimed for T6 — the 2026-08-04
amendment above already assigns that name to the offline queue — and the new knobs are named
for the structures they actually bound. One line the docs must keep saying:
**`MQTTD_MAX_BACKLOG_BYTES` bounds RAM, per online subscriber, per node; it bounds no disk.
Disk stays bounded by `MQTTD_MAX_QUEUED_MESSAGES` (count) and the aggregate
`MQTTD_STORE_MAX_BYTES` watermark.** (Side effect worth a clause: a byte eviction releases the
entry's offset and truncates, so the RAM cap shrinks the durable log *earlier* — it does not
bound it.)

**Declined, and better: refusing the publisher instead of shedding — accepted as strictly more
honest, tracked as 0041-T15.** The decision point exists: the #238 freeze point (plan/submit,
on-loop, before any effect) can see the target session's backlog bytes and answer
`DurableOutcome::Refused` before the append, so the refusal would be effect-free and the retry
idempotent. Four reasons it is not in this change. (1) It is a new refusal surface **new in
kind**: every refusal today is a node-wide condition (watermark, quota), whereas this would let
one slow *subscriber* refuse every *publisher* of a topic — MQTT acks per-PUBLISH, so one full
backlog would refuse the whole publish while healthy subscribers still receive it, an
availability trade no operator has asked for and none of the compared brokers make. (2) It
needs a new `PublishRefusal` variant with a peer-bus wire code (T12), and mid-rolling-upgrade
an older peer degrades an unknown code to `Failed` ⇒ withheld ack + close: safe, but a
version-skew behaviour change that deserves its own reviewed change. (3) It moves §5 and the
`store_watch.rs` enumeration, the two documents this change is otherwise provably orthogonal
to. (4) The right long-term answer is better than either: an online drain that re-reads the
durable log — the backlog becoming a *window* over the log rather than the only copy — makes
the drop unnecessary instead of merely announced; it needs an off-loop lane read (ADR 0061) and
is a design, not an amendment.

What ships is the honest half an operator can act on today: the exposure is bounded and
lowerable, the arm is counted and logged with the bound that fired, `mqttd_backlog_bytes_max`
shows the largest single subscriber's backlog *before* a per-subscriber cap is chosen (the
sum in `mqttd_backlog_bytes` is the node total and would size that cap far too high — a
review finding: four documents had pointed at the sum for a per-subscriber decision), and the docs lead with
`MQTTD_MAX_INFLIGHT_MESSAGES` — the lever that sheds nothing ITSELF (the surplus waits in the drop-oldest backlog, so it is not loss-free end to end) — so nobody reaches for the shedding knob
first.

**One residual made worse, on purpose and in writing.** The eviction's on-loop
`truncate_acked` was ADR 0061's narrowest residual ("reachable only past a 10 000-entry
backlog"). With a byte bound near `max_packet_size` it can fire on ordinary traffic, i.e. a
publish-class `mqttd_hub_dispatch_seconds` tail an operator can configure into existence.
Mitigation shipped: ADR 0061 and OPERATIONS are amended, the env table says so, and startup
WARNs when `max_backlog_bytes < max_packet_size`. The real fix — routing that truncate through
the session's append lane as a control job — is deliberately left in ADR 0061's residual list
rather than mixed in here.

## Amendment (2026-08-14): a v5 DISCONNECT with a non-zero reason fires the Will (issue #265)

The T12 close-honesty seam (`PacketOutcome` — only a client DISCONNECT maps to a graceful
detach, so every broker-initiated close fires the Will, [MQTT-3.14.4-3]) had one
will-suppressing close left: the `Packet::Disconnect` arm ignored the v5 reason byte, so a
client DISCONNECT with `0x04 Disconnect with Will Message` — the code whose entire purpose
is "publish my Will" — or with any error reason was treated as reason `0x00` and its Will
discarded. Per [MQTT-3.1.2-10] only reason `0x00` discards the Will.

Since issue #265 the arm branches on the reason: `0x00` stays `ClientDisconnect`
(graceful, Will discarded); any non-zero reason is the new
`ClientDisconnectWithWill` — the socket close is equally clean, but the detach is
un-graceful so the Will fires. v3.1.1 is untouched: its DISCONNECT has no reason byte and
always decodes as `0`. The graceful-shutdown drain (ADR 0019) remains the one deliberate
close that is graceful without a client DISCONNECT — the server is going away, not the
client; the session is retained and the Will withheld.

## Amendment (2026-08-17): what `Accepted` promises on a co-subscribed filter (issue #305)

The ack contract this ADR built (#238's effect-free refusals, T11/T12's cross-node
verdicts) releases a publish's acknowledgement against **one boolean** —
`PendingPublish::stored` — not a per-subscriber ledger. On a filter with more than one
subscriber that narrows the promise, and this amendment states the narrowed form rather
than letting the broad one stand: **`Accepted` means the message was stored (or
delivered) for at least one subscriber owed it — not for every one.** Concretely, a
publish matching both a live subscriber and a durable session whose placement group is
mid-move (the #294 window) is acked on the live delivery while the moved session's copy
is stored nowhere — no refusal, no log line, no metric. The sole-subscriber form of the
same window is withheld (fail-closed, the T5 rule); a co-subscriber is what hides it.

Pinned by `a_co_subscribed_filter_releases_the_ack_while_a_moved_durable_copy_is_lost`,
which asserts the current behaviour and therefore FAILS the day the promise is
strengthened. Strengthening it means a per-obligation ledger — `PendingPublish` growing
a bounded obligation set, every `stored = true` site discharging a specific obligation,
and the terminal-verdict composition (first-terminal-wins, third-node withholds)
extending over the set. That is a redesign of the ack ledger, recorded here as the
follow-up shape rather than attempted under this issue; it pairs naturally with the
hub decomposition (#258), which isolates the seams it must touch.

## Amendment (2026-11-19): memory and disk, not message counts (issue #1235)

> **Decided 2026-11-19** by the maintainer: "I don't think we should have a message limit.
> Only a memory and disk limit." Then, on compatibility: "set to infinite for newly installs
> of 1.4.0" — a new 1.4.0 install has no message-count limits, and an existing install keeps
> the limits it runs with. Issue [#1235](https://github.com/mbilling/fss-mqtt-broker/issues/1235).

### Why

Three message counts bound a persistent session, and a count is not a resource:

- **A reconnect replayed at most 10,000 queued messages** (`REPLAY_LIMIT`), and worse than late:
  the rest waited for the next reconnect while live traffic went past it, and once the
  subscriber had acknowledged that traffic the watermark covered the unread tail
  (`safe_ack` returns the high-water when nothing is owed) and the truncation flusher
  deleted it undelivered.
- **A connected subscriber that fell behind lost messages, durable or not.** Past its Receive
  Maximum window and `MQTTD_MAX_BACKLOG_MESSAGES` (10,000) the oldest backlog entry is evicted
  and its offset released, although the message is on disk. The 2026-08-15 amendment kept
  every byte default off for exactly this reason: eviction was the bound's only enforcement.
- **The offline queue held at most 100,000 messages**, and on the clustered durable store,
  the default deployment, `MQTTD_MAX_QUEUED_MESSAGES` and `MQTTD_QUEUE_OVERFLOW` did not
  even apply: the store is built with `QueueLimits::default()`.

### Decision

1. **A reconnect replays the whole queue, a page at a time** (0041-T18). The attach reads
   the first 1,000 entries; while more remain, a cursor reads the next page on the
   session's lane once the subscriber's backlog has drained and its outbound queue is not
   deep. The read is a lane barrier, so it sees every append admitted before it, and its
   result reaches the loop before the completion of any append admitted after it. While
   the cursor is active, live deliveries to the session are written rather than sent, so
   the cursor reaches them in the queue's order (write elision is off and `QoS` 0 is
   written too), and truncation never passes the last offset the replay has read. A
   short page ends the replay.
2. **A durable session that falls behind stops holding, it does not drop** (0041-T19).
   Past the backlog bound, a message that is already in the session's log stays there and
   is read back as the window frees; only a session with nothing to read back from (clean,
   or a non-persistent store) still drops its oldest.
3. **New 1.4.0 installs have no message counts** (0041-T20). A data directory created by
   1.4.0 records it; on such an install `max_queued_messages` and `max_backlog_messages`
   default to unbounded. An existing install keeps 1.3.0's defaults unless configured, and an
   explicit setting is always honoured. The clustered store gets the configured limits.
   Narrowed on 2026-12-15: the cluster id records a new install (0041-T21a), and
   single-node data-directory mode keeps the counts (that day's amendment, item 5).
4. **Memory and disk defaults for new installs** (0041-T21), to be decided with the
   maintainer: whether the store-wide disk watermark (`MQTTD_STORE_MAX_BYTES`) is the disk
   limit, or each session also gets a byte limit (0041-T6's persisted per-session count),
   and the default sizes. Decided on 2026-12-15: see the amendment of
   that date.

The mqtt-bridge's spool is not in this amendment: the maintainer decided the bridge keeps
no spool at all, which is ADR 0060's to record.

### Consequences

- **Good:** no queued message waits for a second reconnect or is truncated unread; a
  replay needs memory for one page and the window, not 10,000 entries; the clustered store
  honours the queue settings (T20).
- **Cost:** live delivery to a session waits behind its replay, and is written while it
  waits, `QoS` 0 included; a long queue takes one lane read per 1,000 entries.
- **Left as is:** the replay reads by count, because `pending` takes one; a page of very
  large messages is bounded by `MQTTD_MAX_PACKET_SIZE` per entry.

### Delivery

Tasks 0041-T18 to 0041-T21 in the
[delivery doc](../delivery/0041-resource-governance.md), issue
[#1235](https://github.com/mbilling/fss-mqtt-broker/issues/1235).

## Amendment (2026-12-14): 0041-T19 as built — the backlog is a window over the session's log

Decision 2 of 2026-11-19 is built as follows.

**The rule lives in the backlog queue.** On a store that keeps a persistent session's log
(the durable cluster store, and the single-node data directory), an entry with a log offset
is never evicted from the flow-control backlog. `BacklogQueue::push_back_keeping_logged`
works like this:

- It admits an entry that fits.
- It refuses an entry with an offset that does not fit. The exception is a queue holding no
  entry with an offset: then it admits the entry past the bound, so a read-back always moves.
- It lets an entry without an offset evict from the front only entries without one. If it
  could make room only by evicting one with an offset, it refuses it and evicts nothing.

Which rule applies is a setting, `limits.backlog_overflow` (`MQTTD_BACKLOG_OVERFLOW`):
`read-back` or `drop-oldest` (`Hub::set_backlog_read_back`, set per store arm in `main.rs`).
Unset, it is `read-back` on the durable store and a data directory, and `drop-oldest` on the
in-memory store, whose log is RAM, which the backlog bounds are there to limit. `read-back`
on the in-memory store holds a slow session's surplus in memory, up to
`max_queued_messages` per session. A clean session has no log and always drops its oldest.

**A refused entry is read back.** It stays in the log, untracked, and a truncation ceiling
just below it is set in the same dispatch. A cursor then reads the log from that entry by the
resume replay's rules (0041-T18):

- the next page is read on the session's lane once the backlog has drained;
- `append_done` holds every later stored delivery, so the cursor reaches it in order;
- write elision is off.

When the bound refuses a page entry, the page is cut there, even if a smaller entry after it
would fit, and the next page starts with that entry. One function applies every page (`Hub::apply_replay_page`), the attach's first page
included. The cursor stays in place, marked as reading, while its page is applied, so no
second page is read meanwhile. A read-back reads pages sized to the window: the free
in-flight quota, plus the backlog bound, plus one, and at most 1,000.

**While a cursor is active, nothing with no place in the log overtakes the unread tail.**

- A store-rejected delivery (the queue cap, reject-newest), a `QoS` > 0 passthrough, and an
  unanswerable refusal's live send (a Will under brownout, for example) are dropped and
  reported, not sent.
- Live `QoS` 0 depends on how the cursor started:
  - A resume replay writes it, as in T18.
  - A resume replay that the bound cut sheds it. Its unread tail may hold written `QoS` 0,
    and writing more would fill the log with what is legal to drop.
  - A read-back started by a live delivery delivers it as with no cursor, because its tail
    holds no `QoS` 0.

**Fixed on the way:**

- A clean-start takeover used to leave the old connection's cursor in place, holding every
  stored delivery to the new connection. The session discard now removes it.
- An attach that replaces a connection without its detach used to send that connection's
  logged backlog entries twice, the second time without DUP. It now drops them first, since
  the replay reads them again. This applies with read-back off too.
- A replay page larger than the backlog used to evict its own entries, which were then
  truncated: a T18 loss.
- A durable `QoS` 2 identity at or below what a continuing cursor has read, but matched to
  nothing, is now handled as an orphan at once. Before, it waited for the end of the replay
  and held a slot of the quota that the replay was waiting on.
- The in-memory store's `pending()` scanned the session's whole queue for each page. The
  queue is in offset order, so a page now starts at a binary search.

**What an operator sees.** A persistent session on a store with a log no longer counts
`publish_dropped{reason="backlog-overflow"}` at either backlog bound. It counts
`mqttd_backlog_read_back_total` each time a read-back starts. Its surplus is in the log, so
the store's queue cap is now the bound for a slow durable subscriber, not the 10,000-entry
backlog: `MQTTD_MAX_QUEUED_MESSAGES` (drop-oldest by default) on a data directory and the
in-memory store, and `QueueLimits::default()`'s fixed 100,000 on the durable cluster until
T20 wires the setting there. Past that cap, the log drops its
oldest (`queue-overflow`) and the read-back reads past the gap.

`backlog-overflow` now counts the following:

- evictions for a session with nothing to read back from;
- the newest message with no copy in the log, shed because making room would have evicted
  one that has;
- live `QoS` 0 shed while a cut resume replay is under way.

**Residuals.**

- A delivery with no offset that was queued before the refusal can still go out ahead of
  the unread tail. This covers a `QoS` 0 passthrough and a retained message sent at
  subscribe. For `QoS` 0, MQTT's order per topic and per `QoS` still holds.
- A read-back delivers a retained message with RETAIN = 0, as a resume replay does.
- A `$share` member that falls behind keeps what it was already dealt in its own log. Since
  the decision below it passes its turns to a member that keeps up (0041-T22).
- Each page is read whole and the part past the cut is thrown away. A page is transient
  memory of up to its entry count × `MQTTD_MAX_PACKET_SIZE`. Reading by bytes needs a
  byte-capped `pending()`.

Decided by the maintainer (2026-12-14):

- read-back or drop-oldest is a choice, and unset the in-memory store drops its oldest
  (`limits.backlog_overflow`, above);
- shedding live `QoS` 0 during a cut resume replay, where T18 wrote it, is accepted;
- a `$share` member that cannot keep up passes its turn (0041-T22, below).

Still open: T20 and T21. Their choices were decided on 2026-12-15, and 0041-T21a is
built (the last two amendments).

**0041-T22: a `$share` member that cannot keep up passes its turn.** Before, the deal read
nothing about how far behind a member was, so a slow member kept its full share, and with
read-back that share waited in its log while the group's other members could be idle. Now
`Hub::share_member_behind` decides. A member is behind in any of three cases:

- it is reading its queue back from its log (a resume replay or a read-back). A `QoS` ≥ 1
  delivery would wait behind the read. A `QoS` 0 one would wait behind a resume replay, be
  shed during a cut one, or join the backlog that a read-back a live delivery started is
  refilling;
- its backlog is at its bound (`BacklogQueue::at_bound`): the next delivery, however small,
  would evict its oldest entry, be refused, or be left in its log to be read back. So while
  another member keeps up, a slow member passes its turns before a read-back starts;
- for a `QoS` ≥ 1 delivery, it holds `SHARE_BEHIND_UNACKED` (1,000, one read-back page)
  unacknowledged messages, in flight and in its backlog.

The count does not depend on Receive Maximum or on the backlog bounds, so it holds when
T20 lifts them, and it covers a clean session, which has no log. Below it a member that is
merely busy keeps its turns, and the deal stays a rotation. The common path of a `QoS` ≥ 1
delivery costs two more map lookups and a bound check.

How a turn passes:

- First to a member that keeps up, walking the rotation from the member whose turn it is.
  While the deal prefers this node's members (`MQTTD_SHARED_PREFER_LOCAL`, inside its
  `MQTTD_SHARED_LOCAL_BIAS` window), that scan stays on this node and reads no remote member
  list: a behind member holds the message in its own queue, so falling behind is no reason
  to send it to another node.
- With no such member, the member keeps its turn, and the rotation goes on as before: with
  every member behind, each keeps its share. Each such deal scans the group's members, as it
  does when every lane is full.
- A target that also cannot take the message at all (a full or failing append lane, or a
  full outbound queue for `QoS` 0: ADR 0015, issue #1219, #482) gives it to any member that
  can, behind or not, before it is lost; under prefer-local, one on this node first.
- A behind member is never traded for queueing at an offline member.
- A delivery moved after a peer's refusal passes over a behind member by the same rules,
  prefer-local included.
- Under a brownout, the peek that refuses a publish owed an append before any side effect
  (`shared_plan_owes_durable`) now passes turns as the deal does. A turn moved to a
  persistent member is refused at once, not after the publish reached the topic's other
  subscribers. This holds for a full or failing lane too, which the peek used to read
  before the deal's pass.

The pressure path's stored cursor changed with it. It chose by rank among the members with
room and stored a cursor that the fast path reads by position. With two of four members
unable to take turns, one of the other two could then take every message. It now walks the
rotation by position. At a fractional `MQTTD_SHARED_LOCAL_BIAS` it moves the phase by exactly
one per message; before, it reset the phase into the local window, so a group under pressure
could stop dealing to other nodes.

What does not change: what a member was already dealt stays its own and arrives in order. A
clean member whose backlog is at its bound still loses its oldest entry on its own turns
when every member is behind, as before.

What is not covered:

- a member on another node, or on another hub loop, is never behind to this node: its state
  is not here;
- the peek still reads each group as if it were the publish's only one. An earlier matching
  group that fills a member before the commit reaches a later one is not foreseen, as for a
  lane;
- no metric counts a passed turn. `mqttd_backlog_read_back_total` is node-wide and counts
  read-backs that a live delivery started; it does not move for a resume replay, a full
  backlog or the unacknowledged count. `/admin/v1/backlog?top=` lists the members holding the
  most;
- ADR 0091 D4's skip at a quarter of an append lane or outbound queue (0091-T3, #1078) is a
  different signal, about the store and the socket rather than the consumer, and is still
  planned.

Tests: `hub/tests/shared_behind.rs` (18), one in `hub/tests/shared_failing.rs` (a failing
member's turn goes to a behind member rather than fail the publish), and `at_bound`'s unit
test in `backpressure.rs`. Each rule above was mutated out in turn, and a test failed for
each, except one: scanning for any member with room even when the target has room
returns the target itself, so that condition only saves the scan.

## Amendment (2026-12-15): memory, disk and per-session bytes, decided (0041-T21, issue #1235)

Decision 4 of 2026-11-19 left the maintainer to choose whether the store-wide disk
watermark is the disk limit or each session also gets a byte limit, and the default sizes.
They chose after a reading of how HiveMQ Community Edition and EMQX bound the same three
things (their source, and EMQX's 6.3 documentation).

### What the comparison found

- Neither bounds a session's queue in bytes by default. Both count messages (1,000 each),
  and both acknowledge a publish they then drop.
- HiveMQ CE has no disk limit. EMQX's durable storage has a byte quota per storage group,
  unlimited by default; over it the write fails and the publisher is still told it
  succeeded.
- HiveMQ CE caps `QoS` 0 memory at a quarter of the heap per node and 5 MiB per client.
  EMQX raises an alarm at 70% of memory that nothing acts on, and closes a connection whose
  process passes 32 MB.
- Worth taking: an exact running byte total per queue; never cutting a message that was
  sent and not yet acknowledged; measuring memory against the container's own limit; a view
  of the largest sessions by bytes; counting every drop.
- Worth avoiding: acknowledging a write the store refused; an alarm that does nothing; a
  limit by count alone, under which 1,000 messages of 256 MB each are allowed.

### Decided by the maintainer

1. **A session can have a byte limit, off unless set.** `MQTTD_MAX_QUEUED_BYTES` bounds
   the bytes a session holds queued, beside `MQTTD_MAX_QUEUED_MESSAGES`; whichever is
   reached first applies. The default is 0, no limit. This is 0041-T6, reopened. Its
   blocker, a persisted per-session counter, is not needed: each store rebuilds the total
   from what it already holds, when it opens a session's log and, on a follower, from what
   it replicates.
2. **At the limit the session drops; the publisher is not refused.** The publisher is
   acknowledged and the session loses a message by `MQTTD_QUEUE_OVERFLOW` (default
   `drop-oldest`), as at the message count. Three rules from the design review:
   - a message sent and not yet acknowledged is never cut; the newest is dropped instead;
   - a `QoS` 0 message never pushes out a `QoS` 1 or 2 one;
   - entries already acknowledged and not yet truncated go first, and are not counted as
     lost.
3. **A free-space floor on the store's volume, defaulting to the memory limit.**
   `MQTTD_STORE_MIN_FREE_BYTES`: below this much free space on the data volume, the brownout
   refuses growth as `MQTTD_STORE_MAX_BYTES` does. Unset, it is `MQTTD_MEMORY_MAX_BYTES` as
   resolved, so what the broker holds in memory can always be written to disk. With no
   memory limit there is no floor. In single-node data-directory mode it is off unless set,
   for the reason in 4.
4. **The disk limit stays off by default in single-node data-directory mode**
   (`MQTTD_DURABLE_SESSIONS=0` with a data directory, sessions in `sessions.redb`). The
   default standalone node is not in this mode: it runs the durable store as a group of one,
   on the segment log, and takes the durable store's defaults. The redb files do not shrink
   when they drain: redb reuses the pages inside a file and gives back only free pages at its
   end. A size limit, once crossed, would never lift, and nor would a free-space floor once
   the files had filled the volume. redb can compact a file (`Database::compact`) only with
   the database to itself, and `PersistentLog` shares it with its writer thread. Set
   explicitly, both settings are honoured there as today. The durable store's segment log
   gives space back, so a new install on it, standalone or clustered, gets a disk limit by
   default (below). Its own redb files, `retained.redb` and `lease.redb`, keep the same
   latch; they are small beside the log unless retained messages grow large.
5. **Single-node data-directory mode keeps 1.3.0's message counts** (0041-T20). There,
   on a new install as on an upgrade, `max_queued_messages` stays 100,000 and
   `max_backlog_messages` 10,000 unless set. With the disk limit off by default (4), the
   counts are what still bounds a queue in that mode. T20 removes them only where the
   store can bound itself by disk: the durable store, standalone or clustered. Rejected:
   measuring redb's allocated pages so that the disk limit could default on there, which
   still would not give the space back, and dropping the counts anyway, which leaves a
   new install's queues unbounded until a redb commit fails.

### The rest of the design, unchanged by the decisions

- **Disk:** `MQTTD_STORE_MAX_BYTES` also takes a share of the store's volume (`80%`). A new
  install on the durable store defaults to 80% (0041-T21b, with the floor).
- **Memory:** `MQTTD_MEMORY_MAX_BYTES` also takes a share of the container's own limit (the
  cgroup's `memory.max`, or `memory.high` when lower). A new install defaults to 80%; with no
  container limit it stays off and says so at startup. redb's page cache, today up to 1 GiB
  per database file and counted by nothing, is sized from the budget (0041-T21c).
- **"New install" is decided once per cluster.** A pod added later gets its peers' defaults;
  decided per node, a session moving between nodes could have its queue cut. A data
  directory counts as new only with neither a node-id stamp nor a store file, decided before
  the stamp is written, so a 1.3.0 single-node data directory is not mistaken for one
  (0041-T21a).
- **The backlog keeps a bound when T20 removes the counts.** A new install bounds it at
  16 MiB per session, so ADR 0012's "always bounded" still holds (0041-T21d).
- **T20 ships with T21a to T21d**, so that no new install is left without a bound.

### Consequences

- **Good:** a session can be bounded in bytes on every store; a new install on the durable
  store is bounded by its disk and its container's memory without configuration.
- **Cost:** making room acknowledges a message the session then loses, as HiveMQ and EMQX
  do. Each loss is counted (`publish_dropped_total`) and logged, throttled.
- **Settled by 5:** in single-node data-directory mode a new install has no disk bound
  unless one is set, so it keeps the message counts. Its queues are bounded by count there,
  not by bytes, unless `MQTTD_MAX_QUEUED_BYTES` or a disk limit is set.

### Delivery

Tasks 0041-T6 (reopened) and 0041-T21a to 0041-T21e in the
[delivery doc](../delivery/0041-resource-governance.md), issue
[#1235](https://github.com/mbilling/fss-mqtt-broker/issues/1235).

## Amendment (2026-12-15): 0041-T21a as built — the cluster id records which defaults it runs

T21b to T21d change defaults, and only for a new install. 0041-T21a decides, once per
cluster, whether the cluster is one. It also moves every limit those stages touch into one
resolver. Nothing a node enforces changes yet: both columns, 1.3 and 1.4, hold today's
values.

**The record is a suffix on the cluster id** ([ADR 0054](0054-operator-facing-state-surface.md)).
A founder that decides 1.4 mints `<32 hex>-1.4` instead of `<32 hex>`. The id is the one
fact every node already learns from its founder: every SWIM message carries it, every node
persists it, and nothing reads inside it. `/statusz`, the metrics, the operator and the
backup headers all treat it as an opaque string, and so does 1.3.0, which adopts a tagged
id and keeps it. A mixed-version cluster therefore gossips it without change, and a
rollback keeps it. An id is read as:

- untagged, or any shape other than `<hex>-<major>.<minor>`: 1.3;
- `<hex>-<major>.<minor>` at 1.4 or later, compared as integers: 1.4. A later release's
  suffix reads as the newest column this release knows.

An existing id is never rewritten, so a cluster founded by 1.3.0 stays 1.3 however many of
its nodes are upgraded. Rejected carriers: a new SWIM field (the message is strict postcard,
so adjacent versions would stop reading each other); a record in the lease group (only the
durable store has one, and 1.3.0 would not read it after a rollback); the peer bus (only
from a later protocol version, so a 1.3.0 joiner that is upgraded would never learn it); a
file of its own (nothing would carry it to the joiners).

**What a founder records**, in this order:

1. `limits.defaults` (`MQTTD_LIMITS_DEFAULTS`), when set;
2. when the founder is restoring, the backup's own cluster ids: any tagged id there gives
   1.4, untagged ids give 1.3, and a backup naming no cluster gives 1.3, as does one whose
   directory cannot be read (with a warning). A restored 1.3 cluster stays a 1.3 cluster;
3. no data directory: 1.3. A memory-only node cannot tell a new install from an upgrade,
   so it takes the upgrade's column;
4. a data directory holding install state: 1.3;
5. otherwise, an empty data directory: 1.4.

Install state is the node-id stamp, a store file (`sessions.redb`, `retained.redb`,
`replicas.redb`, `lease.redb`, `replicas.<k>.redb`), the segment log `replicas-log/`, or
what an import from the redb replica store to the segment log leaves (`*.imported`,
`replicas-log.importing`). An entry that cannot be read counts as state. Other files, among
them `gossip-seq`, `restored-from` and `lost+found`, do not. `cluster-id` need not: where
one exists nothing is minted, and the id decides. The check runs before anything is
written, because a founder on a fresh directory writes `cluster-id` and then the node-id
stamp.

**A node applies** the setting if it has one, else the column its cluster id records, else
nothing yet: it is *pending*. Only a joiner that has not learned its id is pending. It
learns the id on its first gossip, checked every second, and switches once. A node with
seeds but no gossip plane (`cluster.swim.bind` unset) never learns one, and warns after a
minute that it should be told with `limits.defaults`. A node configured with static peers
and no seeds founds its own id, and so decides for itself from its own data directory.

While pending, a node takes the tighter of the two columns for each bound. When it learns
its column, a bound only loosens: a bound that would cut held data loosens at once, a
refusal threshold loosens at once or at the next start, and a value fixed when a store opens
(redb's page cache) keeps its pending value until the next start. A restore waits until its
node is not pending before it imports. Today both columns are equal, so this rule has
nothing to choose between; the later stages follow it.

**The override is permanent on a founder.** `limits.defaults` on a node always wins on that
node, and `/statusz` and a warning (at startup, or when a joiner learns its id) show when it
differs from what the id records. On
a founder minting a new id, it also decides what the id records, for the whole cluster and
for good. Deployments that render a config file should set `MQTTD_LIMITS_DEFAULTS` rather
than the TOML key: 1.3.0 refuses a file with a key it does not know, so a rollback would not
start.

**A restore onto a stale id is refused.** A restore founds a new cluster id, unless the
target data directory already holds one (left by an earlier life of the volume or an earlier
attempt), which it keeps. If that id records a different column from the one the restore
would found with (the setting, else the backup's), the node refuses to start, naming
`<data_dir>/cluster-id`, instead of running the restored cluster on the wrong column.
Setting `limits.defaults` to the id's column keeps the id, and so does a retry of a restore
that minted it under the same setting.

**Rollback costs nothing.** A cluster founded on 1.4 and rolled back to 1.3.0 keeps its
tagged id and runs 1.3.0's limits. Rolled forward again, it is 1.4 again.

**Where it shows:** `/statusz` gains `limits_defaults` (`1.3`, `1.4` or `pending`),
`limits_defaults_from` (`setting` or `cluster`) and `limits_defaults_cluster` (what the id
records, when the node knows an id). Startup logs the column, its source and, on a mint, the
founding reason.

**One resolver.** `limit_defaults::resolve` now produces every limit the columns can touch
(the offline queue bound, the subscriber write-path bounds, backlog read-back and the two
watermarks) for each store arm. It replaces three parsers in `main.rs`, and T21b to T21d
add their values there. One behaviour is now reported, not changed: the durable store never
applied `limits.max_queued_messages` or `limits.queue_overflow` (it keeps its own bound of
100,000 messages per session until 0041-T20), and a node with either set now warns at
startup instead of ignoring them silently.

**The id file is written atomically.** It is now written to a temporary file and renamed
into place, flushed to disk when minted. A torn write would have lost the record, and with
it the column.

Not covered: a node running 1.3.0 in a mixed cluster applies 1.3.0's limits whatever the id
records, and a cluster whose founder lost its data directory re-founds under ADR 0054's
rules, with the column decided again from what that directory then holds.
