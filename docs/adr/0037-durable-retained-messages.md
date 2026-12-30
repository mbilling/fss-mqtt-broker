# ADR 0037 — Durable single-owner retained messages (clock-free convergence)

- **Status:** Accepted
- **Date:** 2026-07-03 (accepted 2026-07-04 — all phases delivered)
- **Deciders:** project maintainers
- **Delivery:** [docs/delivery/0037-durable-retained-messages.md](../delivery/0037-durable-retained-messages.md) — plan, progress, and changelog
- **Amended:** [Amendment 1](#amendment-1-2026-11-05-eventual-by-default-strong-by-configuration)
  (2026-11-05, issue [#1214](https://github.com/mbilling/fss-mqtt-broker/issues/1214)):
  retained messages are `eventual` by default, and the decision below becomes the `strong`
  mode, chosen by configuration
- **Related:** [ADR 0014](0014-cross-node-retained.md) (the best-effort broadcast model this
  revises — its §3 gap-fill and the 0014-T7 divergence question are the motivation),
  [ADR 0006](0006-consensus-and-replication.md) / [ADR 0007](0007-durable-store-integration.md)
  (the lease-owner + group-log machinery this reuses), [ADR 0021](0021-bounded-lease-voters.md)
  (bounded voters those groups run on), [ADR 0018](0018-on-disk-persistence.md) (the durable
  log that makes retained state restart-safe), [ADR 0023](0023-gossip-anti-replay.md) (the
  clock-free stance this preserves), [ADR 0029](0029-durable-by-default.md) (durable is the
  default, so this is the default retained behaviour)

> This record states the decision only. How it is being built and how far along it is live in
> the [delivery doc](../delivery/0037-durable-retained-messages.md).

## Context

ADR 0014 replicates retained messages **best-effort**: a retained publish fans out to every
peer, each node applies whatever arrives, and link-up back-fill is deliberately
**gap-fill-only** (a topic you already hold is never overwritten). That model has two
divergence classes with no repair path:

1. **Partition heal** (the recorded 0014-T7 gap): both sides retain different values for the
   same topic during a partition; after the heal, gap-fill keeps each side's own value —
   **permanently**, until some client happens to republish that topic. A subscriber sees
   device state X or Y depending on which node it lands on.
2. **The everyday race**: two concurrent retained publishes to the same topic on different
   nodes cross-forward, and each node applies the *other's* value last — divergence with no
   partition at all.

Both are invisible today (nothing detects them) and both violate the single-logical-broker
expectation that is the whole point of clustering retained messages — the last-value-cache
use (device shadows, status topics) is exactly where two confident, contradictory answers
hurt most.

Resolving divergence **after the fact** requires deciding which write was "last" across
concurrent writers. Every such rule (last-write-wins on wall-clock, or bounded by hybrid
logical clocks) puts **clocks into the trust base** — a fast-clocked node wins retroactively
— and **silently discards an acknowledged publish**. This codebase has deliberately kept
wall-clock out of correctness (ADR 0023's anti-replay is clock-free for exactly this
reason). We choose to keep it that way.

## Decision

**Prevent retained conflicts from forming instead of resolving them: route every retained
write through the topic's placement-group lease-owner and commit it in the group's
quorum-replicated log. Convergence tokens are consensus-issued (lease epoch + log offset) —
no wall-clock anywhere. Every node keeps a local retained cache, warmed by commit fan-out
and healed by an offset-aware digest, so subscribe-time replay stays a local read.**

This deliberately **revises ADR 0014's "rejected as the default"** verdict on durable-plane
retained: that judgment predates the T7 divergence analysis, the everyday-race finding, and
the no-clock resolution decision. What stands from 0014 is the *read* model (local replay,
broadcast-warmed) and its back-fill machinery (digest + chunking, 0014-T6/T8), which this
ADR re-bases on committed values rather than raw gossip.

### 1. Authority: the group lease-owner commits retained writes

`group_of(topic)` (the existing placement hash) assigns each topic to one of the 256
placement groups; the group's **lease-holder** (ADR 0007, epoch-fenced, bounded voters per
ADR 0021) is the single writer for that topic's retained state. A retained publish landing
on any node routes the *retained set/clear* to the owner through the same group-routed path
session ops use; the owner appends it to the group log under a retained key
(`ret/<topic>`), quorum-commits it, and compacts the key to its last value (a zero-length
clear is a committed tombstone, versioned like any value). Fencing, takeover, and
restart-recovery are inherited verbatim from the session store — no new consensus code.

The **live delivery** of the publish (to current subscribers, ADR 0014 §1/§2) is unchanged
and stays best-effort/immediate; only the *retained state mutation* gains an authority.

### 2. The convergence token: (lease epoch, log offset)

Every committed retained value carries the pair `(epoch, offset)` from its commit — a total
order per topic issued by consensus, not by any clock. All cache/back-fill decisions below
reduce to "higher `(epoch, offset)` wins", which is deterministic on every node and
tolerates owner changes (a new owner's higher epoch supersedes).

### 3. Node-local caches, warmed by commit fan-out

Subscribe-time replay must stay a **local read** (ADR 0014 rightly rejected
fetch-on-subscribe). Every node keeps its retained store (in-memory or redb, as today) as a
**cache of committed values**: after commit, the owner fans the update out to all peers —
the ADR 0014 broadcast, now carrying the token and sent *post-commit* — and each cache
applies it only if the token exceeds what it holds for that topic (monotonic, idempotent,
order-insensitive).

### 4. Heal and join: the digest becomes offset-aware

Link-up back-fill keeps the 0014-T6/T8 shape (digest offer → pull → chunked snapshot) with
one change: entries carry the token, and the receiver takes the **higher-token value per
topic** instead of gap-filling only missing topics. Divergent caches therefore converge
deterministically on heal; the authoritative copy in the group log makes the outcome
identical no matter which pairs of nodes exchange first.

**As delivered — tokens across a restart (issues #214, #183).** The per-topic token map
this section's decisions ride on is in-memory and dies with the process, while the cache
(and the keyspace) do not — an asymmetry that produced two real bugs. A restarted node
exported its cached values *untokened*, so peers holding the previous value's token fenced
the repair out as stale, permanently (#214); and a **tombstone** leaves no cache entry at
all, so a restarted node stopped advertising or exporting its clears entirely — a peer
that missed the clear kept the deleted value until the topic's next write (#183):
retraction was not durable in any exportable sense. The delivered rule: **the keyspace is
the recovery source for the token map, not just the write-time authority.** On the
anti-entropy cadence and before building any snapshot, a node re-adopts every committed
record it can read (`topics()` scan; values *and* tombstones) whose token it no longer
holds — re-arming fences, repairing a reopened cache that predates its own commits, and
restoring the §4 export guarantee after a restart. Per-topic authority re-reads at export
time cover the window before the first warm. No schema was added: the committed record
already carried everything (0037-P10's finding, extended from read-through to
enumeration).

**Tombstone retention (the growth bound — as delivered, issue #229).** A time-based
floor was rejected here from the start: a node absent longer than any fixed floor
returns un-fenced and resurrects the deleted value. The delivered bound is
**convergence-gated discharge**: the anti-entropy digest exchange already yields an
observable "this pair has converged" instant per peer, and the durable raft membership
ROSTER (voters and learners; a member the process cannot even name blocks outright) was
taken to be exactly the set of nodes that may still return holding pre-clear state (it is
not: see the correction below). Once every roster member's digest has matched
after a clear was observed, and a full anti-entropy period has passed, the fence is
redundant by construction: each node discharges its in-memory token independently off
the same signals, and the topic's group owner also removes the keyspace record (how, is
below: "Letting go of a clear"), but only beyond a number of clears that are kept in any
case (below: "Keeping the newest clears"). The
`retained_tombstones` gauge counts fences still held — sustained growth beyond the number
kept means a member that is connected but not in the lease group, one that does not
converge, or one that does not confirm the removal, all alert-worthy on their own.
Re-attaching a DECOMMISSIONED node's old data dir is outside this contract (its departure
was drained and content-verified; the wipe-and-rejoin posture applies).

**Correction (2026-12-22): a cleared value could come back with a node that was away.** This
section used to say that a crashed member stays on the roster until it is decommissioned.
It does not. The lease leader's reconcile drops a member a few ticks after gossip buries
it, and it did so in 1.3.0 too; only a group without a leader keeps it, so at the default
voter count a two-node cluster that has lost one is not exposed. The sequence, in a
durable cluster of three or more:

1. A node holding a retained value goes down, or is cut off from the others, and the topic
   is cleared while it is away.
2. The node leaves the roster. The members that remain converge past the clear, and one
   anti-entropy period (30 s) after it the tombstone is reaped, fence and record.
3. The node returns with its data directory. It offers the value in its snapshot, and the
   others accept it: with the fence and the record gone there is nothing to refuse it
   with. New subscribers are sent the value that was cleared.

Shown on 2026-12-23 on three spawned 1.3.0 brokers: one was killed, twelve topics were
cleared, and after its return all twelve old values were retained again on every node.

**Keeping the newest clears (2026-12-26).** Agreement among the members that are here says
nothing about one that is away, and nobody can list who that may be: the roster forgets, and
a node may have been away since before an upgrade. Only the clear itself can refuse the old
value. So agreement no longer lets go of a clear. Each node keeps the newest 4,096, token
and, for the topics it owns, record, however old they are. Beyond that number the oldest go,
under the rule above. How long a node can be away is thus a matter of how many topics are
cleared meanwhile, not of time.

The number stays 4,096 in 1.4.0, and it is a constant, not a setting (decided by the
maintainer on 2026-12-28).

- **The number is a constant.** A topic counts once, however often it is cleared, and no
  longer once it is retained again. The clears that a Message Expiry Interval commits count
  like any other.
- **A node that is here but not on the roster holds everything** while no more than twice the
  number are held. It may be the one that was away, and it is not asked to confirm (see
  "Letting go of a clear"). Beyond that the roster alone decides, so that a node which never
  joins the lease group cannot make the clears grow for ever.
- **Agreement is each member's latest word, up to twice the number.** A member has agreed
  when its digest matched this node's after the clear, and a later digest that differs
  takes that back: the member may have sent the matching one before it had the value at
  all. But two retained sets that change all the time are seldom the same at the moment
  they are compared, and every member's would have to be at once. So beyond twice the
  number a clear goes on one match, whatever the member's later digests say, if this node
  saw the match a full period after it came to hold the clear. The period is counted from
  when the digest arrived, not from when the member sent it. That is a trade: for those
  oldest clears a member can have matched because it held neither the value nor the
  clear, and be given the value later by a node that was away. A cluster whose retained
  traffic never lets two nodes hold the same set at all lets go of nothing beyond the
  number kept, in 1.3.0 too; the gauge then grows with every cleared topic.
- **What a node hears of late counts as old.** Two nodes never hold quite the same clears, and
  at each digest that differs they tell each other theirs. Counted as new, those would push
  out the clears a node saw committed, a few at a time and without a single topic being
  cleared. So a clear learnt from the log or from a snapshot goes before all that were seen
  committed, and a node that holds its number takes none for a topic it knows nothing of.
  A clear that takes a value or an older clear away here is news, however it came, and
  counts as new.
- **None are kept while a member is known to speak a peer protocol below 16**, linked or a
  member of the placement view. A 1.3.0 owner lets go of every clear and starts the topic at
  offset 1; a node that kept the clear would refuse the new value. A member whose protocol is
  not known does not count as one. One that was away and comes back upgraded has ten seconds
  to say so before its old release counts; one that is back within a second counts until its
  first handshake. A node that comes back on 1.3.0 is waited for all the
  same: until it is on the roster and has agreed, only the clears of topics that a 1.3.0
  member owns are let go of.
- **A clear held while such a member is there is never kept,** also after that member has
  gone. The owner may have removed the record and started the topic over by then. One node
  that kept the clear, because it was a digest round behind or cut off, would refuse the next
  value, take it from the others with its snapshot, and leave them holding the clear for
  good: an acknowledged value that nobody serves. So such a clear is marked, goes once
  everybody has agreed, and the value in the log is read again. The mark travels with it: a
  clear's entry in a snapshot carries 1 in the QoS field, which a clear does not use and
  1.3.0 does not look at. What a 1.3.0 member tells of clears itself counts as marked.

Rejected: a list of the members that were ever there, with every clear held until each has
returned or been given up. It misses the nodes nobody remembers, holds everything for a node
that never returns, and needs a register and an operator command. Also rejected: one mark per
group that outranks what an absent node offers. It can take away an acknowledged value that
nobody cleared, when both sides of a partition have written.

What remains:

- More than 4,096 topics cleared during one absence: the oldest of them can come back, if
  they have not been retained since. Clearing them again removes them everywhere.
- A node that has restarted knows only the clears of the topics it owns. It can take the old
  value from the returning node and serve it until its next digest exchange with a node that
  knows the clear, normally 30 s at most. It takes longer, until the topic's next write, if
  every other node has restarted within those 30 s and the returning node becomes the
  topic's owner before one of them has read the clear back: it holds a token, and so does
  not ask the log. 1.3.0 has this too.
- After a restart a node no longer knows in which order the clears it reads back were made.
  They count as older than any it sees committed from then on, so of these one can go long
  before 4,096 newer ones were made.
- While a 1.3.0 member is known, a node that is away then is not covered, as in 1.3.0.
- If durable sessions are switched off and on again on the same data directory, the log wins
  over what was retained in between: its last value, as before, or its clear, now for up to
  4,096 topics and no longer for those of the last minute only.
- A node that is cut off while another one goes back to 1.3.0 and forward again never learns
  of that time. Its clears come back without the mark and can hide what was retained on
  those topics meanwhile, until they have been written as often as before or their group
  gets a new lease epoch.
- A restarted node reads its topics' records back 32 at a time, on the hub loop, and there
  are now up to 4,096 clears among them, shared out over the nodes. A member that is linked
  but does not confirm writes costs each 32 the full 5 s timeout: in a cluster of three,
  over three minutes for the clears alone, in which the node serves nobody. 1.3.0 waits as
  long for some 40 values, which it reads one by one.
- The first node that goes back to 1.3.0 takes over the clears that were kept until then one
  at a time, with a flush for each, and handles nothing else meanwhile. By reading, not
  measured: up to about 20 s on a disk that needs 5 ms for a flush.

**Letting go of a clear (2026-12-23).** The reap also reset the topic's offsets. What was
retained next got a token below the old value's within the same lease epoch, and in the log
the damage was worse than in the caches: a recovery drops everything at or below the highest
truncation mark of any copy it reads, so the copy of a returning node dropped the newer
value and put its own in its place. On the same three brokers, with the topics retained
anew before the node returned, seven of the twelve had their old value back once every
node had restarted, although the newer one had been acknowledged. The rules now:

- **A clear is retired, not removed.** The owner commits a *floor* for the topic's group,
  above the clear's offset. Then every member on the durable roster, in the topic's replica
  set or not, confirms that it dropped what came before the clear. If one does not, the
  clear stays and the next try is a period later. Only then does the record go.
- **A topic without a record starts above its group's floor**, on a write quorum before its
  first value. So a topic's tokens rise for as long as the cluster lives, also over a clear.
- **The floor is a key of the group,** `f/` and the smallest decimal number that hashes into
  the group; its record is the floor, 8 bytes big-endian. It is raised in steps of 1024. It
  is never used to discard a record: a live topic may well have a lower offset.
- **The removal takes the retained commit slot**, off the hub loop. Beside a commit for the
  same topic it could delete the value just committed.
- **A match is ordered against the clear by this node's own sequence**, not by its clock,
  and a digest that differs takes an earlier match back.
- **The log has the last word.** A value taken from a peer while the topic's log could not
  be read is held against the log as soon as it can be. A held clear refuses a value that
  comes without a token.

*Mixed clusters.* 1.3.0 replicates the `f/` keys like any other and does not heed them. As
the owner of a topic that starts above a floor it can lose an acknowledged value: it removes
a clear's record with one message that is not confirmed, starts the topic at offset 1, and
the mark of a member that missed the message then drops what is retained there. That hazard
is 1.3.0's own, but it ends once the topic has been written as often as before, and after a
floor that is a thousand writes. So while a member speaks a peer protocol below 16
(`PROTO_RETAINED_FLOORS`), a clear's record is removed as 1.3.0 removes it and no floor is
raised. A cluster that goes back to 1.3.0 after a floor was raised keeps the hazard. It is
raised where more clears were made than are kept, and for the topics cleared in about the
last minute before the last 1.3.0 member went.

### 5. Partition semantics: queue-until-heal (CP, bounded)

Single-owner is a CP choice: on the ownerless/minority side of a partition a retained write
cannot commit. The publish itself is still delivered live to local subscribers; its
**retained mutation is queued** (bounded per node; oldest dropped with a loud counter when
the bound is hit) and submitted to the owner on heal, where it commits in arrival order.
The trade, explicitly: today a partition costs retained **consistency** (permanent
divergence); under this ADR it costs retained **freshness** on the minority side (staleness
that self-heals). Tentative local application — instant visibility at the price of
reintroducing divergence — is rejected.

### 6. Durable-off fallback

With durable sessions explicitly opted out (`MQTTD_DURABLE_SESSIONS=0`, ADR 0029) there is
no lease plane; retained falls back to ADR 0014 best-effort behaviour unchanged, and the
divergence caveat applies. Durable is the default, so the default gets convergence.

### 7. Detection first — the migration's measuring stick

Phase 1 lands **divergence detection** independently of the migration: the link-up digest
gains a value hash, and a divergence between peers is surfaced as a `warn!` plus a
`retained_divergence_total` metric. This gives a baseline (how often divergence really
happens), a regression alarm, and — after the migration — the proof that convergence holds
(the counter stops moving).

## Consequences

- **Good:** retained conflicts cannot form; a healed partition converges deterministically;
  no wall-clock in correctness (epochs/offsets only); no acknowledged write is *silently*
  discarded (a queued minority write either commits on heal or is dropped **loudly** at the
  bound); restart recovery and owner takeover are inherited from the battle-tested session
  machinery; parity with mature clustered brokers on retained convergence.
- **Cost:** a retained mutation now waits for a quorum commit (retained publishes are
  infrequent; live delivery is not delayed); the group log gains a retained keyspace with
  last-value compaction; caches add token bookkeeping; the 0014-T6 digest is extended.
- **Trade-off accepted:** minority-side retained **staleness during partitions** (bounded
  queue, self-healing) in exchange for never diverging — the right trade for
  device-state/last-value use.
- **Risk:** this touches the durable plane's scope and the retained path end to end. It is
  built strictly test-first on the existing pure cores, phased so each step lands green, and
  the detection metric (§7) guards the cutover.

## Alternatives considered

- **Last-write-wins on wall-clock (or HLC) timestamps.** Resolves after the fact; puts
  clocks into the trust base (a fast clock wins retroactively; HLC bounds but does not
  remove this and adds machinery) and silently discards acknowledged writes. Rejected —
  and with it the whole resolve-later family, since retained values admit no semantic merge.
- **Owner orders, gossip stores (no durable log).** The owner stamps per-topic sequences but
  storage stays gossip-replicated. Lighter on paper, but owner failover then needs its own
  high-water recovery and epoch fencing — re-implementing precisely the parts of the durable
  plane that are hard, without its tests. Rejected.
- **One global retained owner.** A single node serializes all retained writes: a throughput
  bottleneck and a failover pinch-point, strictly worse than the per-group ownership
  placement already provides. Rejected.
- **Keep ADR 0014 as-is (accept divergence).** Fails the single-logical-broker expectation
  for exactly the state retained messages exist to cache; divergence is silent and
  unbounded in time. Rejected as the default; retained under explicit durable-off keeps it
  (§6).
- **Fetch retained from the owner on subscribe.** Re-rejected for the same latency reasons
  as ADR 0014: it taxes the common subscribe path to serve the rare heal.

## Amendment 1 (2026-11-05): eventual by default, strong by configuration

> **Decided 2026-11-05** by the maintainer, after sizing a deployment that retains every
> reading: "we should be AP by default for retained messages, but it should be possible to
> configure CP for retained messages." Issue
> [#1214](https://github.com/mbilling/fss-mqtt-broker/issues/1214).

### Why

This record's decision is a CP design. Its cost was accepted on the assumption that
retained publishes are infrequent. What one retained publish costs in 1.3.0, read from the
code:

- **The publisher waits for it.** A QoS 1 retained publish's ack waits until the topic's
  owner has committed the value with both copies (`hub/mod.rs`, `obligations_done`:
  `!p.awaiting_retained`).
- **One at a time per node.** A node keeps one hand-off of its own in flight, and one
  commit slot that the mutations peers route to it share (`hub/retained.rs`,
  `kick_retained_queue`). A commit is two replicated writes: the value, then its compaction
  (`mqtt-storage/src/retained_log.rs`, `write`).
- **Every node flushes every update on its hub loop.** The owner sends the committed value
  to every peer. Each applies it on the hub loop through `PersistentRetainedStore::set`,
  which is one redb transaction with an immediate fsync, and the loop waits for it
  (`hub/mod.rs`, `RemoteRetainedUpdate`; `mqtt-storage/src/persistent_retained.rs`,
  `persist`).
- **The queue drops on every path.** Every mutation passes the 1,024-entry queue. When it
  is full, the oldest mutation is dropped with its publish, which then never acks
  (`hub/retained.rs`, `enqueue_retained_mutation`). It is not only §5's heal-time queue,
  which is how SIZING.md describes it.

That chain is about five flushes and three round trips for each commit. From it, a cluster
carries a few hundred retained publishes a second, and as it nears that, every node's hub
loop spends most of its time waiting on flushes. This is an estimate from the code's
ordering; nothing has measured it. A power plant whose bridge retains every reading
publishes 10,000 a second on its own.

The brokers mqttd is compared with keep retained state available instead (read on
2026-11-05). Mosquitto holds it in memory unless persistence is on, and then saves it every
30 minutes by default, or every 5 seconds with its SQLite plugin. EMQX writes it to every
core node without a transaction, in memory by default, and its autoheal restarts the
minority side of a healed split. HiveMQ keeps 2 copies and describes its cluster as
favouring availability. A last-value cache mostly needs this: the newest value, on every
node, soon, kept through the loss of a node.

### Decision

**1. Two modes, one per cluster.** `cluster.retained_consistency`
(`MQTTD_RETAINED_CONSISTENCY`) takes two values:

- `eventual`, the default: points 2 to 5.
- `strong`: this record's decision, §1 to §7, with point 6.

The names are rule state's (ADR 0085): `eventual` means every node holds the data and the
copies converge, and `strong` is the mode that waits. With durable sessions off (§6) there
is no lease plane to be strong with, so retained keeps ADR 0014's behaviour whatever this
is set to. Whether that path should move to `eventual` as well is left open.

**2. Eventual: the write and its clock.** The node a retained publish lands on stamps the
value with its paced logical clock, applies it to its own retained cache at once, and marks
the topic changed for every peer. No other node is asked. The publisher's ack waits for
point 4's local write and, as before, for the publish's durable deliveries. It never waits
for another node's retained copy.

The clock:

- **What it is.** Every node keeps a 64-bit count of microseconds. Between events it
  advances at the rate of the node's own monotonic clock. A local write stamps its current
  value, at least one more than the last stamp the node issued. Every frame from a peer
  carries the peer's clock, membership pings included, and the receiver moves its clock up
  to it when the peer's is ahead.
- **What it never does.** It never reads or compares wall clocks between nodes, so a wrong
  time, a wrong time zone or an NTP step changes nothing. It assumes only that the nodes'
  clocks tick at about the same rate, which server hardware holds to within about 0.005%
  without NTP.
- **What it orders.** While frames flow, at least once a second with the membership pings,
  the nodes' clocks agree to within the network delay, about a millisecond. A write made
  more than that after another, on any node, gets the higher stamp. A client that
  reconnects to another node takes far longer than that, so its writes stay in order.
- **Ties.** Equal stamps are broken by node id, so every node picks the same winner.
- **Restarts.** A node saves its clock with every batch it writes (point 4). A restarted
  node starts from the saved value plus the time it was down, by its own wall clock, which
  is the only wall-clock reading and is compared with nothing but itself. It merges the
  first peer's clock before it stamps a write.
- **No skew rule.** A stamp ahead of the receiver's clock is never refused. Taking it moves
  the receiver's clock forward, and only the order of stamps matters.

**3. Eventual: the copies.** This is ADR 0085 D15's shape, applied to retained values:

- **Sending.** A task per peer link sends the changed topics' latest values in batches and
  clears their marks. What waits to be sent is bounded by the number of topics, not the
  number of publishes: a topic written 40 times while a batch is in flight is sent once. A
  congested link makes the task wait. Nothing is dropped, and no publisher is paused.
- **Receiving.** The peer link's reader applies each value to the cache directly, if its
  stamp is higher than the one held, with ties broken by node id. It is not a hub command,
  so it waits in none of the hub's lanes and never holds the hub loop.
- **Repair.** The digest exchange of ADR 0014 T6/T8 and its 2026-08-06 amendment still runs
  at link-up and every 30 seconds. It is re-based on stamps, so each topic converges to its
  highest stamp.
- **Clears** are stamped tombstones, kept and let go of by §4's rule as corrected in 2026-12:
  the newest 4,096 stay (#229).

**4. Eventual: what a crash keeps.** A writer task off the hub loop persists the cache in
batches, one redb transaction and one flush per batch. A retained publish's ack waits for
the flush of the batch that holds its value. Copies received from peers go through the
same writer less often, coalesced per topic, because repair can refill them. So:

- an acknowledged retained value survives a restart of the node that took it, and reaches
  every other node with its next batch;
- a value is lost only if the node that took it loses its disk before any batch has left
  it. The topic then keeps its previous value. The window is one batch long.

**5. Eventual: partitions.** Both sides keep taking and serving retained writes. When the
partition heals, repair gives each topic the value with the highest stamp. That is the
latest one, unless the two writes were closer together than the clocks' drift since the
split, a few seconds after a day. An acknowledged value can be replaced that way
without notice, and repair counts it on `mqttd_retained_divergence_total`. This is the
trade the maintainer chose: retained state stays writable on every node, and a partition
can cost a write that a concurrent one replaced.

**6. Strong: the same guarantee, in batches.** The strong mode keeps §1 to §7 and stops
doing one thing at a time:

- **Coalescing.** A mutation for a topic that already has one queued replaces it, and the
  replaced publish's ack waits for the newer value's commit. The guarantee is restated: an
  acknowledged retained value was committed, or was replaced by a later value of its topic
  that was. Nothing can read the replaced value once the newer one has committed.
- **Batching.** A commit carries every queued topic of a placement group in one append.
  The post-commit fan-out carries every topic of a commit in one frame per peer.
- **Pipelining.** Order is kept per topic instead of per node, so a node can have several
  hand-offs in flight. P6 serialized commits to keep two publishes of one topic in order,
  and T8 keeps one hand-off in flight to keep a publisher's order. Retained state needs
  only the first: a topic's value has no order relative to another topic's.
- **Off the hub.** Each node applies the fan-out's batches through point 4's writer, not
  on the hub loop.

**7. Agreement and upgrades.**

- **The wire.** Point 3's frames are new, at the next peer protocol (15), and additive.
  `PROTO_MIN` stays 6 (ADR 0038, ADR 0039). *Note (2026-12-13): protocol 15 has since
  been taken as a marker for a `$share` refusal code (issue #1219, ADR 0087 D7). These
  frames, and the test below that reads a member's negotiated protocol, use 15 only if
  no release has shipped at 15 when they are built. Otherwise they take the next number:
  a release that speaks 15 without them must not read as able to decode them.*
- **The mode in force** is computed by every node on every sweep, the way ADR 0073 §4
  computes the ownership domain. It is `eventual` only while every placement member has
  negotiated protocol 15 and is configured `eventual`; otherwise it is `strong`. `/statusz`
  shows the mode in force beside the configured one, and a node logs which members hold
  the cluster in `strong`.
- **The mode in force decides which version wins.** Under `eventual` a stamp beats a
  commit token, and under `strong` a commit token beats a stamp. Copies can disagree for up
  to one repair period after a switch.
- **A rolling upgrade from 1.3** stays strong until the last node runs the new release,
  and then turns eventual, the new default. That is a change of behaviour at upgrade, and
  the release notes must say so. An operator who wants strong sets it before the roll.
- **Strong to eventual** needs no migration. Every cache holds committed values, and they
  stay until the first stamped write of their topic.
- **Eventual to strong** starts with a repair round with every member. Then each owner
  commits the highest-stamped value it knows for every topic of its groups. Until a
  topic's commit lands, its copies keep their stamped value.

**8. What proves it.**

- **The harness** (ADR 0042) gains an oracle for the eventual mode. No node ever moves a
  topic to a lower stamp. Once writes stop and partitions heal, every node holds the same
  value within one repair period. With the nodes' wall clocks set hours apart, writes more
  than the network delay apart keep their order. An acknowledged retained value survives
  `kill -9` of the node that took it, unless a later value replaced it. The strong mode
  keeps the acked-facts oracle, which learns point 6's "replaced".
- **A rolling upgrade test** from 1.3.0 (`BASELINE_REF`) through the change of default.
- **The rig** measures both modes as a ladder of retained publishes a second (mqtt-load
  gains `--retain`), with the prediction below beside each result (ADR 0091 D7).

### The formulas

ADR 0091 D2's symbols, plus P, the cluster's retained publishes a second; T, the retained
topics; and b, the sending task's batch interval.

| Quantity | `eventual` | `strong` (point 6) |
|---|---|---|
| a retained publish's ack waits for | the local batch's flush | its topic's batch commit at the owner, with both copies |
| values each node applies a second | at most min(P, T ÷ b), off the hub loop | at most min(P, T ÷ the commit interval), off the hub loop |
| frames each node sends a second | about (N − 1) ÷ b | about (N − 1) × its own commits a second |
| how old another node's copy can be | about b + r | about one commit + r |

A fleet of 100 plants at full size has P = 1,000,000 and T = 25,000. With b = 100 ms, that
is at most 250,000 cache updates a second on each node, each a map operation off the hub
loop.

### Consequences

- **The default changes.** Retained values can differ between nodes for a moment, and
  across a partition a concurrent write can replace an acknowledged one. The release notes
  and GUIDE's limitations say so.
- **Clocks.** Neither mode compares wall clocks between nodes. The eventual mode's clock
  assumes only that the nodes' clocks tick at about the same rate. Rule state keeps its
  hybrid clock (ADR 0085 D6) for now, and could move to this one later.
- **Cost.** The eventual mode removes the owner round trip, the one-at-a-time chain and
  the flush per update on every node. Each node still applies every changed topic, in
  batches, off the hub loop.
- **The strong guarantee is restated** by point 6's coalescing.
- **Docs that change with the delivery:** CONFIGURATION, SIZING (the queue's description
  and these formulas), COMPARISON's partition row, THREAT-MODEL's clock note, GUIDE's
  limitations, and the release notes.

### Alternatives considered

- **Keep strong only, and make it fast (point 6 alone).** The ack would still wait for the
  owner and both copies, and the minority side of a partition could not change a retained
  value at all. That is the availability the maintainer wants by default.
- **A hybrid logical clock** (ADR 0085 D6), as this amendment first proposed. It orders
  writes by wall-clock time, so it is right only while the nodes' wall clocks agree. A node
  set ahead wins every concurrent write until the others catch up, and the clock needs a
  skew bound: rule state refuses a stamp more than 60 seconds ahead. Rejected in review on
  2026-11-05: "we should not expect nodes to be clock equivalent".
- **A plain Lamport counter.** It needs no clock at all and orders the writes a node has
  seen. But a client that reconnects to another node can publish there before its previous
  value has arrived, and if that node's counter is lower, the stale value wins. After a
  crash in a quiet cluster, it can stay until the topic's next write. Pacing the counter by
  elapsed time is what closes this: the clocks then agree to within the network delay, and
  a reconnect takes far longer.
- **Version vectors.** They show exactly which writes were concurrent, but a last-value
  cache must still pick one of them by an arbitrary rule, and they cost a vector per
  topic. There is nothing to merge sibling values with, as ADR 0085 found for its `lww`
  type.
- **The topic's owner numbers each write,** in memory, with no quorum. The order is right
  while the owner is reachable, but each ack waits for a round trip to it, and a partition
  needs a second scheme for the side without the owner.
- **A choice per publish,** like ADR 0072's tiers. One topic's values would then carry both
  kinds of version. A mode per cluster keeps one order per topic; a choice per topic prefix
  could come later.
- **Ack before the local flush.** It is faster again, and it is what EMQX's default and
  Mosquitto do. But a crash would then lose acknowledged values that never left the node,
  and one batch flush is cheap enough to keep that guarantee.
- **Fetch on subscribe.** Rejected again, for ADR 0014's reasons.

### Left open

- **Order supplied by the publisher,** as a later opt-in. An MQTT 5 user property carrying
  the source's own sequence or timestamp, used when present, would order a single writer's
  topics by the source's own order. It needs the edge to set it.
- **A subscriber between the live copy and the stored one.** With the durable store on, a
  retained publish reaches the subscribers that are there at once, and is its topic's
  retained message only when it is committed. A client that subscribes in between gets
  neither copy. On an idle node that is about 2.5 ms (measured 2026-12-30 with a client
  that subscribes right after the live copy: 300 misses of 300; the same in 1.3.0). It is
  longer on a busy node or a slow store. A publisher that waits for its acknowledgement
  can at least tell when the value is stored. A Will has no publisher: nothing waits for
  it and nothing tells. Closing it means holding the live copy until the commit, or
  giving a new subscriber the value that is on its way. Not decided. The Will scenarios
  of `demo/rules-live/feeds/wills.py` look again until the Will is stored, and warn when
  the first look missed it.

### Delivery

Tasks 0037-T15 to 0037-T23 in the
[delivery doc](../delivery/0037-durable-retained-messages.md), issue
[#1214](https://github.com/mbilling/fss-mqtt-broker/issues/1214).
