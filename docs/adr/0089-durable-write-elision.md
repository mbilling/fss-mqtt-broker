# ADR 0089 — Write elision on the durable QoS 1 path: a message the subscriber has acknowledged need never be written

- **Status:** Accepted
- **Date:** 2026-10-21 (accepted the same day)
- **Deciders:** project maintainers
- **Delivery:** [docs/delivery/0089-durable-write-elision.md](../delivery/0089-durable-write-elision.md) — plan, progress, and changelog
- **Issue:** [#1068](https://github.com/mbilling/fss-mqtt-broker/issues/1068)
- **Revisits:** [ADR 0061](0061-off-loop-durable-appends.md)'s ACK-AFTER-DURABLE invariant
  as stated for #124 ("the durable record exists before the wire send")
- **Related:** [ADR 0057](0057-durable-outbound-inflight.md) (durable outbound QoS 2 state),
  [ADR 0071](0071-owner-side-group-commit.md) (group commit),
  [ADR 0072](0072-per-message-durability-selection.md) (the opt-in weaker tiers),
  [ADR 0075](0075-pipelined-durable-appends.md) (pipelined appends),
  [ADR 0078](0078-replica-segment-log.md) (the segment log store),
  [ADR 0087](0087-delivery-across-a-false-dead-verdict.md) (holds across a false verdict)

> **Proposed 2026-10-21** by the maintainer: on the durable QoS 1 hot path, hold a message
> for a short time (the example given was 20 ms) to see whether it can be delivered to its
> subscribers and acknowledged before the fsync write; write only if it cannot. Durable QoS
> 1 is the path the project most wants to be great at. This record states the idea so it
> keeps the durability promise, and what would have to be shown before it is on by default.
>
> **Accepted 2026-10-21** by the maintainer, with the rule restated in their words: the
> message is sent to the subscriber within `write_elision_ms`; if it is not delivered and
> acknowledged in that time, it is written to disk, and the publisher is acknowledged once
> the write is durable. The default stays 0 until the evidence below is in.
>
> **Amended 2026-10-21** by the maintainer after the first rig sweep (T5): the window is
> 30–50 ms, documented at 50 ms; the head rule of D5 is narrowed to what order needs; a
> subscriber that keeps missing the window stops being held; the window shrinks only for
> memory. See [Amendment 1](#amendment-1--the-window-the-head-rule-and-slow-subscribers).
> On 2026-10-22 the maintainer added A5: the head rule applies per topic.
>
> **Amended 2026-11-03** by the maintainer on ADR 0093's h3 runs: a delivery behind a write
> in flight on its topic waits for that write, unsent, instead of being written too. See
> [Amendment 3](#amendment-3--a-delivery-behind-a-write-in-flight-waits-for-it-2026-11-03).
>
> **Amended 2026-11-04** after ADR 0093's eight-shard h3 run: a session's next packet-id
> block is reserved ahead of need, at its attach and when its current block is half spent,
> so a held delivery never meets a spent block. See
> [Amendment 4](#amendment-4--a-sessions-next-packet-id-block-is-reserved-ahead-of-need-2026-11-04).

## Context

A QoS 1 publish matching a persistent session is today acknowledged to its publisher only
once the message is durable: written on the session's owner and on a quorum of its replica
set (ADR 0042 T8), through the group-commit writer (ADR 0071) and the pipelined append
(ADR 0075). The delivery to an online subscriber is sent only after that write
(`hub/lanes.rs`, "the post-durable live send"). That order is #124's fix: before it, the
publisher was acknowledged on a bare socket send, and a node that died before the
subscriber's PUBACK lost an acknowledged message.

What the durable path costs, measured on one provisioning on 2026-10-21 (10 × CCX23
brokers, persistent `$share` consumers that are online and keeping up, 6,000 msg/s per
site, `bench/scale/durable-knees-2026-10-21.md`):

| store | 10 nodes | 3 nodes |
|---|---|---|
| redb (default) | stops at about 18.5k msg/s per node | about 19.3k per node |
| segment log (ADR 0078, experimental) | 27k per node GREEN, 29.9k at 99.5% of offer | 30k per node GREEN |

Clean-session QoS 1 on the same kind of hosts carries 39–45k per node. The difference is the
durable write and its replication round, paid for every message, including the large
majority that an online subscriber acknowledges within a few milliseconds. For such a
message the write protects nothing that the subscriber's acknowledgement does not already
settle: once the subscriber has acknowledged it, no session is owed it, and the durable copy
is truncated soon after (ADR 0074).

## Decision

### D1. The promise, restated

**The publisher's acknowledgement waits until every persistent session the message is owed
to has either acknowledged it or holds a durable copy of it.** Today only the second
discharges an obligation. This record adds the first.

The invariant this replaces is "durable before the wire". The invariant it keeps is the one
#124 was about: *an acknowledged publish is never lost*. A node that dies while a message is
held in its window has acknowledged nobody, so the publisher resends it (QoS 1 is at least
once) and nothing acknowledged is lost. The subscriber may receive that message twice, which
QoS 1 allows.

### D2. Which deliveries may skip the write

All of these must hold for a delivery to a persistent session to be *eligible*:

- the message and the subscription are QoS 1 (QoS 2 keeps its durable phase records,
  ADR 0057, and is out of scope);
- the session is attached on its owner node at fan-out time;
- the session's **head is clear**: nothing earlier for that session is in its durable queue
  unacknowledged, and no earlier delivery for it is still in a window (D5);
- the node is not in brownout, not draining, and not in a takeover window for that
  session's group (`takeover_open`, #1053);
- the elision memory bound (D7) has room.

An ineligible delivery takes today's path, unchanged.

### D3. The window

An eligible delivery is sent to the subscriber at once and **held**: its message stays in
memory, and the publish's acknowledgement waits. It ends in exactly one of two ways:

- **discharged**: the subscriber's PUBACK arrives within `durable.write_elision_ms`. No
  durable write, no replication. The obligation is settled;
- **written**: anything else first, namely the timer, the subscriber's connection ending, an
  ownership change for the group, brownout, drain, or the memory bound. The message is then
  appended through today's path, and the obligation is settled when the append is durable,
  as now. A PUBACK that arrives after the write started settles the in-flight entry as
  today's PUBACK does.

`durable.write_elision_ms` = 0 is today's behaviour exactly. The first release ships with 0.

### D4. Fan-out

A message with several owed persistent sessions is discharged only when every one of them
is, each by its own acknowledgement or its own durable copy. Some may be written while others
are elided. For a `$share` group, the obligation is the one member the delivery was placed
with (ADR 0087). Clean sessions and QoS 0 subscribers are not obligations and change
nothing.

### D5. Order

A session's durable queue order is its replay order (ADR 0061). An elided delivery has no
offset, so a later message that is written while an earlier one is still held would replay
ahead of it after a reconnect. Hence the head rule in D2, applied per session:

- while any delivery for a session is held or has fallen back to a write that is not yet
  acknowledged, every later delivery for that session takes the durable path;
- elision resumes for the session once its queue is empty again.

A subscriber that keeps up stays on the fast path; one that falls behind leaves it on its
first slow acknowledgement and returns when it has caught up.

### D6. In a cluster

The session's owner decides, as it decides the append today. A publish forwarded to the
owner is answered (`Reached`/`Stored`) only when its obligation there is discharged, so the
origin's acknowledgement waits the same way. The held-forward rule of #1053 and the holds of
ADR 0087 compose: a forward held for a takeover is not eligible, and an owner that dies in a
window has answered nobody.

### D7. Bounds

Held deliveries are bounded per node in entries and bytes (defaults to be measured). At the
bound, an eligible delivery is written instead. A held message costs its payload in memory
for at most the window, so the bound is roughly the window times the elided rate.

### D8. What is not changed

Offline persistent sessions, retained messages, Wills, QoS 2, and the opt-in tiers of
ADR 0072 (`local`, `relaxed`) keep their behaviour. The `quorum` tier keeps its meaning:
*durable on a quorum, or acknowledged by every subscriber owed the message*.

### D9. Observability

- `mqttd_durable_elided_total`: deliveries discharged without a write;
- `mqttd_durable_elision_fallback_total{reason}`: `timeout`, `disconnect`, `ownership`,
  `brownout`, `drain`, `bound`, `head`; for a delivery that waited behind a write
  (Amendment 3) also `behind` and `failed`;
- `mqttd_durable_elision_behind_total`: deliveries that waited behind a write in flight on
  their topic instead of being written too (Amendment 3);
- a histogram of the time a discharged delivery was held (the subscriber's acknowledgement
  latency);
- the elided share on `/statusz`.

## What counts as done before the default changes

On the rig, on one provisioning, with the same-hosts A/B shape used for the 2026-10-21
durable confirmation:

1. **The gain is real where it should be.** With consumers that keep up, elision on (a
   window of 20 ms) carries more durable QoS 1 per node than off, at p99 ≤ 1 s, on both
   stores.
2. **It costs nothing where it cannot help.** With offline consumers, and with consumers
   that acknowledge more slowly than the window, elision on is within the rig's run-to-run
   spread of off.
3. **Nothing is lost.** The identity ledger closes on every rung. The fault suites
   (`cluster_proc`, `cluster_stress`) pass with elision on, including a new schedule that
   kills a session's owner while deliveries are held, and history-check's promises hold
   (acknowledged durability, order, redelivery marked).
4. **Order holds** under a subscriber that alternates between keeping up and falling
   behind (a characterisation test of D5).

## Consequences

- **Good:** for subscribers that keep up, the durable path stops paying a write and a
  replication round per message, which is the cost the durable ceiling is made of. The
  publisher's acknowledgement latency becomes about one subscriber round trip.
- **Bad:** a subscriber that is online but slow pays the window on top of the write, for its
  first slow message. Duplicates after a crash in the window reach the subscriber as new
  messages (`DUP` 0), the same shape as #1058. The obligation ledger gains a second way to be
  discharged, which every path that settles a publish must respect.
  Since #1058 (2026-12-14), a re-send of a delivery whose write landed carries `DUP` after
  the crash. The duplicate this bullet means is a different one. The publisher retries a
  publish that was never acknowledged, and that retry is a new publish: the broker cannot
  tell it from the first one.
- **Benchmarks:** the durable rig workload has consumers that keep up, the best case for
  this change. A headline figure with elision on must sit beside the offline and lagging
  shapes of criterion 2.

## Alternatives considered

- **Acknowledge the publisher at the wire send, write behind.** Rejected: that is #124's
  defect. An acknowledgement must not precede both the durable copy and the subscriber's
  acknowledgement.
- **The `relaxed` tier of ADR 0072.** It weakens the promise per message, by the
  publisher's choice. This keeps the promise and changes only how it is met.
- **More batching or a faster store.** Done (ADR 0071, 0075) and in progress (ADR 0078); they
  compose with this. A faster write raises the ceiling; elision removes the write where it
  is not needed.

## Amendment 1 — the window, the head rule and slow subscribers

Decided 2026-10-21 by the maintainer, on the first rig sweep: 3 × CCX23 brokers, 2 copies,
the default redb store, persistent `$share` consumers that keep up, and
`MQTTD_SHARED_PREFER_LOCAL=0`, so two thirds of publishes cross nodes before the subscriber's
PUBACK can discharge them. One provisioning, run `knee-20261021T173147Z`; the card is
[`bench/scale/elision-window-n3-2026-10-21.md`](../../bench/scale/elision-window-n3-2026-10-21.md).

**What it showed.** At 10 sites (60,000 msg/s offered, 20k per node):

| window | elided | fallbacks | write latency | PUBACK hold p99 / p99.9 |
|---|---|---|---|---|
| 0 (off) | — | — | 35.8 ms | — |
| 5 ms | 1.5% | 713 | 31.2 ms | capped at the window |
| 10 ms | 1.6% | 419 | 33.0 ms | capped at the window |
| 20 ms | 6.1% | 850 | 34.7 ms | capped at the window |
| 50 ms | **98.1%** | 59 | **6.8 ms** | 19.7 / 29.6 ms |

At 1 site every window elided 99.6%. Under load the path is **bistable**: a few timeouts put
a session on the durable path, D5 keeps it there while anything it was written is
unacknowledged, writes slow to 30–90 ms, and a busy session (300 msg/s here) almost never sees
the gap it needs to return. A window that covers the loaded PUBACK tail never tips over.

### A1. The window

`durable.write_elision_ms` is documented at **50 ms**; 30–50 ms is the supported range. It
must cover the subscriber's acknowledgement tail under load (p99.9 30–44 ms at 10–15 sites
here), not its mean (under 3 ms). For a subscriber that keeps up a long window costs nothing:
a held delivery is discharged at its PUBACK, not at the window's end.

**The default is 50 ms from 1.3.0** (maintainer, 2026-10-21, together with the segment log
store as the default replica store for fresh data dirs, ADR 0078). It rests on A2, A3 and A5,
the cluster cases (T3), and the 2026-10-22/23 rig runs on main
([`bench/scale/elision-ab-n3-2026-10-22.md`](../../bench/scale/elision-ab-n3-2026-10-22.md),
[`bench/scale/rc130-max-n10-2026-10-23.md`](../../bench/scale/rc130-max-n10-2026-10-23.md)).

The window does **not** follow load. Raising it after timeouts appear comes too late, since
the sessions are already on the durable path; and a short window under light load saves
nothing.

### A2. The head rule, narrowed

D5's first clause stays: while any delivery for a session is **held**, every later one takes
the durable path, and a session's held deliveries fall back together and in order. Its second
clause ("or has fallen back to a write that is not yet acknowledged") is replaced by: **while
any append for the session is in flight**. A delivery that is already written and on the
wire, but not yet acknowledged, no longer blocks the next one from being held.

Order holds. After a crash the written delivery replays from the store; the later held one
was either acknowledged (and is never resent) or was never acknowledged to its publisher,
which resends it after. MQTT requires a resend to keep the original order of what is resent,
and nothing acknowledged is resent.

### A3. A subscriber that keeps missing the window

A session whose recent deliveries keep falling back on `timeout` stops being eligible for a
while, so its publishers pay the write alone and not the window on top (criterion 2). It
becomes eligible again after a quiet interval. The threshold and the interval are measured in
T7, not fixed here.

### A4. Memory

The window shortens, or new holds stop, only as the node nears the D7 bound. That is the one
cost of a long window that grows with load.

### A5. The head rule per topic (2026-10-22)

MQTT orders messages per topic: what one client publishes to a topic reaches a subscriber
in that order. Nothing orders two topics. The head rule therefore applies per **session and
topic**, not per session:

- **A write in flight blocks a hold only on its own topic.** A held delivery on topic A may
  go on the wire ahead of a written one on topic B whose write has not landed.
- **A held delivery is written before a later one on its topic.** When a delivery takes the
  durable path while its session holds earlier deliveries on the same topic, those are
  written first, in send order, and counted as fallbacks with reason `head` (D9). Their
  appends then sit ahead of it in the session's lane, so the store and a resume replay the
  topic in the order it went on the wire. Held deliveries on other topics stay held.
- **A timeout still writes all of a session's held deliveries, in send order.** That is
  stricter than A5 needs, and simpler.

The second point also closes a gap in the first implementation (T2). It wrote an ineligible
delivery at once while earlier ones for the same session were still held, for example under
a full receive quota or the D7 bound. A replay could then deliver the later one first.

What it buys depends on how many publishers share a topic. In the T5 sweep every publisher
has its own topic, so a (session, topic) pair sees about 0.5 msg/s against 300 msg/s for
the session. Where many publishers share one topic, the rule stays close to per session.

## Amendment 2 — the periodic reconcile scan is not a takeover window (2026-11-02)

Decided by the maintainer ("fix") on the four-shard h3 runs of ADR 0093 (Amendment 2 there,
rows in its delivery doc).

**What they showed.** D2 excludes a node "in a takeover window for that session's group".
The implementation asked `takeover_open()`, which is also true while ANY inherited-session
scan is in flight, and on a durable node the periodic reconcile starts one every 30 s.
Every round of those runs showed it: for each scan's flight every delivery of the node was
written, a burst of 8,000–16,000 appends every 30 s. Two shards absorbed it. Four shards at
167,500 msg/s did not: the bistable path of Amendment 1 tipped over, the writer and the
data disk fell behind, and the pending table's bound dropped acks.

**The window, stated.** A takeover window is open while the eager migration window is armed
(a peer's death, a membership or committed-lease change, and the boot) or while the boot
scan or a scan that window started is in flight (`takeover_window_open`). The periodic
reconcile scan does not open it. The sessions such a scan materialises are offline, so they
are never held; and an ownership move it might find can land in any second between two
scans, when elision runs anyway, so closing elision for the scan's own flight protected
nothing. A takeover that asks for its scan while a periodic one is in flight takes that
scan over, and the window lasts until it lands. The forwards #1053 holds still wait on any
scan (`takeover_open`): that rule is about answering, not holding.

## Amendment 3 — a delivery behind a write in flight waits for it (2026-11-03)

Decided by the maintainer on the h3 runs of ADR 0093 (its delivery doc, "Sixteen workers
measured on h3" and "The combined build measured on h3") and the withdrawal of ADR 0075
Amendment 1.

**What they showed.** A5's first point, that a write in flight blocks a hold on its own
topic, was built as "written too". On a topic that sees a delivery every 1.7 ms, as a
session's does at 300,000 msg/s, that is the gain of Amendment 1's bistable path: once one
delivery is written, the next finds its write in flight and is written, the writer's batch
deepens, its commit lengthens, and every delivery on every busy topic is written until the
offer drops. Two rounds of 24 fell in within their first seconds and stayed there to the
drain, with commits of 35,000–73,000 ops at about 550 ms and acks of 9–11 s. Bounding the
writer's batch (ADR 0075 Amendment 1) cannot open the loop: no commit is shorter than the
gap between two deliveries on a busy topic, and a shallower batch clears a backlog slower.

**The rule.** A delivery that is eligible under D2 but for a write in flight on its session,
connection and topic **waits behind that write**: unsent, unwritten, its obligation
registered, counted against D7's bound. When the last write in flight on the key lands and
its delivery goes on the wire, what waited goes after it, in order, each sent and held for
the window as any hold is, and its publisher is answered by the subscriber's PUBACK or the
fallback write, as D1 says. Order holds: nothing goes on the wire ahead of the write it
waited behind, and nothing waiting is in the store, so a replay cannot reorder it.

What waits is written instead, in order, when it cannot wait:

- a later delivery on the topic takes the durable path: what waits is written first, as
  A5's second point writes what is held (reason `head`), so the store keeps the order;
- the session detaches: written as offline deliveries, for the replay (reason `disconnect`);
- brownout or a drain, as for holds (reasons `brownout`, `drain`);
- at the write's landing the session is no longer eligible (its quota full, the bound
  reached, backed off, a record in flight): written on its connection, and what waited
  after it waits again, behind that write (reason `behind`);
- the write it waited behind failed: it fails with it, as a lane's tail does (ADR 0075),
  so the publishers retry in their order (reason `failed`).

**What it changes.** Under load a busy topic sees one write per spell of ineligibility, not
one per delivery, and the writer idles again as soon as the subscriber acknowledges: write
mode ends by itself. A delivery waits at most one write's flight before its window starts,
which is what the written delivery itself waited, unless its session has become ineligible
meanwhile. `mqttd_durable_elision_behind_total` counts what waited; `/statusz`'s
`write_elision` block reports it as `behind`.

## Amendment 4 — a session's next packet-id block is reserved ahead of need (2026-11-04)

Written from ADR 0093's eight-shard h3 run (`h3-20261103T192204Z`, its delivery doc's
"Eight shards measured on h3"), issue #1209.

**What it showed.** Every round from 375,000 msg/s up began with the same write storm, the
rounds that carried and the rounds that failed alike: in the round's first eight seconds
appends ran at 105,000–160,000 a second at 0.5–1 s each, elision timeouts at
68,000–160,000 a second, and 20,000–29,000 jobs queued in session lanes; from the twelfth
second on nearly every delivery was elided again and an append took 1.7 ms. Every
`append-backlog-full` drop of the run, 17–478 a round, landed in those first seconds, when
some session's lane passed its 256 jobs. Which round lost one was chance, so the ladder's
knee there, 380,900, was the transient's tail, not a capacity.

**Why.** A session reserved its packet-id block only once the current one was spent (ADR
0007 T9, reserve-at-spent since issue #242 finding A). A session that has just attached has
none. Its first delivery was written, by D2's rule that a hold needs a block, and that
delivery's send then waited in the session's backlog for the reservation, a second store
write. While the backlog was not empty D2 refused every later delivery to the session, so
each was written too, until both writes landed. At a load step every durable session does
this at once: tens of thousands of writes the window would have spared, which flood the
writer, which lengthens every write, which lengthens the spell. Amendment 3's rule is not
the cause: it keeps a delivery behind a write unwritten, but a session waiting for its block
is ineligible, not behind.

**The decision.** A session's next block is reserved before it is needed:

- a durable session reserves its first block when it attaches (a clean session reserves
  nothing then: it has no durable state for a block to advance);
- any session reserves its next block once the current one is down to half
  (`PKID_RESERVE_AHEAD`, 512 of `PKID_BLOCK`'s 1,024 ids);
- single-flight, as before: nothing while a reservation is in flight or a block is banked.
  The spent-block path stays as it was, for a first publish that outruns the reservation
  its attach made.

**What it changes.** The reservation answers long before the block runs out, so a held
delivery never meets a spent block and a session's first delivery after an attach is held
like any other. The number of reservations is the same, one per block; they are made
earlier. A takeover skips at most two blocks of ids instead of one, which the 65,535-id
space absorbs as it absorbed one.

## Amendment 5 — a fallback write that lands during a reattach is not replayed (2026-12-14)

**The problem** (issue #1275). A held delivery's in-flight entry has no log offset until its
fallback write's completion links one (`link_elided_offset`). A detach writes the held
delivery. If the subscriber reconnected while that write was in the session's lane, three
things happened in order:

1. the write landed;
2. the attach resumed the entry with `DUP` under its original id;
3. the attach read its first replay page from the store, inline, before the hub had handled
   the write's completion.

The page held an entry the attach could not match to the in-flight one, whose offset was
still unset, so it went out again under a fresh id with `DUP` 0. The session then held two
in-flight entries for one offset.

**The decision.** An attach that finds the session's lane with work outstanding does not read
its first page inline. It starts the replay cursor without a page and reads the first page on
the lane, like every later page. The lane drains its writes' completions before a page read,
so the fallback write's completion is handled first; `link_elided_offset` gives the entry its
offset and adds it to the cursor's resumed offsets, which the page then skips. An attach with
an idle lane, or with a lane whose worker has gone, reads inline, as before.

**What it changes.** Only a reconnect that races writes in its own lane. Its replay starts
when those writes are done, and live `QoS` 0 meanwhile is written behind the replay, as during
any resume replay (0041-T18). The fix sketched in the issue, matching queued entries to
unlinked in-flight ones by topic and payload, was not taken: it pairs wrongly when two held
deliveries carry the same message, and then releases an offset that is still in flight.

**Evidence.** `hub/tests/elision_reattach.rs`: the write lands and its completion is held in
the store while the subscriber reconnects. One copy comes back, under the original id with
`DUP`; before, a second followed under a new id with `DUP` 0. It fails if the first page is
always read inline, and if a linked offset does not reach the cursor.

## Open questions

- Whether a publish whose subscriber is on another node (a relocated session's frontend)
  is eligible, given the extra hop in the acknowledgement path. (The T5 sweep forced the
  extra hop and held 98% at 50 ms; the relocated-frontend case is still untested.)
- Whether a resend after a crash in the window can carry `DUP` to the subscriber (#1058).
  Answered for a delivery whose write landed: since #1058 its re-send after the crash
  carries `DUP`. One whose write never landed was never acknowledged, so its publisher's
  retry is a new publish and goes out with `DUP` 0.
