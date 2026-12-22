# ADR 0043 — Elastic cluster resize (grow, shrink, replace)

- **Status:** Accepted
- **Date:** 2026-07-13 (accepted 2026-07-14 — P1–P5 delivered; see the delivery doc)
- **Deciders:** project maintainers
- **Delivery:** [docs/delivery/0043-elastic-cluster-resize.md](../delivery/0043-elastic-cluster-resize.md) — plan, progress, and changelog
- **Related:** [ADR 0021](0021-bounded-lease-voters.md) (voter cap, stickiness, demote-to-learner —
  the consensus half of resize, already built), [ADR 0016](0016-swim-membership-stability.md)
  (failure-domain-aware voter spread), [ADR 0028](0028-link-gated-voter-admission.md) (a joiner
  becomes a voter only when reachable), [ADR 0026](0026-lease-group-raft-timing.md) (joint-consensus
  membership changes), [ADR 0019](0019-graceful-shutdown.md) (leave/drain/flush — extended here with
  data handoff), [ADR 0006](0006-consensus-and-replication.md) / [ADR 0007](0007-durable-store-integration.md)
  (the quorum-replicated group logs whose replica sets resize moves), [ADR 0017](0017-durable-attach-readiness.md)
  (recovery honesty across ownership moves), [ADR 0042](0042-durable-plane-stress-harness.md)
  (the harness whose oracle verifies all of this), [ADR 0039](0039-versioning-and-upgrade-policy.md)
  (rolling binary upgrades ride the same one-node-at-a-time motion),
  [ADR 0005](0005-session-affinity.md) (sessions attach on their owner — ownership moves are
  client-visible until the proxy lands)

> This record states the decision only. How it is being built and how far along it is live
> in the [delivery doc](../delivery/0043-elastic-cluster-resize.md).

## Context

"Adding a node adds throughput" is capability claim #3
([CAPABILITY-PLAN](../CAPABILITY-PLAN.md)), and the upgrade path it implies — start on a
laptop, grow to a server pair, grow to a zone-spread five, shrink back when the bill
matters — is a core sell to early adopters. The **consensus half** of that story already
works and is unit-tested: the membership reconciler admits joiners as learners, openraft
catches them up on the lease log, vacancy-fill respects failure domains, voters demote to
learners on shrink, all within the voter cap (ADR 0016/0021/0026/0028).

The **data half does not exist yet**. A 2026-07-13 inventory of the code and test suite
found, for every resize direction:

- **New replicas are hollow.** When the placement ring changes, a node entering a group's
  replica set receives only *new* appends — nothing back-fills the group's history. The
  hollow replica still counts toward quorum, so a later takeover recovery can assemble a
  "quorum" of {empty newcomer, lagging survivor} and silently drop committed entries that
  live only on the third copy. The only repair path (`recover_key`) fires on an
  owner-epoch change, never on a replica-set change.
- **Ownership moves are lazy.** A group's new owner recovers each key on first touch;
  between the ring change and that touch it serves nothing and migrates nothing — the same
  window the ADR 0042 harness exposed for takeovers (exhibit ⑥) reopened by resize.
- **Leaving loses copies.** ADR 0019's graceful leave announces departure and flushes
  local writes, but hands off neither leases nor replica data. Remove two of a group's
  three replicas and its committed data can walk out the door with them.
- **Laptop-mode data never re-replicates.** A single-node broker writes single-replica
  (quorum = 1) groups; the replicas added as the cluster grows never receive that history.
- **No integration test resizes a running durable cluster.** Every multi-node test forms
  its cluster before serving; the stress harness kills and restarts within a fixed
  membership.

One more honesty item: with two members, replica sets clamp to two and quorum is 2-of-2 —
a two-node durable cluster has *strictly worse* write availability than one node. The
upgrade story must say so.

## Decision

Resize — grow, shrink, and their composition (rolling host replacement) — becomes a
**first-class, data-safe operation**, verified by the ADR 0042 harness under the same
acked-facts oracle as every other fault. Five parts:

### 1. A replica is not a replica until it has caught up

A node entering a group's replica set starts as a **catch-up replica**: it back-fills the
group's existing log (the `ReplicaKeys` key-discovery + `recover_key` quorum-read
machinery from ADR 0042 T9, pointed at the group instead of a session) before it counts
toward *any* quorum — append quorums and recovery-read quorums alike. Until then the
group's effective replica set is the old one. The caught-up watermark is durable state,
not a guess: a restart mid-catch-up resumes or restarts the back-fill, never fakes
completion. This closes the hollow-replica hazard and, with it, the laptop-data case —
growing 1→N back-fills the single-replica history as a plain instance of the same rule.

**Amended (2026-11-17, issue #1218): recovery reads count only the copies that vouch.**
Recovery counted every answer toward its read quorum, the recovering owner's own copy
included, and asked only that one of them be complete (P1's anchor). A joiner leading the
group then made up the quorum with its own empty copy and ONE complete copy, and a complete
copy can lack a committed write: a replica that missed the write but applied the truncate
after it is gap-free and empty. At R=3 a resume then answered session present 0 while
another replica still held the session. `recover_key` now reads until the complete copies
form a quorum by themselves, as this section says; that never stops the reads earlier than
the anchor did. Two gaps remain. When the complete copies cannot form a quorum (a replica
down while a joiner leads), the merge still rests on the complete copies there are. A
replica whose link stays up but which never answers holds each such read for the RPC
timeout (5 s) before that merge. And the
catch-up sweep stamps a copy current when it has no gap, even if it is stale. At the default
R=2 every commit is on both copies, so neither the defect nor the change arises there.

**Amended (2026-12-13, issue #1218): a catch-up stamp waits for a view of every committed
member.** The sentence above, that at R=2 every commit is on both copies, holds for one
node's view of a group's replica set. Replica sets are not committed: each node computes
them from the members gossip has told it about, and a joining node's view starts partial.
A seed's join reply named at most six members (`gossip_fanout`), the rest arrived over the
next seconds, and a node whose id sorts before a member it has not heard of is not dialled
by that member either. The catch-up sweep judged "every live member answered key
discovery" over the node's own view. In a cluster of eight or more, a joiner's first view
can leave out both nodes that held a group's history: every member it knew had answered,
none held a key of the group, and the sweep stamped the joiner's empty copy caught up for
a set made of the members it knew. Lease assignment does not wait for a stamp, so the
joiner led the group; its recovery read trusted the stamped copy, found no session record,
and `claim_session` wrote a fresh one. The resume was answered session present 0. The
8 → 12 join on the rig lost 11 of 1,920 sessions this way, as far as can be told without
its broker logs; the 3 → 5 and 5 → 8 joins, where a first view misses at most one member,
lost none.

The sweep now stamps nothing after a full catch-up until this node can name every member
of the lease group's committed membership, itself included
(`Placement::observes_whole_roster`): the same three conditions the roster fallback of
`recover_key` already asks for. A roster that does not name the node predates its
admission; a member the node has never observed may hold history.

Naming a member is not hearing it. A member this node observed and has since buried (its
own probes timing out under load, a partition) is still counted by the lease group and
still named, but it is no longer among "every live member" and is not asked. It may be
alive and hold the history. So a node's **first** stamp for a group also waits for an
answer from every committed member: until the buried one answers, or the lease leader
drops it from the group. A node that already holds a stamp for the group was current with
a cohort and has been in the set since (the stamp is cleared on leaving), so its own copy
carries the history; for it the live members' answers are enough, as before.

Until a copy is stamped it vouches for nothing. A read that finds no vouching copy goes to
the roster fallback, and while the view is partial or a committed member is silent that
refuses. Every durable operation on the group is refused with it, not only a resume: a
first-time persistent CONNECT (the node cannot show that the session does not exist) and a
QoS 1 or 2 enqueue, whose acknowledgement is withheld. A refused CONNECT is retried and,
past `ATTACH_RECOVERY_TIMEOUT` (5 s), answered Server unavailable (`0x88`), never as a new
session. The sweep is armed again by every change to the roster as this node names it,
because what ends either wait can be the lease log alone (an admission, or the leader
dropping a member), on a tick where no member came or went in the node's own view. A
sweep that left groups waiting is also given a new budget when a peer's link comes up: a
member that can now be asked is what it was waiting for, and a budget spent before the
link arrived was otherwise spent until the next membership event.

A member can also be linked and not answer, being overloaded or wedged, and its recovery
changes nothing the sweep is armed on. So a sweep whose groups wait does not stand down.
After 24 such rounds (two to four minutes) it warns once, naming the members that did not
answer, and goes on asking every 60 driver ticks, about a minute. Rounds that find only
copies to heal are counted apart, 24 of them, and then the sweep stands down as before: a
member that misses an answer now and then does not keep it going for a copy that will not
heal. The members are asked all at once, so a round that some never answer costs one RPC
timeout (5 s) and not one for each. The sweep runs on the driver, so while a linked member
stays silent, whatever else the driver does, a lease move included, can be up to 5 s late:
about every 11 s during the first 24 rounds, as before this change, then about once a
minute. One wait does not end by asking: a member whose key list exceeds one
peer frame (16 MiB) cannot send it, which was so before this change. (Amended 2026-12-22:
as first written, the sweep stood down here too, and without a warning, because the
warning was judged by links and not by answers.)

What this costs, and what it leaves:

- A joiner vouches later: not before every member has been named to it and, for a first
  stamp, has answered. To keep that short, a seed now answers a node coming in (one it
  does not hold yet, or a new life of one it does) with its whole view, in as many
  datagrams as the view has fanouts of members, instead of the first six. The answer is
  bounded at eight datagrams (`JOIN_REPLY_DATAGRAMS`: 48 members at the default fanout);
  what a larger view has left arrives by gossip, as before. The bound is there because
  the answer goes to the address a greeting came from: where a cluster runs without a
  gossip key that address can be forged, and an answer sized by the view would be a
  stream of datagrams aimed at a third party, as long as the sender cared to make the
  view. A member the seed already knows that greets it again (the deaf-peer re-prime, a
  certificate request, a seed configured by name and greeted every period) is still
  answered with one datagram: every member of a large cluster can send those at once,
  and a whole view in answer to each would multiply that traffic by the cluster's size.
  The reply is a shortcut and no more: a datagram can be lost, and the stamp rule above
  is what holds when the view is partial. Without the whole reply a node learns the
  rest mostly as each member's own probe reaches it, one probe a second in a shuffled
  round over the members. A member finishes the round it is in before the joiner enters
  its shuffle, so that is up to about two rounds, twice as many seconds as the cluster
  has members, and about one round on average: in a cluster of a dozen, longer than the
  5 s a CONNECT waits. That is read from the code, not measured. The next 8 → 12 run on
  the rig should expect some `0x88` answers and withheld acknowledgements in each joiner's
  first seconds, and should not read them as a new defect.
- Members already in the cluster are held too, briefly: while the lease group counts a
  joiner that a member has not observed yet, that member's own full catch-ups wait.
- A member the lease group counts and this process never observed holds the node's
  stamps back until it is seen alive or the lease leader drops it, which the membership
  reconcile does a few ticks after gossip buries it. Dropping needs a leader. A lease
  group that has lost its majority drops nobody, and a process that starts in that state
  cannot name the members that are gone: its full catch-ups are held until the majority
  returns or those members are seen alive, where before this change it stamped once every
  live member had answered. That is deliberate. Such a process cannot tell a member that
  is gone from one it has not heard of yet, and the second is the defect. The driver
  warns once when a sweep has spent its budget held by the node's view, and goes on asking.
- Not closed, stamps already on disk. A read trusts a stored stamp that equals the set the
  node computes from its current view, with no roster check. A node restarted with its
  data directory and a partial view can therefore vouch for a copy that went stale while
  it was down, when the set it computes from that view is the one it was stamped for. And
  a stamp a version before this fix wrote wrongly stays: where the set of the joiner's
  partial view was also the final set, the stamp is current and its empty copy keeps
  vouching until the group's set next changes. Sessions already answered session
  present 0 were overwritten by the fresh record and are not recovered by upgrading.
- Not closed, the roster's own lag: a member the lease group admitted after the membership
  this node last applied is not on its roster yet. It can hold a group's history, but
  only as a copy of what a member on this node's roster still holds, so it is not the
  only holder.
- The pure-shrink re-stamp is unchanged: it trusts a stamp earned earlier.

### 2. Ring changes migrate eagerly, not on first touch

A membership change triggers the same eager materialization the harness forced for
takeovers (ADR 0042 T9): new owners scan, recover, and advertise the groups they gained —
sessions, retained state, interest — without waiting for a client or publish to touch
them. The takeover window machinery (settle/re-route, mesh-whole ack rule) already holds
acks honest while this runs; resize inherits it unchanged.

**As delivered (2026-08-14, issue #284):** P2 released the moved sessions that were
*offline*. The LIVE mirror was missing, and it is the one a rolling upgrade hits: a node
readmitted after a roll rejoins gossip membership — and turns `/readyz` green — a couple
of seconds before it re-enters the lease voter set, so its groups' leases are still parked
on the interim holder from its absence. A session that resumes in that window is relocated
onto the interim holder correctly (ADR 0005 decides at CONNECT) and stranded there when
the lease legitimately returns; every publish toward it is then refused `NotOwner` (ack
withheld) with no self-heal until the client's keepalive fires. As delivered, an ONLINE
persistent session whose group's **committed lease** names another node is closed on the
hub's sweep tick after a two-tick grace, so the client relocates on its next CONNECT.
Bounded four ways: the grace; the requirement of a committed lease (never the HRW
fallback, so the transient ring/lease split is not a trigger); a per-session cooldown; and
the requirement that the owner be relocatable at all (else ADR 0005 §5's
degrade-don't-refuse keeps serving locally, counted rather than looped). No durable state
moves — the session's queue is in its group's replicated log, which the real owner holds.

**Amended (2026-08-15, issue #284 rounds 2–3).** Three corrections to the paragraphs
above.

1. **The takeover window does NOT hold acks honest for this path.** P2's claim ("the
   takeover window machinery … already holds acks honest while this runs") is true of
   *membership* events, which arm the settle window on every node at once. A lease/voter
   move arms nothing anywhere: the cluster driver pushes it into the shared placement ring
   and no hub is told. So the honesty here comes from the close **changing nothing but the
   connection**: the closing node keeps routing and advertising the moved session's
   subscriptions — the cluster's only evidence that a message is owed to it — and lets
   `release_moved_sessions` take them on its own pre-existing scan cadence, where the
   release is already paired with the settle pass that clears held acks. Every publish
   toward the session is withheld throughout, exactly as before the fix, at every entry
   point: locally the append fails `NotOwner`; a peer's forward is answered *failed*; and
   at a third node the fan-out reaches both nodes and the first terminal verdict wins, so
   the old node's failure withholds the ack even when the owner's `stored` arrives first.
   The price is a double-advertise window (both nodes advertise the filters, so publishers
   to them retry) lasting about a tick inside a roll and up to the 30 s reconcile cadence
   for a lease move with no membership change. Shortening it by arming the eager window at
   the close was **rejected**: it accelerates a release that no successor claim witnesses,
   trading an unbounded honest refusal for a bounded lie. That unwitnessed release is a
   pre-existing property of `release_moved_sessions`, reachable with no rehome in the story
   at all, and is recorded as a follow-up in 0043-P6.
2. **Closes are capped per tick** (32/node/s), remainder deferred and counted
   (`mqttd_session_rehomes_total{reason="deferred"}`, once per session per deferral
   episode — the pass re-derives its candidates every tick, so counting the per-tick
   deferral events would report ~n²/(2·cap) for an n-session move). Uncapped, resize's
   ~1/N-of-groups move closed every affected session in one dispatch — measured 400 closes
   in one to two ticks, 25–44 ms of on-loop sweep time — and sent them all to reconnect on
   the same instant onto the coldest node.
3. **The LWT volume is one will per rehomed session, not "a handful".** Every rehome close
   publishes the client's Last Will (spec-required, and consistent with takeover/`evict`
   — see ADR 0005's note), so a resize emits on the order of *sessions/N* false
   device-offline events, paced only by the per-tick cap. The cap is therefore also the
   will-storm cap.

The candidate scan is additionally **gated on a placement ownership version**, so a
steady-state tick does no scanning at all: unconditional, it took the `sweep` dispatch
from ~4.0 ms to ~6.6 ms per tick at 5000 online sessions (release build, this fixture),
forever, for a condition that only arises when a lease moves. The gate is edge-triggered on
*ownership*, so it needs a second trigger for the other way a session becomes misplaced —
by **arriving**. A persistent session that attaches to a non-owning node after the lease
already moved is seeded into the observation set at the attach (one committed-owner read per
persistent attach, nothing per tick); without it the pass would never look at that session
again and the wedge would return silently, with the gauge reading zero.

**Amended (2026-12-13, issue #1219): what a move costs publishers, and what was not
built.** Between the moment a session's group starts to move and the moment the session
is re-homed, the node it is connected to cannot store for it. A publish owed to it is
withheld, and the publisher's connection is closed so that it sends again. That is the
fail-closed rule above doing its work, not a loss. The 8 → 12 join of AWS run
`h3-20261106T194402Z` counted 9,168 publisher reconnects in that round. Its ledger
closed with no message missing, though not on this rule alone: `$share` group mates took
what 11 sessions lost to another defect would have had (#1218).

One part of that cost was not owed. A `$share` group can give the message to another
member, and the deal now passes over a member whose appends are failing or whose lane is
full, while another member can take the message (ADR 0015, with its limits).

For a durable subscription outside a `$share` group there is no other member, and the
cost stays, by this section's decision. What could remove it was considered and not
built:

- **Hold the append and retry it in the lane.** On the node that lost the group's
  lease a retry cannot succeed until the lease comes back. The session's lane is FIFO,
  so every later delivery to the session waits behind the hold and the lane fills. The
  lane worker retries nothing, by design (ADR 0061).
- **A deadline on a stalled append.** The store may still commit an append the hub
  gave up on. The publisher's resend would then be stored beside it: a duplicate
  delivery, which QoS 2 does not allow.
- **Forward the append to the committed owner.** Two nodes would then act for one
  session while it moves. ADR 0005 rejected a transparent re-relocation because it
  turns exactly-one-owner from a structural property into a timing argument, and this
  has the same shape. It would need the witnessed release recorded below as this
  ADR's follow-up (issue #294), and a new peer frame.

### 3. Shrink is a decommission, not a disappearance

Removing a node on purpose becomes an explicit **decommission**: the node (a) stops
accepting new sessions, (b) waits until every group it owns has a caught-up successor
and every group it replicates retains its full replica count *among the remaining
members* (rule 1 does the copying), (c) demotes from voter per ADR 0021, then (d) leaves
per ADR 0019. Decommission is observable (progress via the health endpoint) and
interruptible (a crash mid-decommission is just a crash — the survivors recover as for
any death). How the operator requests it (signal vs. admin endpoint) is a delivery
decision.

### 4. The two-node truth is documented, not papered over

2 nodes = quorum 2-of-2 = no write fault-tolerance. The operator docs state it, the
recommended upgrade is **1→3 in one motion**, and 2 nodes is supported as an explicit
waypoint (e.g. mid-way through 1→3) whose degraded margin the health endpoint reports.

### 5. Resize joins the harness vocabulary

The ADR 0042 stress harness gains `join` and `decommission` schedule steps, and dedicated
upgrade-path tests cover 1→3, 3→5, 5→3, and the rolling host replacement (add one,
decommission another) — all under the unchanged acked-obligations oracle, which is
already sufficient to catch resize data loss. Rolling binary upgrade (ADR 0039) rides the
same one-node-at-a-time motion and gets a whole-cluster test exercising the proto
negotiation window.

## Consequences

- Grow becomes safe *and* boring: start the new node with `MQTTD_SWIM_SEEDS` pointing at
  any member, and the cluster does the rest — the operator guide is one paragraph.
- Writes to a group pay no new cost in steady state; catch-up cost is paid once per
  joined replica, off the hot path.
- Decommission gives the 5→3 cost-reduction exercise a supported path; pulling plugs
  remains crash semantics, handled by the existing takeover machinery.
- (Historical: until part 1 landed, resize of a durable cluster was unsupported and
  the README said so; that warning is gone — the README now carries the resize guide.)

## Alternatives considered

- **A standing rebalancer / anti-entropy daemon** (Cassandra-style repair): continuous
  background reconciliation of every replica. More machinery than the problem needs —
  replica sets change only on membership events here, so event-driven catch-up with a
  durable watermark covers the same safety with none of the steady-state cost. Revisit if
  per-group replica placement ever becomes dynamic.
- **Operator-driven manual migration** (copy the data dir, edit seeds): error-prone
  exactly where the product promises ease, and impossible to make atomic against live
  writes.
- **Consistent-hash rings with virtual-node movement** to minimize data motion: HRW
  already moves the minimum set of groups per membership change; the gap is copying
  bytes, not choosing fewer of them.
- **Do nothing (status quo):** silently violates the durability contract on the exact
  operation the capability plan advertises.

## Amendment (2026-08-18): a committed-lease move arms the eager window everywhere (issue #294)

`release_moved_sessions` drops a moved session's routing on evidence that *this node* is
not the owner — never on evidence that the new owner routes the session. When the move
arrived with a membership change, the change armed eager scan windows on every node and
the release raced nothing; but a **pure lease move** (assigner rebalance, lease-leader
change, a paced resize drain outside the eager window) armed nothing anywhere, so the old
node's release on its ~30-tick reconcile could precede the new owner's claim on *its*
~30-tick reconcile by most of a minute — and in that gap a publish toward the session
matched nobody, `routing_unsettled()` was false, and the fan-out was answered `Stored`
for a message stored nowhere (an origin node then acked its publisher).

Since issue #294 the hub's sweep watches `Placement::ownership_epoch()` — monotone,
bumped exactly by committed-ownership movement, pushed to every durable node by its own
driver within a reconcile tick — and an advance arms the **same scan-paired eager
window** a membership change arms (`takeover_reconcile_ticks`, whose scans call
`settle_pending_publishes`; arming anything without that pairing stalls held acks, the
measured #284 hazard). Release and claim therefore happen inside one armed window on
both nodes, and while it is open the `matched == 0` honesty gate holds local acks and
answers peer forwards `Failed`. Proven red-first: with the armer disabled, a forward
sent at the observed moment of release is answered `Stored` (the lie, deterministic);
with it, `Failed`.

**Residual, stated:** the release is still *unwitnessed* — if the new owner never claims
inside the window (dead mid-move; session expired on it), a publish after settling
reaches the documented no-known-subscriber ack-and-drop arm. Closing that requires
per-session hand-off evidence on the peer bus (`PeerMessage::Interest` carries filters,
not client ids) — issue #294's exit 1, the witnessed-release frame, recorded here as the
follow-up shape rather than attempted under this amendment.

## Amendment (2026-12-14): the old owner decides its `NotOwner` withhold before the fan-out (issue #1054)

The honest window above relies on the old owner *withholding* a publish toward a session
it still routes but can no longer enqueue for: the durable append is refused `NotOwner`
and the publisher retries. The refusal used to arrive after the fan-out. By then the
publish had gone live to the session's co-subscribers here and, as an acked forward, to
every peer advertising the filter, including the new owner's live subscribers. Each retry
delivered it to all of them again: one acked publish reached a live subscriber on the new
owner four times in `cluster_stress::a_takeover_with_a_live_subscriber_still_delivers_to_the_moved_session`.
A refusal with side effects breaks the issue #238 rule that a refusal is effect-free.
With the change below the same test saw one copy in each of 4 runs; without it, 4
copies in one run of 2 (the count depends on how many attempts land before the old
node releases the session).

The hub now keeps `misrouted`: the persistent sessions it keeps whose group's **committed**
lease another node holds. It is rebuilt when `Placement::ownership_epoch()` moves and
seeded by `finish_attach` for a session that arrives on a non-owner, the edge that moves
no lease (the same edge #284 round 3 seeds `misplaced` for). A committed lease elsewhere
is exactly what the store's ring check refuses `NotOwner`, so the set never names a
session whose append would succeed at that epoch. In the plan pass, before `deliver`, a
client's gated publish (`AppendGate::Pending`) that owes one of those sessions a durable
append is answered `Failed`, with nothing delivered, forwarded or retained. Each doomed
append is counted `durable_append_failed{reason="not-owner"}` as the store would have
counted it. In the steady state the set is empty, and the publish path pays one epoch
read and one `is_empty`.

**Deliberately not predicted:**

- A publish the hub gated itself during a drain, an ungated one and a relaxed one (ADR
  0072). Nobody retries the first two, and the third is answered at the local fan-out,
  so a withhold would lose copies that are delivered today.
- Every peer path: a forward, a settle re-route (`replay`), a shard hand-off. Those
  answer an origin that may have answered its publisher already. A drain-gated origin
  never re-sends, and a re-route of an answered entry is not retried, so a prediction
  there could lose a message.

**Residuals, stated:**

- A publisher on a *third* node fans out to the old owner (which answers `Failed`) and to
  the new owner (which stores and delivers). Its retry reaches the new owner's
  subscribers again. Closing that needs the old owner's refusal to reach the origin
  before the origin forwards, which is a peer-protocol change.
- The window between the replicated lease store moving and this node's driver pushing
  the move into the placement. In that window the lease source refuses `NotOwner`
  while the committed map still names this node, so nothing is predicted and the old
  behaviour applies. It lasts at most one reconcile tick.
- A `$share` member here that is misrouted is still dealt its turn. After its first
  refused write, the failing mark of issue #1219 passes its turns on.
- On a node with several hub loops, a misrouted subscriber that another loop owns is
  handed the publish as before.

## Amendment (2026-12-17): an interest snapshot its sender knows is incomplete does not settle its peers (stress seed 6; proto 16, additive)

Exhibit ② made a peer's first interest snapshot on a link do two jobs. It opens forwards
to that peer (ADR 0087), and it counts the link toward `mesh_settled`, so a gated `QoS` 1
publish that matched nobody may be acked once every peer has spoken. The second job
assumed that a node never gossips before its routing view is authoritative. The
ten-tick backstop breaks that assumption on purpose: a node whose session scans never
complete gossips its live interest anyway, so its live clients stay reachable. That
snapshot leaves out the durable sessions the node could not read, and its peers took
it as complete.

Stress seed 6 (row ⑪ of the ADR 0044 delivery ledger,
`docs/delivery/0044-release-readiness-assurance.md`) is that path. `st6-a` restarts while `st6-c`'s
inbound bus is severed, so `sub-6-2`'s replica group {a, c} has no quorum and every
scan on `st6-a` lands incomplete. At the backstop it gossips `["st/6/1"]` without
`st/6/2`. The joiner `st6-j1` links, receives that snapshot, counts `st6-a` as settled,
and handles publish `m-6-7` to `st/6/2`: it matches nobody, and only `st6-j1`'s own
join window holds its ack. When the window drains, the ack is released with no
forward. The heal follows the ack, and 0.84 s after the ack `st6-a`'s scan completes
and it advertises `st/6/2`. By then the entry is retired and nothing re-routes
`m-6-7`, so `sub-6-2`'s queue replays without it.

**The rule.**

- A node advertises its interest as INCOMPLETE while its last counted session scan is
  incomplete, until the valve below runs out. Counted means #1049 quarantine has had
  its say: a session quarantine counts as seen makes the scan complete. With several hub shards, every shard's last
  counted scan must be complete. Each shard's completeness travels inside the routing
  partition it publishes (`RoutingPartition::scans_complete`), so shard 0 reads the
  filters and the flag from one refresh, and a shard that has not published reads as
  incomplete.
- On a link that negotiated proto 16 an incomplete snapshot goes as the new frame
  `IncompleteInterest` (postcard index 35, appended). Its body is the same as
  `Interest`'s. On a link below 16 it goes as `Interest`, as before. `interest_frame`
  is the only builder of either frame.
- A receiver applies an incomplete snapshot's filters as usual: the first one on a
  link opens forwards, and live clients on the degraded node stay reachable. The
  link's `interest_incomplete` bit keeps it out of `mesh_settled`, so zero-match gated
  acks stay held.
- When the peer later sends a complete snapshot, the receiver clears the bit,
  replaces the filters and re-routes what it holds (`reroute_held_to`), all in one
  dispatch. Each re-routed ack then waits for that forward's verdict.

**Bounds.** A receiver's hold ends at the earliest of:

- the degraded node's scan landing complete;
- #1049 quarantine, about 120–150 ticks after the session first goes unread;
- the valve at `INTEREST_INCOMPLETE_ADVERTISE_TICKS` (180 ticks of advertising
  incomplete, WARN). A const assert keeps the valve longer than quarantine needs to
  decide;
- the degraded node's death, which existing membership handling covers.

The pending table's cap (65,536 entries or 64 MiB) still evicts and withholds rather
than acking.

The ten-tick backstop itself is unchanged, so ADR 0087's "a snapshot within ten
ticks" still holds. A healthy cluster puts no new frame on the wire.

**Mixed versions.** The degraded node is the one that sends the snapshot; the origin
is the one that would ack.

| Degraded node | Origin | Outcome |
|---|---|---|
| this build | this build | held, then re-routed |
| this build | v1.3.0 or a main build at 15 | acked as before (residual) |
| v1.3.0 | this build | acked as before (residual) |
| v1.3.0 | v1.3.0 | as before |

Builds at 15 or below decode strictly, and index 35 would end the link. The frame is
therefore only put on a link that negotiated 16. Proto 15 was not reused because main
builds already speak it. `PROTO_MIN` stays 6.

**Costs.**

- While any member's snapshot is incomplete, zero-match gated PUBACKs are held
  cluster-wide, not only on the degraded node.
- A stale-route forward is answered `Failed` (withhold, retry) on every node while a
  third member is incomplete, because the receiver-side twin still reads
  `routing_unsettled`.
- A `$share` delivery to a group that has nobody holds rather than failing fast.

**Residuals, stated.**

- Links below proto 16, in both directions, during a roll (the table above).
- The #1049 quarantine residual is now explicitly cluster-wide. After quarantine,
  peers ack zero-match publishes for filters that only the quarantined session had.
  Nothing is stored for it, and nothing is replayed when the quarantine lifts.
- The valve class (failed enumeration, more unread sessions than the scan names, a
  changing unread set) loses as before, at 180 ticks instead of 10, with a WARN.
- A degraded node answers `Reached` or `Stored` to a forward that matched a live or
  known subscriber while its own scan is incomplete. An unread session there that
  shares the topic can still miss it. That is a separate fix: hold the answer while
  the scan is incomplete.
- A successor whose scan lands incomplete only after its peers' takeover window has
  drained, and the fresh-SUBSCRIBE gossip race (#219), are unchanged.
- `SharedInterest` carries no completeness flag. Members a node could not read stay
  invisible to `$share` selection.
- An incomplete snapshot still replaces a peer's older complete one. Publishes to the
  omitted filters are held and re-routed, not forwarded and refused.
- Settle-window replays live in memory. They are lost if the origin crashes during
  the hold, which can now last as long as the quarantine or valve horizon.

**Verified by:**

- unit tests, each failing under its named mutation:
  - `mqtt-cluster`: `incomplete_interest_is_appended_at_index_35_under_proto_16`;
  - `mqttd` peer reader: `an_incomplete_interest_frame_reaches_the_hub_marked_incomplete`;
  - `settle_gate`: `an_incomplete_snapshot_routes_live_interest_but_holds_a_zero_match_ack`
    and `a_legacy_snapshot_still_settles_the_mesh`;
  - `unreadable_session`: the backstop, quarantine, valve and later-scan cases;
  - `cluster_shards`: `shard_0_advertises_complete_only_over_partitions_that_say_so`
    and `a_peers_incomplete_snapshot_reaches_every_shard`;
- `cluster_stress` seed 6, which failed 5 runs of 5 before the change.
