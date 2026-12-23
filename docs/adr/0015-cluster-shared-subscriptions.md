# ADR 0015 — Cluster-wide shared subscriptions

- **Status:** Accepted
- **Date:** 2026-06-17
- **Deciders:** project maintainers
- **Supersedes:** the cluster limitation in [ADR 0010](0010-shared-subscriptions.md) §5
- **Delivery:** [docs/delivery/0015-cluster-shared-subscriptions.md](../delivery/0015-cluster-shared-subscriptions.md) — plan, progress, and changelog
- **Related:** [ADR 0001](0001-session-durability.md) (cluster routing),
  [ADR 0014](0014-cross-node-retained.md) (the other cross-node fix)

> This record states the decision only. How it is being built and how far along it is
> live in the [delivery doc](../delivery/0015-cluster-shared-subscriptions.md).

## Context

ADR 0010 implemented shared subscriptions but, in a cluster, delivered a matching
message to one member on **every** node that had a group member — up to one delivery
*per node*, not the single cluster-wide delivery the spec intends. The cause: each
node selected independently from its *local* members, because the only thing
gossiped about a shared group was its underlying `{filter}` (as ordinary interest),
and a forwarded publish ran each receiving node's own local shared selection.

ADR 0010 §5 deferred the fix as needing "a designated-node-per-group or a cross-node
claim protocol." This ADR delivers it.

## Decision

### 1. The originating node selects one member globally and targets it

Selection moves to the node that **receives the publish from a client**. That node
holds the global membership of each shared group (its own members plus members
gossiped from peers, §2), runs the round-robin over the *whole* group, and:

- if the chosen member is **local**, delivers to it directly;
- if the chosen member is on a **peer**, sends a targeted
  `PeerMessage::SharedDeliver { client, topic, payload, qos }` to that peer, which
  delivers to exactly that named client.

Because exactly one node (the publisher's) selects for any given publish, there is no
double-delivery and no cross-node consensus on a cursor: the round-robin cursor lives
on the selecting node, per `(ShareName, filter)`. Per-publisher-node fairness is
sufficient — the spec leaves member selection implementation-defined.

### 2. Shared-group membership is gossiped with node + client attribution

A node gossips its shared groups as `PeerMessage::SharedInterest` — a full snapshot of
`(ShareName, filter, [(client, granted QoS)])` — on the same triggers as the ordinary
interest snapshot (subscribe/unsubscribe/detach, and on peer link-up). Each node keeps
the latest snapshot per peer; a dead/closed link drops it. The global member list for a
group is the local members followed by each peer's members (peers in node-id order, for
a stable cursor).

Shared filters are **no longer** folded into the ordinary interest snapshot: ordinary
forwarding (`forward_to_peers`) is for non-shared subscribers only, and shared delivery
rides exclusively on the targeted `SharedDeliver` path. This also removes the wasteful
ordinary-forward to nodes that had only shared members.

### 3. Delivery paths are cleanly separated

- **Ordinary**: local fan-out + interest-filtered forward to peers; a received
  `RemotePublish` delivers to ordinary subscribers only (it no longer runs shared
  selection — that was the double-delivery).
- **Shared**: the originating node's global selection (§1), delivering locally or via
  `SharedDeliver`. A received `SharedDeliver` delivers to one named client (online →
  send, persistent-offline → queue), bypassing selection.

A single `deliver_to_client` helper implements the online-or-queue logic for one named
recipient and backs both an ordinary target and a shared target.

### 4. Selection policy preserves the single-node semantics

Round-robin over the global list, preferring a member that can receive immediately — a
**local online** member or **any remote** member (the peer delivers or queues) — and
falling back to a **local persistent-offline** member (queued locally) before giving
up. With no peers this is exactly the ADR 0010 online-preferring local round-robin, so
single-node behaviour is unchanged.

## Consequences

- **Good:** a shared publish is delivered exactly once cluster-wide; no double-delivery;
  no consensus needed (the publisher's node decides); single-node behaviour and the
  QoS / retained-skip / offline-queue rules from ADR 0010 are preserved; ordinary
  forwarding is now strictly for ordinary subscribers.
- **Cost / limits:** membership is eventually consistent (a just-joined member may miss
  a publish until its `SharedInterest` propagates); round-robin fairness is per
  publishing node, not a single global sequence; cross-node `SharedDeliver` carries no
  message-expiry deadline (same carried limitation as `RemotePublish`); remote member
  liveness is not known to the selector, so it may target a member that is offline on
  its home node (which then queues it) even when a local member is online — an
  acceptable, spec-permitted selection quality trade-off.

**As delivered (2026-09-11, issue #574 / 0015-T9).** The Decision text above
still describes originator-selects over the *whole* group; that is the accepted
design and is not rewritten. Shipped selection is **locality-preferring**
(default on since #511) with an indexed remote path (`remote_by_filter`,
#481/#524). When locality is on, the cursor's rotation domain is the local
online prefix; remotes are consulted only when this node has no online member.
**Load-distribution consequence for operators:** a worker's share follows the
publisher share of the node it is connected to, not even group-wide
round-robin. Size `$share` fan-in for that skew. Fairness/spillover remains
#537 Phase 3.

**QoS 0 pressure admission (2026-09-13, #482 / 0015-T10).** Before enqueue,
a locally selected member whose outbound cannot fit this QoS 0 message is
replaced, when possible, by an online member of the **same group and filter**.
Local headroom uses the send path's packet and accounted-byte limits (including
application properties); each matching group's commit rechecks after preceding
groups have enqueued. Locality still prefers a local member with room; otherwise
an online remote member with a usable peer link can be chosen. The cursor advances
past the alternative, including across remote members. With no alternative, the
original send path records one `outbound-full` drop. No retry occurs after a send,
and QoS 1/2 selection and durability obligations are unchanged.

**Append-lane pressure (2026-11-08, issue #1219).** The same commit-time check, for
any QoS: a locally selected member whose durable-append lane is at its cap (256 jobs)
is replaced, the same way, by a member that can take the message now. Before, the
lane rejected the delivery at submit, counted `append-backlog-full`, and failed the
publish closed — the publisher's ack withheld, its connection closed so it sent again —
though the group had members with room. A lane fills when its session's appends stall,
as they do while its group moves to a joining node: the 8 → 12 join of AWS run
`h3-20261106T194402Z` counted 5,918 such rejections in one burst on four brokers. The
re-selection after a peer refused a delivery (0041-T12) passes over such a member too.
With no member that can take it, the publish still fails closed and is counted. A
member on a peer is not checked: its node answers `Failed`, and the publisher retries.

**Amended (2026-12-13, issue #1219): a member on a peer.** That last sentence no longer
holds between two nodes whose link negotiated peer protocol 15. The dealing node still
knows nothing of a remote lane. The member's node checks the lane when the delivery
arrives, by the full-lane rule the deal uses for its own and before it does anything for
the delivery. If the lane is full it refuses the delivery to the dealing node, with
code 4 of `ForwardVerdict::Refused` (ADR 0087 D7), and counts nothing. The dealing node
moves the delivery to a member that can take it now, as it does after a brownout
refusal, with two differences: the delivery is offered to at most 8 members in all, and
if none takes it the publish fails closed and is counted `append-backlog-full` once, on
the dealing node. The member that refused never receives the moved message, so what it
does receive stays in publish order; the moved message is unordered against the other
member's deliveries, as any re-selected delivery is (ADR 0087).

What this does not cover:

- A link below protocol 15 (v1.3.0 speaks 14) behaves as before: the delivery is
  rejected and counted on the member's node, answered `Failed`, and the publisher's ack
  is withheld.
- A `QoS` 0 delivery, or any other that is sent unanswered, is shed and counted on the
  member's node as before.
- A member on another hub shard of the dealing node is handed to its shard without the
  check (ADR 0093). The refusal was not tested on a node that runs hub shards.
- A member that is gone while its lane is still full (a lane is reaped only once idle)
  is answered as gone, code 3, not as busy.
- The check does not ask whether the write would have been elided (ADR 0089): a member
  whose lane is full is refused either way, as the local deal passes it over either way.
- Each delivery dealt to a full member costs one refused round trip, for as long as the
  lane stays full. Nothing remembers the member as full between publishes.
- This is tested with the two nodes' hubs in one process. It has not been measured on
  the rig, and how many of run `h3-20261106T194402Z`'s 5,918 rejections were dealt by a
  peer is not known: with the default locality a node deals to its own members first,
  and the run kept no broker logs.

**Amended (2026-12-13, issue #1219): a member whose appends are failing.** A full lane
is how a *stalled* append shows. An append that fails fast fills nothing. Once a
session's group has started to move to a joining node, the node the session is still
connected to answers its appends "not the owner" or "no quorum", and each failure
withholds a publisher's ack and closes that publisher's connection so it sends again.
The deal kept no memory of a failure and gave such a member every one of its turns,
though its group had members whose appends land: 3,255 `not-owner` on one broker and
about 9,300 `no-quorum` in 8 s on another, in the 8 → 12 join of run
`h3-20261106T194402Z` while its fourth joiner formed: the same scrape intervals as the
burst above.

A session's lane now keeps a mark for 30 sweeps after an append or an outbound-id record
on it failed. A write the store accepts (stored, or rejected by the session's queue cap)
clears the mark at once; a read, or a passthrough that made no store call, leaves it.
For a delivery that owes an append (a persistent member, at QoS 1 or 2, not a live-only
message) the deal passes a marked member's turn, before anything is enqueued, to a
member that can take the message now: every turn for the first six sweeps (the hold,
about five to six seconds), then every turn while anything is outstanding on the
member's lane (the probation). Past the hold the member is dealt one delivery at a time,
a probe: a write that stalls before it fails, as one does while the store's replication
call waits out its 5 s bound, holds that one probe and no second delivery joins it. The
re-selection after a peer's refusal, or after the member a peer was dealt is gone,
passes over a marked member by the same rule, and only for a member that is online and
can take the delivery now: never to queue it at an offline one.

The mark never admits or refuses a delivery. It is read only where this node chooses
among a group's members. With nobody else to take the message the marked member keeps it
and the store answers: stored if the store has recovered, else failed closed and counted
`durable_append_failures_total`, as before. That holds after a peer's refusal too: the
mark is a prediction, a refusal closes a v3.1.1 publisher just as a failed append does,
and a recovered store takes the message. A turn that lands on a *full* lane, when no
other member can take it now, goes to a marked member whose lane has room, if there is
one, for the same reason: the store's answer is what is counted, not
`append-backlog-full`.

What it costs, and what it does not cover:

- The first failure is not prevented. A member is marked when its first failed append is
  answered. The publish that found out is withheld, and so is any other dealt to that
  member before the answer came back. For a write that stalls until the store's
  replication call gives up (up to 5 s), that can be as many as its lane holds.
- When the hold ends the member is dealt a probe. If the cause has not passed, the probe
  fails one publish and renews the mark: one failed publish per failing member per hold
  plus the time the probe took to fail (about six seconds for a failure answered at
  once, about eleven for one that waits out the 5 s bound), where there was one per
  turn. That is the count `durable_append_failures_total` shows. Each failed publish
  still closes its publisher, so publisher reconnects fall with it only as far as the
  failures were dealt by this rule; how many were is not known (below).
- A member whose store has recovered, and which has no other durable traffic, waits
  out the hold before it takes `$share` turns again, and then takes one at a time
  until a probe is stored. Its turns go to the group's other members meanwhile.
- A lane that other work keeps busy (QoS 0 passthroughs, QoS 2 releases, replay
  pages) is passed over until the mark runs out, 30 sweeps after its last failure,
  though nothing on it failed since. Nothing is lost; the deal is skewed. An idle lane
  kept for its mark is reaped when the mark runs out.
- Only members on the dealing hub shard of the dealing node are read. A member on a
  peer is dealt to as before and its node answers `Failed`. What a peer deals to a
  marked member here is appended as before: the refusal above is for a full lane
  only.
- A group with nobody online is dealt as before, to an offline member whose appends
  may be failing.
- A delivery that owes no append is dealt as before, by its lane's room alone: a QoS 0
  publish, a member granted QoS 0, a clean session, a live-only message.
- A marked member's turn can go to a member on a peer whose link is too old to carry a
  storage answer, and is then sent without one, as a full lane's turn already could.
  Only pre-1.0 builds speak such a link (peer protocol below 7).
- A durable subscription outside a `$share` group has no other member. Its publishes
  are withheld while its session's group moves, by decision (ADR 0043 §2, ADR 0005).
- Tested on one node's hub, with a store that fails one client's appends. Not measured
  on the rig. How far the publisher reconnects of a join fall depends on how many of
  the failures were dealt by the publisher's own node and shard, which the run did not
  record.

**Reproduced (2026-12-13, issue #1219): the join burst, with the stall injected.** The
pass-over of a full lane (append-lane pressure, above) is now exercised through a real
join.
`cluster_stress::a_join_while_a_share_members_appends_are_stalled_sheds_no_delivery`
runs three nodes in one process over the replicated store, with every append for one
`$share` member held in its node's store and the group's other member free. Once the
held member's lane is full (`mqttd_append_lane_jobs` reads 257) every later turn goes to
the free member. A fourth node then joins and takes the held session's group, and the
node closes that session to re-home it with its lane still full; then the stall lifts.
`append-backlog-full` stays 0 on every node throughout, every acknowledged publish
reached the group, and every publish is acknowledged once its publisher sends it again.
It passes with two hub loops and at replication factor 2. The stall is injected: why a
join stalls appends is not reproduced, nor 8 → 12, the rig's load or a delivery a peer
dealt (every publisher is on the members' node), and the test asserts nothing of the
failing mark above. Not measured on the rig.

**Amended (2026-12-14, ADR 0041 0041-T22): a member that cannot keep up.** A fourth
commit-time case passes a turn: a member here that is behind (`Hub::share_member_behind`).
It is behind while it reads its queue back from its log, while its backlog is at its bound,
or, for a `QoS` ≥ 1 delivery, while it holds 1,000 unacknowledged messages. Its turn goes
first to a member that keeps up. While the deal prefers this node's members, that scan stays
on this node: the member keeps the message in its own queue, so there is nothing to rescue.
With nobody, the member keeps the turn. A target that also cannot take the message (a full
or failing lane, a full outbound for `QoS` 0) gives it to any member that can, behind or not.
A behind member is never traded for queueing at an offline one, and a delivery moved after a
peer's refusal passes over it by the same rules. The brownout peek
(`shared_plan_owes_durable`) now passes turns as the commit does, for every case above. The
pressure path also walks the rotation by position from the member whose turn it is, and at a
fractional bias moves the phase by one per message. Before, it chose by rank among the
members with room, which could give one member every turn. Members on other nodes or hub
loops are never behind to this node. Tests: `hub/tests/shared_behind.rs`.

The normal local-online path stays O(1) in group size; pressure triggers a bounded
member scan. This is **not remote capacity credit or downstream flow control**:
remote capacity is unknown, a forwarded QoS 0 message can still be dropped at its
destination, and the bridge's live queues are not bounded by its disconnected spool.
Proportional downstream delivery remains the open acceptance target in #482; the
local tests and channel-receipt microbenchmark do not establish it.

**As delivered (2026-06-24, 0015-T7 / 0015-T8).** The Consequences costs
"SharedDeliver carries no message-expiry" and "remote member liveness is not
known" were the deferred trade-offs at acceptance. Both shipped: expiry rides
`PeerMessage::SharedDeliver`, and `SharedGroupsWire` carries per-member
liveness so the selector skips an offline-at-home remote when a live member
exists.

## Alternatives considered

- **Designated owner node per group** (route all of a group's traffic through one node
  that selects). Rejected as heavier: it adds a routing hop for every shared publish and
  couples shared delivery to the placement ring; originator-selects needs only
  membership gossip already analogous to interest gossip.
- **Cross-node claim/lock per message.** Rejected: per-message coordination latency for
  no real gain over letting the single originating node decide.
- **Leave it per-node (ADR 0010 §5).** Rejected: it violates the single-delivery
  contract the feature exists to provide.
