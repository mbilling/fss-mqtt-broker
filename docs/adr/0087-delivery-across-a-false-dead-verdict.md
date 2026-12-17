# ADR 0087 — A QoS ≥ 1 publish is acknowledged only when every node that owns a subscriber has accepted it: no path around the acknowledged forward

- **Status:** Proposed
- **Date:** 2026-10-13
- **Deciders:** project maintainers
- **Delivery:** [docs/delivery/0087-delivery-across-a-false-dead-verdict.md](../delivery/0087-delivery-across-a-false-dead-verdict.md) — plan, progress, and changelog
- **Issues:** [#973](https://github.com/mbilling/fss-mqtt-broker/issues/973) (the loss),
  [#975](https://github.com/mbilling/fss-mqtt-broker/issues/975) (the false verdict a short
  outage still ends in), [#971](https://github.com/mbilling/fss-mqtt-broker/issues/971)
  (closed: formation, and re-admission after a false verdict),
  [#1020](https://github.com/mbilling/fss-mqtt-broker/issues/1020) (0087-T3: confirmation
  and its resolution)
- **Related:** [ADR 0016](0016-swim-membership-stability.md) (membership stability, and its
  2026-10-12 amendment), [ADR 0042](0042-durable-plane-stress-harness.md) (T9: "acked means
  durable, cluster-wide" — where the acknowledged forward comes from),
  [ADR 0005](0005-session-affinity.md), [ADR 0015](0015-cluster-shared-subscriptions.md),
  [ADR 0014](0014-cross-node-retained.md) / [ADR 0037](0037-durable-retained-messages.md),
  [ADR 0083](0083-rule-engine.md), [ADR 0082](0082-bounded-hub-ingress.md),
  [ADR 0075](0075-pipelined-durable-appends.md), [ADR 0057](0057-durable-outbound-inflight.md)

> **Direction decided 2026-10-13** (the maintainer, on #973): *the publisher's QoS ≥ 1
> acknowledgement is given only after the node that owns the subscriber has accepted the
> message, with no path that bypasses it — take the time and do it right.* The record stays
> **Proposed** because the sub-decisions in §6 are open; it is accepted when they are
> settled. Nothing in the delivery path is changed by the change that adds this record: it
> brings the tests that pin today's behaviour, the measurements, and this design.

## Context

Node A holds node B `Dead`. B is alive, its clients are connected, and the network between
the two works: the verdict is false. After #971's fix such a verdict ends within the
tombstone's 30 s and a formation no longer produces one; an outage of one member shorter
than the suspicion window still does, at ten nodes and above (§7, #975).

While the verdict stands, a QoS 1 publish that arrives at A for a subscriber on B is
acknowledged with a normal PUBACK and delivered to nobody (#973). The README says "733
million messages ledgered, none lost"; this is a way to lose one that no ledger of ours
looks at, because none of our faults is a wrong membership verdict.

Two cases are kept apart throughout:

- **B is unreachable from A** — a real partition. A cannot deliver whatever it does; the
  question is what it tells the publisher, and when.
- **A wrongly believes B dead while the path works** — the false verdict. A had a way to
  deliver and discarded the message.

## 1. What exists today

The peer protocol already has an end-to-end acknowledged forward (ADR 0042 T9 exhibit ⑤;
0041-T11/T12; #648; #738; #784). For a publish with an acknowledgement gate, the hub
registers a pending entry (`register_pending`), turns every peer whose announced **interest**
matches into a `ForwardObligation` (`forward_to_peers` → `register_forward`), sends it under
a sequence number, retransmits it under the same number every sweep tick while it is
overdue and the link is up (`sweep_pending_forwards`), and releases the publisher's answer
only when no obligation is outstanding (`try_complete_pending`). The receiver recognises a
repeat by `(origin node, seq)` plus a content fingerprint in a 16,384-entry window per
origin (`forward_is_repeat`), applies a forward once, and answers when its own durable
appends have landed (`finish_peer_verdict` → `answer_forward`). An obligation toward a peer
whose **link is merely down** is recorded and held, and sent when the link returns.

**Which forwards take that path, and which do not:**

| Message | Frame | Answered? | The publisher's acknowledgement waits? |
|---|---|---|---|
| Client publish, QoS 1 or 2, to ordinary subscribers on a peer — **clean sessions included** (the path is chosen by the publish, not by the session) | `PublishAckedTagged` (proto ≥ 12: origin id, re-route flag), `PublishAcked` below | `PublishVerdict { Stored \| Reached \| Refused \| Failed }` (proto ≥ 7; `Reached` proto ≥ 11), `PublishAck { ok }` at proto 6 | **Yes** |
| The same to a `$share` member on a peer | `SharedDeliverAcked` (proto ≥ 7), named member | the same verdict; a refusal or a death re-selects within the group (`reselect_shared`) | **Yes** |
| … to a `$share` member over a proto-6 link | `SharedDeliver` | no | no — fire-and-forget. (No supported release speaks 6: v1.1.0 is 12.) |
| What a rule derives from a QoS ≥ 1 publish, at QoS ≥ 1 (ADR 0083) | as a client publish: each derived message has its own gate | yes | **Yes** — the original's PUBACK waits for all of them |
| QoS 0, any origin | `Publish` / `SharedDeliver` | no | nothing to wait; shed and counted on a backlogged link (`peer-backlog`, `hub-ingress`) |
| A Will; what rules derive from a Will or a client/session event; `$SYS` statistics | `Publish`, whatever the QoS | no | no publisher exists; ungated by design (issue #238, ADR 0083) — **fire-and-forget at QoS ≥ 1** |
| Retained, non-durable mode, gated | acknowledged forward to *interested* peers; a plain `Publish` broadcast to the rest so they store it | interested peers only | for the interested peers; a missed broadcast is back-filled by the link-up digest (ADR 0014 §3) |
| Retained, durable mode | the commit through the topic's owner | yes (commit-gated) | **Yes** (`awaiting_retained`) |

**What happens to a forward already in flight when its target is declared `Dead`**
(`peer_dead`):

- An ordinary obligation toward the dead peer is **discarded**, and the entry gets a
  re-route grace of `REROUTE_GRACE_TICKS` (8 sweep ticks, one second each). During it the
  sweep and the settle pass forward the publish, flagged as a re-route, to any peer that
  now announces matching interest — the durable takeover path: the lease's new owner
  materialises the inherited sessions and announces their filters, and on a proto ≥ 12
  link the tagged frame lets it skip a session that already holds the message. If nobody
  announces it, the grace runs out and the publisher is answered **`Accepted`**: not
  failed, not left to time out, and with no answer from anyone. (If the link to the same
  peer comes back inside the grace, the peer counts as a re-route candidate and is sent
  the publish again.)
- A `$share` obligation is re-selected within its group at once; if no member is left, the
  acknowledgement is **withheld** (`shared_exhausted` → `drop_pending`).
- The receiver-side window for forwards *from* the dead peer is dropped
  (`forward_windows.remove`), so a forward that peer retransmits after returning is
  applied a second time.

**So the gap of #973 is this, and nothing in the acknowledged path itself:**

1. **The obligation is derived from the interest table, and `PeerDead` erases the peer's
   interest.** A publish that arrives afterwards finds nobody on B to owe, creates no
   obligation, and is acknowledged — at once, or at the end of the routing-settle window
   if nothing else matched (`settle::awaits_settle`). The acknowledged forward is never
   reached. `peer_disconnected`, for a link that is merely down, keeps the interest on
   purpose and says why; `peer_dead` is the same outcome by another door.
2. **Obligations already in flight are discarded** and answered `Accepted` after eight
   ticks if no successor appears.
3. **`$share` membership is dropped more readily than interest** — by `peer_dead` and
   also by `peer_disconnected` — and the settle pass re-routes ordinary interest only. A
   publish for a group whose members are all on a peer with no link finds no group; it is
   held while the mesh is not whole and acknowledged, unplaced, when the link returns.
   This needs no verdict at all, only a lost link.
4. Which node dials decides whether (1) lasts a second or the whole verdict: the `Dead`
   arm of the link manager aborts *this node's* dialer, so if the node that is wrong
   dials, nothing redials until its own `Alive` event.

Two unit tests in `hub/forwarding.rs` pin (1) and (2) at the hub
(`a_publish_for_a_peer_declared_dead_owes_it_nothing_where_a_link_down_peer_is_owed`,
`a_forward_unanswered_when_its_target_is_declared_dead_is_acked_when_the_grace_runs_out`).

## 2. What the broker promises today

| Where | What it says |
|---|---|
| `docs/delivery/0042-…`, T9 | "Acked means durable, cluster-wide … The cross-node QoS 1 forward is acked end-to-end (⑤)". |
| `cluster_stress.rs` (the oracle) | "Every ack is a **hard obligation** — acked means durable, cluster-wide (0042-T9)". "**Acked durability**: every acked `QoS` 1 payload reaches its subscriber — live, or replayed on resume after the takeover (duplicates are legal; loss is the violation)". "Under an active partition a gated ack HOLDS (the mesh-whole rule …): an alive-but-unreachable peer may hold interest this node cannot see, so "nobody is owed this" is only concluded on a whole mesh". Its subscribers are *persistent*; its faults are a kill, a restart, link flaps under SWIM's threshold, disk faults and brownout — **not a wrong verdict about a live node**. |
| ADR 0042 §1 | "**Acked durability:** a message acknowledged to a QoS ≥ 1 publisher … survives any single-fault schedule the plane is specified to tolerate — owner crash, takeover, follower loss within quorum, full-cluster restart." |
| ADR 0083 | "A **QoS ≥ 1 acknowledgement is released only for a message the broker owns** (ADR 0018, ADR 0042 T9)". |
| ADR 0005 (amendment) | "An unbounded honest refusal beats a bounded lie." |
| `hub/mod.rs`, `peer_disconnected` | "a link-down peer is not a dead peer, and its subscribers are still owed matching publishes" — and names the alternative as a defect: "found no interest anywhere and acked a trivially-empty fan-out". |
| `cluster.rs` (module doc) | "**`Suspect`** — no action; routing continues until failure is confirmed, so a transiently slow node loses nothing. **`Dead`** — stop the dialer and tell the hub to drop the peer's routing state." |
| ADR 0016 | "A node *falsely* declared `Dead` is tombstoned for `DEAD_TTL` too; §3 makes that rare but not impossible". Nothing about what it does to delivery. |
| ADR 0001 | "`QoS` > 0, clean session — [durable append:] no — nothing to resume into". |
| ADR 0029 | Non-durable mode is "RAM-only, so a correlated restart of a quorum loses acknowledged messages". |
| GUIDE, CLIENT-GUIDE | "Durable sessions: quorum-replicated **by default**; acked QoS 1/2 survives node loss". "An acked QoS 1/2 message survives the loss of the node that accepted it. A clean session is in-memory and cheaper." |
| README | "733,316,488 messages ledgered, none lost". "Resize: … zero acked loss, verified under SIGKILL + partition". "Partition: CP: minority serves committed state, retained writes queue until heal". |
| ADR 0015 | "Each node keeps the latest [shared-group] snapshot per peer; a dead/closed link drops it." |
| ADR 0014 §3, ADR 0037 | Retained: a best-effort broadcast back-filled by a digest at link-up; durable, a commit through the owner, and "retained writes **queue until heal**" on the quorum-less side. |
| RULES.md, ADR 0083 §4 | "Every derived message at QoS ≥ 1 gets its own acknowledgement gate, and the **PUBACK waits for all of them**: when it is released, each derived message is stored wherever it was owed … or has failed and been counted." |
| ADR 0082 §3 | Peer QoS 0 is shed past the credit and counted; "Remote QoS ≥ 1 is not charged. The origin's pending-publish table already bounds how many of these exist". |
| ADR 0057 (Proposed) | Exactly-once across a broker *crash*. Nothing about membership. |
| THREAT-MODEL, OPERATIONS, TROUBLESHOOTING | Silent on delivery under a wrong membership verdict. |

Per subscriber kind, for a publish that enters at A:

| Subscriber owed the publish | Promised while B is **unreachable from A** | Promised when B is **truly dead** |
|---|---|---|
| (a) clean session connected to B | Until SWIM's verdict the ack is held (mesh-whole rule; a lost link keeps B's interest). After the verdict: **silent.** | Nothing is owed (the session died with B). Stated for durability (ADR 0001), not for routing. |
| (b) persistent session on B, non-durable mode | As (a). | The session is lost with B; stated (ADR 0029). |
| (c) persistent session B's lease group owns, durable mode | "Acked means durable, cluster-wide"; "a gated ack HOLDS" under partition. A wrong verdict is neither in ADR 0042's list of tolerated faults nor excluded. | "Acked QoS 1/2 survives node loss": the successor serves the replicated log. |
| (d) `$share`, members on B only | Silent (ADR 0015: a dead or closed link drops B's members, so the group has none). | Silent; by the same reading nothing is owed. |
| (e) `$share`, members on B and elsewhere | Another member is selected (0041-T12). | The same. |
| (f) retained | Non-durable: best effort, back-filled at link-up. Durable: through the owner; a quorum-less side queues until heal. | In the surviving nodes' stores. |
| (g) what a rule republishes | As the subscriber kind it is owed to: "stored wherever it was owed … or has failed and been counted". | The same. |

## 3. What actually happens

`crates/mqttd/tests/false_dead_delivery.rs`: three brokers wired as `main` wires them (the
placement-aware hub, cluster-configured; real SWIM; the real link manager; metrics; in
durable mode the lease group and the replicated store). A is told on its own membership
event channel that B is `Dead` — the event its SWIM driver raises — and nothing else is
touched. Each flow has its own MQTT 5 publisher (a reason code would be seen) and
publishes twice: **first** at once, inside A's routing-settle window; **second** when the
first has been answered. Then A is told B is `Alive`.

| Flow (QoS 1 unless said) | Plain, **A dials** | Plain, **B dials** | Durable, A dials, A a follower | Durable, A dials, A the lease leader | Durable, B dials, A the leader |
|---|---|---|---|---|---|
| (a) clean session on B | **acked, lost** ×2 (first after 7.2 s, second at once) | delivered (first after 1.2 s) | **acked, lost** ×2 | **acked, lost** ×2 (first after 10.3 s) | delivered |
| (a) at QoS 2 | **PUBCOMP, lost** ×2 | delivered | first: connection closed, or lost; second **lost** | the same | first: connection closed (not delivered); second delivered |
| (b)/(c) persistent, connected | **acked, lost** ×2 | delivered | **acked, lost** ×2 | **a race**: lost (5 of 7 runs), or stored by the lease's new owner and delivered after the heal | delivered (a duplicate is possible: the client is moved) |
| (b)/(c) persistent, offline | **acked, lost** ×2 (never queued) | queued, delivered on resume | **acked, lost** ×2 | the same race | delivered on resume |
| (d) `$share`, member on B only | **acked, lost** ×2 | first **acked, lost**; second delivered | **acked, lost** ×2 | **acked, lost** ×2 | first **acked, lost**; second delivered |
| (e) `$share`, members on B and C | delivered (C's member) | delivered | delivered | delivered | delivered |
| (f) retained, published on A | acked; **absent on B until the heal**, then back-filled | on B at once | on B at once (through the owner) | on B at once | on B at once |
| (g) rule republish, wanted on B | **acked, lost** ×2; the action counted `ok` | delivered | **acked, lost** ×2 | **acked, lost** ×2 | delivered |
| C publishes for B's clean subscriber | delivered | delivered | delivered | delivered | delivered |
| **B** publishes for A's clean subscriber | **held**: no PUBACK in 15 s; delivered and acked at the heal | delivered | held, delivered | held, delivered | delivered |
| **B** publishes for a `$share` group on A only | **held, then acked at the heal and lost** ×2 | first **acked, lost**; second delivered | held, then **lost** ×2 | held, then **lost** ×2 | first **acked, lost**; second delivered |

Read with it:

- **Which side dials decides everything** (gap 4). When B dials, the link is back after
  `REDIAL_DELAY` (500 ms), the accept path asks membership nothing, both sides announce
  their interest again, and the settle pass re-routes what it was holding.
- **The settle window is the only protection there is, and it is about seven seconds.** A
  verdict withdrawn after 2 s loses nothing but the `$share` rows (first publish acked
  after 2.3 s, delivered); withdrawn just after the window closed, the first publish is
  lost. A false verdict normally stands for 30 s.
- **Nothing lost is ever re-delivered**, and **the publisher is told nothing**: every lost
  publish got reason code `0x00`.
- **The receiver side answers.** A holds B dead; when B's link is there (B dials), A
  applies B's acknowledged forwards and answers them — the accept path and the verdict
  path consult the link, not membership. When it is not, B holds.
- **The last row needs no verdict** (gap 3): B only lost a link.
- **Durable mode does not help unless the node that is wrong leads the lease group — and
  then it hurts as well.** A follower's false verdict moves no lease, so the durable plane
  never hears of the publish. The leader's false verdict *reassigns B's groups*: the
  session's committed owner becomes C while B, serving its connected client, still
  believes it owns it. If C materialises the inherited session before A's window closes,
  A's held publishes are re-routed to C and stored (delivered after the heal); otherwise
  they are lost. Either way, when ownership moves back, publishes toward that session go
  unacknowledged for 7–11 s (17–31 of them at four a second in these runs).
- In these tests only A was told. In a real cluster the `Dead` claim is gossiped and
  adopted by every node that has not seen B's refutation, so several nodes can be A.

**Can an operator see it?** Not as a loss. Between the verdict and the heal, on A:

| Signal | Moves? |
|---|---|
| `mqttd_publish_dropped_total{reason=…}` | **No**, for any reason. (`no-subscriber` is in the metric's help text and is emitted nowhere in the broker; `no-shared-member` is counted only for a group that *exists* with no reachable member, and here the group is gone.) |
| `mqttd_publish_forwarded_total` | Does not move for the lost publishes — an absence. |
| `mqttd_rule_actions_total{result="ok"}` | Moves: the lost republishes are counted as successes. |
| `mqttd_members{state="dead"}` | 1. The verdict is visible; that it is false is not. No shipped alert reads it. |
| `mqttd_routing_unsettled{reason="takeover"}`, `mqttd_pending_publishes_awaiting_settle` | Up for the settle window. |
| Log, at WARN | "membership: peer DEAD; dropping link and routing state", later "peer RECOVERED to alive". (Since 0087-T2 the first line reads "dropping its link and holding it as unreachable".) |

A rule on `$events/message/dropped` would be raised on A with `no_subscribers` for each
(`hub/events.rs::note_no_subscribers`); that is from reading the code, not from a test.

## 4. Violation, undocumented, or accepted

| Row | False verdict (the path works) | Real partition (B alive, unreachable from A) |
|---|---|---|
| (a) clean session on B | **Undocumented loss.** No document promises a clean session delivery across a membership change; none says an acknowledged publish may be discarded while its subscriber is connected, and `peer_disconnected`'s comment calls the same outcome a defect. | Nothing can be delivered. Acknowledging once SWIM has given its verdict is undocumented; holding until then is documented and kept. |
| (b) persistent, non-durable | **Undocumented loss.** ADR 0029 accepts losing a RAM-only session *with its node*; B did not die. | As (a). |
| (c) persistent, durable | **Violation.** "Acked means durable, cluster-wide"; "an acknowledgement is released only for a message the broker owns". The message was acknowledged and is in no log. | **Violation when the node cut off from B is a follower** (no lease moves, nothing is stored). When it leads, the lease moves and the successor stores — the documented path. |
| (d) `$share`, B only — and B's publishes for a group on A only | **Undocumented loss**, in both link orientations, and for the second form after a mere link flap. | Undocumented. |
| (e) `$share`, B and elsewhere | **Documented and correct**: re-selection. | The same. |
| (f) retained | **Documented and accepted**: late on B in non-durable mode, back-filled at link-up. | Documented (queue until heal). |
| (g) rule republish | **Violation** of RULES.md's sentence: the derived message was neither stored where owed nor counted as failed; it was counted `ok`. | As the subscriber kind it is owed to. |
| B's publishes toward A's ordinary subscribers | **Correct** (held, then delivered). | Correct. |
| The lease moving on a false verdict | Not a loss; **an undocumented availability cost** of a false verdict at the leader. | The documented takeover. |

## 5. Decision: the design

**One rule.** *An obligation toward a peer is created whenever a QoS ≥ 1 publish matches
anything that peer has announced, and it is discharged only by evidence from the node that
owns the subscriber: that node's verdict; or, for a subscriber the lease plane owns, the
verdict of the group's committed owner; or the peer's own statement that it no longer has
the subscriber; or confirmation that the peer is gone. This node's belief about the peer —
a lost link, a SWIM verdict — creates no obligation and discharges none.*

The acknowledged forward of §1 is kept exactly as it is. What changes is what feeds it and
what may end it.

### D1 — A peer under a `Dead` verdict stays in the routing tables, as unreachable

`peer_dead` stops deleting. It drops the link and marks the peer **unreachable (dead
verdict)**; the peer's `interest`, its `$share` membership, its negotiated protocol and the
forward window for it are kept. `peer_disconnected` does the same for `$share` membership,
which it drops today (gap 3). Consequences, all from code that already exists:

- A QoS ≥ 1 publish that matches the peer's interest is registered by `forward_to_peers`
  as an obligation, exactly as for a link-down peer today: recorded, not sent, the
  publisher's acknowledgement held; the sweep sends it when the link is back.
- Obligations in flight at the verdict are **kept**, not discarded. The re-route to a
  peer that newly announces the interest stays, as an addition (D2).
- `$share`: the selector prefers a member on a reachable node (so (e) keeps working
  without a pause); only when every member is on an unreachable node is the publish
  registered as a `Shared` obligation toward one of them and held.
- QoS 0 for an unreachable peer is not forwarded, as today, and is now counted (D9).

**As built (0087-T2).** `peer_dead` drops the link and erases nothing; the hub holds the
peer as *unreachable* (`VerdictHold`) with its interest, `$share` members, negotiated
protocol, forward window and every obligation toward it. `peer_disconnected` keeps
`$share` membership as it kept interest.

- *What ends a hold, until D2 exists.* Confirmation that a peer is gone is not built
  (T3), so the hold is bounded by what the verdict already cost: **8 sweep ticks** (8 s,
  `REROUTE_GRACE_TICKS`) with no link, counted from the verdict, or from the loss of a
  link the peer had under the verdict. Then the peer's state is erased and what it was
  still owed is resolved as `peer_dead` resolved it at the verdict before: the
  obligation discharged and its publisher acknowledged with no answer from anyone. (A
  `$share` delivery whose group has nobody left is acknowledged the same way, as D2's
  table has it. Erasing at the verdict withheld one that was in flight at that instant
  and acknowledged one made a moment later; held together, they are one case — and
  withholding every publish made to such a group during the hold would close each of
  those publishers' connections at once.) A forward
  in flight at the verdict is answered on the same sweep it was answered on before, and
  a publish that arrives during the hold with it — so a node that really died holds no
  publisher longer than it did. A link that returns ends the hold: from then on only
  the peer's answer discharges what it is owed. T3 replaces the countdown and that
  resolution with D2's; until it does, a peer that is alive and out of reach for longer
  than the hold — a real partition — is still acknowledged for, undelivered, after it.
  *(0087-T3 did, by mode: without a durable plane the countdown is gone and a hold ends
  at confirmation; with one it ends at the earlier of the two until T5. See D2 "As
  built" and the amendment of 2026-10-14 below.)*
  The 8 ticks are counted *without a link since the peer last had one*, not since the
  verdict: a peer held dead whose link keeps forming and dropping before it answers is
  alive, and is held for as long as it does that, with the pending table as the bound
  on its publishers. A verdict withdrawn while the peer still has no link ends the
  count too — the peer is then a member whose link is down, held until the link returns
  or a new verdict falls (today's rule for a lost link, now reachable from a verdict).
- *The successor.* A peer that newly announces matching interest is sent the publish as
  a re-route, and that forward stands in for what the unreachable peer was owed — today's
  discharge, kept so that a real owner death costs the failover pause and not the hold.
  The match is on the topic, not on the subscriber: the hub cannot tell the unreachable
  peer's session, moved to a new owner, from any other subscription that happens to
  match (D8). So a subscriber on a peer falsely held dead still loses a publish when any
  newly matching interest appears before the peer's link is back — on another node (a
  monitor on `#` reconnecting there). On this one, only a session that existed before
  the publish counts: one the takeover scan inherits, or one its client resumes here
  (`session_present = 1`), which the settle pass delivers to and discharges on. A
  session created here after the publish — clean, or new and persistent — is not
  delivered to and discharges nothing (#1011, amendment of 2026-10-14). The window is
  the half second the redial takes. T5. *(0087-T2b: only with a durable plane. Without
  one — `MQTTD_DURABLE=0` — no session moves between nodes, so nothing is discharged:
  a newcomer on another node is sent the publish as a re-route and the unreachable peer
  stays owed it. A newcomer on THIS node is not sent it: a session cannot move here in
  plain mode, so a client of the dead peer reconnecting with `clean_session=0` is
  answered `session_present = 0` — its session is new — and is owed nothing published
  before it (#1011). Two things follow, both stated here rather than hidden. After a
  REAL peer death in plain mode, a publish whose subscriber has reconnected through a
  third node is delivered to it there at once, and one whose subscriber reconnected to
  the origin is not delivered to it at all; either way its publisher's acknowledgement
  waits out the dead peer's hold — up to 8 ticks — where the newcomer's answer used to
  release it. And a peer that was only falsely held dead and
  still keeps a persistent session under that client id gets its copy too, queued for
  that session: the client then has two sessions on two nodes, each with the message,
  and sees it again if it reconnects to the first node with `clean_session=0`. That is
  how plain mode already behaves with every link up — a session is per node there, both
  nodes announce the filter, and every publish is queued on both — so it is not new;
  what is new is that the falsely-dead window no longer happens to skip it.)*
- *`$share`.* A member behind a lost link or on a peer under a verdict stays in its
  group, marked not reachable: the selector takes any member that can receive now, then a
  local persistent member, then a remote member on a node with a link, and one of these
  only when the group has no other — and then the publish is owed to it and held. A
  delivery in flight at a verdict re-selects at once when the group has a member that
  can take it now — on this node, or on a node with a link — at any later tick of the
  hold at which one has appeared (the group's consumers reconnecting elsewhere), and
  stays owed until then (it was withheld from the publisher before). It does not move
  to a member on another node that cannot be reached either: the member it left is not
  tried again, so that move could strand it with a peer that never returns. The same
  holds for every re-selection — a refusal with only unreachable members left is
  answered to the publisher, as it was when a lost link removed them from the group —
  and for the drain's fallback, which hands a message to a member only over a link. An
  unreachable member is where a publish is first placed, never where one is moved. Two
  things the sentence "all from code that already exists" above did not
  cover: a `$share` delivery to a member with no link was *not* an obligation — the
  frame is chosen by the link's negotiated protocol, which read as the oldest for a peer
  with no link, i.e. fire-and-forget, dropped, the publisher acknowledged — so the hub
  now answers with the protocol the peer's last link negotiated; and a delivery owed no
  answer (QoS 0, a Will, an event-derived message) to a group with no reachable member
  is counted `publish_dropped{reason="no-shared-member"}`.
- *When a held forward goes out.* The sweep retransmits only a forward that is overdue,
  so one recorded less than a tick before the link returned would wait a further tick.
  What a peer is owed is therefore sent when its first interest snapshot arrives on the
  new link, the first thing the peer says there. *(0087-T2 made that a trigger only, and
  a forward registered between the link's return and the snapshot was sent at once,
  ahead of everything held. Since 0087-T2b it is a gate as well: see below.)*
- *A draining node.* A publish the hub gated itself during the drain has nobody to retry
  it and a deadline: its `$share` delivery does not wait for an unreachable member and
  takes its fallback at the verdict, as before — and, since 0087-T2b, at the next tick
  when the member's node has merely lost its link. With no member it can be handed to,
  it is dropped and counted `publish_dropped{reason="no-shared-member"}` (it left no
  trace before).

**As built (0087-T2b)** — what an independent read-through of 0087-T2 found still open
(issue #973), closed without a new frame.

- *A `$share` delivery is acknowledged only when a current member took it.* Three
  things, because either end can be the one that knows:
  - **The receiver says so.** A node asked to deliver to a named member that is not on
    it — not connected, and no session of that name to queue for — used to answer
    `Stored`. It answers `Refused` with code 3 ("the named member is gone": nothing was
    stored). That includes the likelier way for a consumer to be gone on a busy node:
    its connection has ended and its `Detach` is still queued, so the hub lists it as
    online; the send finds the channel closed, and for a clean session that is nobody
    having taken the message (a persistent session in that state has it in its queue,
    and the answer is `Stored`). While it cannot yet say who is on it it answers `Failed` instead, as an
    ordinary forward that matched nobody is answered then: a session about to be
    materialised looks the same as one that is gone. That is narrower than "routing
    unsettled": its own view is not authoritative yet (no complete boot scan over a
    whole mesh, and the ten-tick backstop has not fired — so a node that restarts
    while a peer is out of reach says `Failed` for up to ten ticks), or — with a
    durable plane only — a takeover window is open or a scan is in flight. A peer it cannot reach says
    nothing about who is on *this* node, so a partial outage does not turn every
    member that left into a withheld acknowledgement.
    The test is of the SESSION, not of the subscription: a member that unsubscribed
    from the group and is still connected, or keeps a persistent session, in the
    instant the delivery arrives is handed it and the answer is `Stored` — the
    selection was made while it was a member, and a broker may complete a delivery
    it had started when an UNSUBSCRIBE arrives [MQTT-3.10.4-3]. Checking group
    membership per delivery would put a lookup on every `$share` message a node
    receives for that instant; the origin's check below covers an unsubscribe made
    during an outage.
  - **The origin does not ask before it knows.** A `$share` delivery is not sent on a
    link until the peer's membership snapshot has arrived on it (the frame after its
    interest snapshot, in every build). At the first one, each delivery held for a
    member the snapshot no longer lists is placed again — except one that was already
    written to a link (in flight when the old link went), when the peer can answer
    for it: the member may have taken it before leaving, so a proto ≥ 13 peer is
    sent it again and answers a repeat from its window or "gone"; for a proto-12
    peer it is placed again all the same, a possible duplicate over a certain loss;
    then deliveries held for
    members on *other* unreachable nodes may move to this peer's; then what is owed
    goes out, oldest first. Unlike an ordinary forward, a `$share` delivery is never
    sent to a peer that stays silent, however long: a peer that has not sent its
    snapshot cannot yet say who is on it and could only answer `Failed`, withholding
    an acknowledgement the snapshot would have let the origin place again; every
    build sends it within ten ticks of starting. And a snapshot is taken as a link's
    first only if it arrived ON that link: the snapshot commands carry the link they
    came in on, and one left over from a link the peer has since replaced is dropped
    (it could name a consumer that has left). This is what covers a v1.1.0 peer, which answers `Stored`
    for anyone.
  - **Where a delivery goes when its member is gone.** As a first placement would: to a
    member that can take it now, else to one on a node that is out of reach, where it
    is owed and held; a group with nobody left ends as a publish nobody subscribes to —
    acknowledged (at once on a settled view; else after the last look every discharged
    obligation gets, which holds while the mesh is not whole). If the only members left
    are ones this publish was already offered to and that refused it, nothing can be
    claimed and the acknowledgement is withheld. The rule "an unreachable member is
    where a publish is first placed, never where one is moved" stands for a member
    that is still there (a refusal, a lost link); a member that is *gone* is not
    somewhere the delivery could return to.
- *A delivery follows its consumer.* The per-tick re-selection ran only for a node held
  dead, so after a lost link with no verdict a delivery stayed pinned to the node its
  consumer had left. It now runs for every node without a link, with one distinction:
  from a node held dead every delivery moves, as before (at least once: the member may
  have been handed it); from a node that merely lost its link only a delivery that was
  **never written to a link** moves — one recorded during the outage, which nobody can
  have received, so the move cannot duplicate it. One that was in flight when the link
  went stays that node's to answer (a repeat from its window, or "that member is
  gone"), which keeps a link flap from turning into a duplicate at QoS 2.
- *A hold that runs out discharges nothing a kept member is owed.* At `erase_peer` the
  erased node's members are gone, and each `$share` delivery owed to one of them is
  placed among the members that remain — one on another node that is itself only out
  of reach included, where it is held under *that* node's hold or lost link. Erasing
  used to discharge it: with members on b and c, both out of reach, "b expires, c
  returns" acknowledged the publisher and never offered c's member the message.
- *Publish order across a heal.* A forward is recorded and **not sent** to a linked peer
  that has not announced on that link — its interest snapshot for an ordinary forward,
  its membership snapshot for a `$share` delivery — and at the announcement everything
  of that kind owed to the peer is sent in the order the publishes were accepted (the
  pending table is ordered by publish id). That flush includes what the origin learns
  it owes only then: a publish that matched nobody when it was made and is kept for
  the settle pass — the peer's subscriber subscribed during the outage, or the peer's
  interest had been erased when its hold ran out — is re-routed to the peer at its
  announcement, before the link opens, where the settle pass did it up to a tick
  later and behind everything published in between. A linked peer that stays silent
  is still sent its ordinary forwards, as the sweep always did — once the LINK is a
  sweep interval old (what was held across an outage is overdue the moment the link
  forms), all of them, oldest first, once; the link is then open, and later forwards
  are sent as they are registered. (If a peer announces only after that, what is
  re-routed to it then goes out behind what was already sent: the one case, a peer
  silent for over a second on a new link, where the order below is not kept for
  interest it had not announced before.) *(Open: #1014. A re-route matches a peer's interest by
  topic, not by when the subscriber came into being, so a publish held for the settle
  pass and re-routed to a peer is handed to a subscriber created there after it; the
  local re-delivery stopped doing that (#1011, and for a persistent session born after
  the publish #1014, amendment of 2026-12-14), the re-route still does.)* **The guarantee:** the QoS 1 and QoS 2 messages one node forwards
  to another are applied on the receiving node in the order the origin accepted them —
  in the steady state as before (one ordered link, each forward sent as it is
  registered) and now across a lost link or a false verdict between the two as well.
  The receiving node hands a session its messages in the order it applied them (one
  lane per session, issue #242), so for a subscriber on another node than the
  publisher: **one publisher connection's QoS 1 and QoS 2 messages arrive in the order
  they were published.** That is [MQTT-4.6.0-6] (order per topic, for a non-shared
  subscription) and a little more: the order is across topics and across QoS 1 and 2,
  because it is the order of one stream of forwards. Outside it: messages of
  publishers on *different* nodes have no mutual order; QoS 0 is not held for a node
  out of reach and not ordered against QoS 1/2 (a QoS 0 publish made in the instant a
  link returns can arrive before older held ones — the specification orders per QoS);
  a publish the publisher retries; a session that moves to another node (the
  takeover's replay and re-route are at-least-once and unordered against live
  traffic); and a `$share` delivery that is re-selected — the specification leaves
  shared subscriptions unordered, and what holds here is that the deliveries to one
  member arrive in publish order as long as none of them had to move.
- *What it costs the steady state.* `register_forward` did two peer-map lookups and
  built the frame whether or not there was a link to send it on; it does one lookup,
  reads one flag on the peer it found, and builds the frame only when it is sent. The
  per-tick `$share` pass returns before it touches the pending table unless some node
  that announced a group has no link. Nothing was added to the pending entry or the
  obligation (the "was it ever sent" bit sits in padding the variants already had).
- *Mixed versions.* See D7.
- *Measured* (`false_dead_delivery.rs`): with T4, every flow's first publish is
  acknowledged 0.50 s after the verdict and delivered — one redial delay and a
  handshake — the `$share` flows included, in both orientations, plain and durable. With
  the link alone cut and no verdict, every publish is held until the link is back (1.2 s
  in the test) and then delivered; before, the two `$share` flows were acknowledged at
  the link's return and lost.

### D2 — When a peer is confirmed gone, and how what was held is resolved

A held obligation ends in one of four ways.

1. **The peer answers.** Its link returns — the node that is wrong keeps dialing (D5) —
   and the sweep retransmits under the same seq; the verdict is the answer. A peer that
   has no subscriber any more says `Stored` with nothing matched, which discharges the
   obligation truthfully. This is the whole of the false-verdict case and of a healed
   partition.
2. **The lease plane's owner answers**, for interest the peer declared *durable* (D8). A
   durable session is owed to whoever the committed owner is; when a takeover moves it,
   the new owner announces the interest, the publish is re-routed to it (the existing
   path, with the proto-12 re-route flag so a session that already holds the message is
   skipped), and its `Reached` discharges the dead peer's obligation *for that durable
   interest*. This keeps a real owner death at today's failover pause.
3. **The peer says it no longer has the subscriber**: its first interest snapshot on a
   new link does not match the topic (a peer does not announce before its view is
   authoritative — 0043-P4), or it leaves gracefully (it announces its own `Dead`,
   ADR 0019, after handing its sessions on).
4. **The peer is confirmed gone**: the tombstone is pruned with the parting greeting of
   #971 unanswered and no link — `dead_ttl` (30 s) after the verdict — or a **new
   generation** of the same node id has joined (the old process is gone by definition).
   Membership raises this as its own event (SWIM is silent at a prune today).

At confirmation, what the dead peer still owed is resolved by kind:

| Kind | At confirmation |
|---|---|
| clean session on the dead node | The session is gone with its node: there is no subscriber. The publisher is acknowledged; the publish is counted as resolved-undeliverable (D9), not silently. |
| persistent session, non-durable mode | The session lived only on that node (ADR 0029). The same: acknowledged, counted. If the node returns with its disk, messages published in between are not in its queue — the documented limit of non-durable mode, stated in the client guide. *(Open: O4.)* |
| durable session | Already discharged by its committed owner's verdict (2). If no owner has answered — no quorum — the acknowledgement stays held: that is the durable plane's own rule (a write without a quorum is not acknowledged). |
| `$share`, another member reachable | Re-selected at the verdict, as today. |
| `$share`, no member left | Acknowledged, counted (today this is a withheld acknowledgement for an in-flight one and an immediate acknowledgement for a later one). |
| retained | Unchanged. |
| rule republish | As the kind it is owed to; `mqttd_rule_actions_total` counts `ok` only when the derived message's gate was answered by evidence, `failed` when it was resolved undeliverable. |

**As built (0087-T3, 2026-10-14), scoped by mode** — O1 and O4 as decided (§6), and the
cut recorded in the amendment of 2026-10-14 below.

- *Confirmation is a membership event.* SWIM raises `Action::Gone` (`swim.rs`) in the
  two cases of (4): when a `Dead` member's tombstone is pruned and the parting greeting
  sent with the prune has gone unanswered for one ack timeout (250 ms) — a live member
  answers it with a `Sync`, is re-admitted, and nothing is raised; at once when no
  greeting is sent — and when a new generation of the id joins, before the
  `StateChange` that reports the new life (a pruned life whose greeting is still
  pending is confirmed by the new one, once). The driver passes it on as a
  `MembershipEvent` with `gone` set. The link manager (`cluster.rs`) hands it to the
  hub as `HubCommand::PeerGone` **only while a verdict stands** there — a restart
  nobody had noticed ends nothing the hub holds — and tells the dialer, which then
  dials no more (`DialStanding::Gone`); a link it is serving is served to its end, and
  the next `Alive` sets it dialing again. That replaces D5's 60 s dial window.
- *"And no link".* If the peer has a link when the confirmation lands, the link answers
  for it and nothing is resolved yet; the hub marks it confirmed gone
  (`VerdictHold::GoneLinked`). Its dialer has stopped and no second confirmation comes,
  so if that link then ends before membership holds the peer alive again, what it is
  owed is resolved at once, as at a confirmation with no link. An `Alive` after the
  confirmation — told to the hub by the link manager — clears the mark: the peer is a
  member, and a later lost link is a member's. (From the review of PR #1021: without
  the mark, a stale link outliving the confirmation left the peer's interest held
  under the lost-link policy with nothing to end it.)
- *What bounds a link to a node confirmed gone: the hold's own countdown, in both
  modes.* Nothing else ends a half-open peer link in a bounded time. The peer link
  has no keepalive frame, no read deadline and no TCP keepalive on the socket
  (checked in `peer.rs` and `mqtt-cluster`'s `peer.rs` on the tree of this change).
  A host that has restarted answers the next write with a reset, so a link to a
  restarted node ends at the next frame sent on it; a host that is gone without one
  leaves writes to be retransmitted until the kernel gives up (on Linux's defaults,
  about fifteen minutes). In plain mode an idle link is not written to at all, so
  nothing ends it; in durable mode the lease group's heartbeats write every 500 ms,
  which bounds it by that retransmission timeout and no better. So the
  `GoneLinked` mark counts `REROUTE_GRACE_TICKS` (8) sweep ticks: a live peer's
  `Alive` — its answer to the parting greeting, or its new life — arrives well
  inside them; when they pass with the link still up and no `Alive`, the hub drops
  the link and resolves the node, `peer-gone`. A link to a node confirmed gone thus
  holds its publishers no more than 8 s past the confirmation.
- *The resolution* (`erase_peer`): an ordinary forward still owed to the peer — a clean
  session; a persistent one in non-durable mode (O4) — is discharged and its publisher
  acknowledged on the next sweep tick (one last look for a successor), and counted
  `mqttd_publish_resolved_undeliverable_total{reason="peer-gone"}`; a `$share` delivery
  is placed with a member that is left, and one whose group has nobody left is
  acknowledged and counted `reason="no-shared-member"`. The forward window for the
  peer goes with it (D4). The hub logs one WARN line per hold that ends this way, with
  the counts.
- *Plain mode (`MQTTD_DURABLE=0`).* No countdown: a hold ends when the peer answers,
  the verdict is withdrawn, or the peer is confirmed gone. The bound is `dead_ttl` after
  SWIM's verdict, plus SWIM's own tick at the prune, the 250 ms the greeting is given,
  and the sweep tick the answer waits for — not "`dead_ttl` plus a sweep tick" exactly,
  as the plan row put it: the greeting's quarter second is O1's "unanswered".
- *Durable mode.* The hold ends at the earlier of confirmation and the eight-tick
  countdown of 0087-T2, and what the countdown ends is counted
  `reason="hold-expired"`. Until D8 (T5) a publish made after a durable session's
  takeover is owed to the dead node and to the new owner alike, and the re-route
  discharge of (2) does not see it (the new owner is not a re-route candidate for a
  publish it was sent anyway), so holding to confirmation would make every durable
  failover a `dead_ttl` pause for those publishers. Measured in the episode: a
  publish made at the leader's verdict for an offline durable session of the dead
  owner was stored by the new owner and acknowledged 4.0 s after the verdict.
- *Not built:* the rule-republish row — `mqttd_rule_actions_total` still counts at the
  action, not at the derived message's resolution. A derived message resolved
  undeliverable is counted in `resolved_undeliverable` like any other publish.

### D3 — Bounds, and what the publisher experiences

- **Where held publishes live:** the pending-publish table — 65,536 entries and 64 MiB
  per node, existing. No new queue. A per-peer count of held obligations is exported (D9).
- **At the bound:** the oldest entry is evicted and its acknowledgement withheld, as
  today (`pending-cap`); its publisher's connection is closed and the client retries with
  DUP. For a v5 publisher whose message is stored nowhere the broker could instead answer
  `0x97`, as it does for a brownout. *(Open: O3.)*
- **Per connection:** PUBACKs are written in publish order (ADR 0075), so one held
  publish holds every later acknowledgement on that connection, and the connection stops
  reading at 256 parked acknowledgements. A publisher that sends to an unreachable node's
  subscribers stalls as a whole; one that does not is untouched. ADR 0082's ingress credit
  is released at dispatch and is not consumed by a held publish.
- **How long, when the peer really is dead:** until D2 resolves it — for durable interest
  the failover pause (seconds, as today); for everything else `dead_ttl` (30 s) plus a
  sweep tick, where today it is the 8 s settle window. That is the price of the rule:
  after a real node death, publishers to that node's clean-session subscribers wait up
  to 30 s for an acknowledgement that today arrives after 8 s. At 40,000 msg/s with a
  fraction *f* owed to the dead node the table fills in 1.6 s / *f* — 10–33 s at the
  5–16 % cross-node share the README reports — so at the top of the clean-session range
  a node death can reach the bound before confirmation.
- **What MQTT shows:** a withheld PUBACK/PUBREC. The client keeps its keepalive (PINGREQ
  is answered), retransmits with DUP only after a reconnect (a duplicate, legal at QoS 1),
  and sees a reason code only at the bound, if O3 says so.

### D4 — QoS 2

The publisher's PUBREC is the gated answer; it is held like a PUBACK. Exactly-once across
the hold rests on the receiver recognising a retransmitted forward, so the forward window
for a peer under a verdict is **kept** until the peer is confirmed gone (today `peer_dead`
drops it, and a forward retransmitted across a false verdict is delivered twice with
DUP = 0). *(As built, 0087-T2: kept for as long as the peer's routing state is — the
hold of D1 — and dropped with it; T3 moves that to confirmation.)* A re-route to a durable session's new owner is covered by the origin id of
proto 12. Observed today and unchanged by this design: in durable mode the first QoS 2
publish after the verdict can be answered by closing the connection, because the
publisher's own dedup record has a replica on the node just written off.

### D5 — Both link orientations

The `Dead` arm of the link manager stops aborting this node's dialer: it keeps dialing a
peer under a verdict until the peer is confirmed gone. With D1 a false verdict then heals
on the data path within `REDIAL_DELAY` plus a handshake in either orientation, instead of
lasting the verdict when the wrong node happens to dial. Measured by making only this
change locally and running §3's tests: in all three "A dials" columns every lost row but
(d)'s first publish became delivered, the first publish acknowledged after 1.3 s instead
of 7–10 s. (The change is not part of this record's change.)

A link is admitted by its handshake, not by membership — today's behaviour, made a stated
rule and tested: a node accepts a peer its SWIM view holds `Dead`.

**As built (0087-T4).** `cluster.rs` tells the dialer the peer is held `Dead` instead of
aborting it, and `peer.rs` (`dial_member`) keeps dialing under the verdict:

- *Pace.* Each attempt that serves no link doubles the delay, from the ordinary 500 ms
  to 5 s. An attempt is bounded at each step, verdict or not: 5 s for the TCP connect
  (membership-driven dialers; a connect begun for a member in good standing is the one
  that sits in SYN retransmissions when a verdict lands), then 10 s for the TLS
  handshake and 10 s for the exchange of `Hello`s (every dialer — see below). A connect
  still under way when membership changes its mind about the peer is dropped for a
  fresh one. A peer that is really gone costs at most 15
  connection attempts in its first minute — one socket at a time, nothing queued — and
  then none; the window is looked at when an attempt ends, so the one under way when it
  closes is finished first. A link served under the verdict resets the delay.
- *A deadline on the handshake.* A dialer does one thing at a time, and it is the only
  side that may dial its pair. A peer whose kernel completed the connection and whose
  host then stopped without a reset — hung, or power-cycled — answers nothing, and a
  dialer waiting for its `Hello` without a deadline waits for good: the pair is not
  linked again until the dialing node restarts. While a verdict stopped the dialer, the
  `Alive` that followed started a fresh one and hid this; a dialer that survives the
  verdict is exposed to it, as a static peer's dialer always was. So the TLS handshake
  and the `Hello` exchange of every dialed link have a deadline. An established link
  needs none here: the node writes to it, and a host that has gone or come back
  answers a write with a reset.
- *End.* Confirmation that a peer is gone is not a membership event yet (D2, T3, O1), so
  the dialer bounds itself on what the link manager can see: it stops when the peer has
  been `Dead` with no link for **twice `dead_ttl`** (60 s) — the tombstone has been
  pruned, the parting greeting of #971 sent, and a live peer's answer would have arrived
  as `Alive` — counted from the verdict or from the end of the last link served under
  it; and it is replaced when an `Alive` names the peer at a different routing address,
  the only form in which a new generation reaches the link manager. A dialer whose
  window is spent dials no more but does not end: its task waits for its standing to
  change, and the next `Alive` sets it dialing again. (Ending it left an instant in
  which the link manager, seeing the task still running, handed it the `Alive` it was
  about to miss — a member alive with no dialer.) T3's event replaces the window.
  *(As built, 0087-T3: the window is gone; the dialer stops dialing at
  confirmation, and waits as it did when its window was spent — see D2 "As built".)*
- *What counts as a verdict standing.* The link manager keeps its own set of peers
  held dead, and withdraws the verdict — at the hub and at the dialer — on the first
  `Alive` for a peer in it, whatever came between. SWIM can raise `Suspect` between a
  `Dead` and that `Alive` (a relayed suspicion re-adding a pruned member, or superseding
  the tombstone of one that started a new life), and an `Alive` can arrive without a
  routing address; neither may leave the verdict in place.
- *What the verdict still decides.* Membership says `Dead` once. A peer that is linked
  again under the verdict announces its interest again and is routed to; when *that*
  link goes, no second verdict follows — a node that announced its own departure is
  redialed while it drains and then exits; a node falsely declared dead may die for
  real inside the tombstone's 30 s — and its interest would stay behind with nothing
  to resolve it, holding every matching publish for a node that is not coming back.
  So the hub remembers the verdict until the link manager withdraws it
  (`HubCommand::PeerAlive`, on the `Alive` that follows a `Dead`), and the loss of a
  link to a peer held `Dead` is handled as the verdict is: since 0087-T2, by the hold
  of D1, started again. (The second case exists without this task, in the orientation
  where the evicted node dials; it was found while building it.) T3 replaces the hold
  with a confirmation.
- *What the verdict was protecting.* On the accept side, nothing: `serve_listener` never
  consulted membership, which is why the other orientation already healed in a second.
  What a link requires is unchanged and is all in the handshake — the cluster CA's
  certificate on both ends, the revocation list, the node id the certificate attests, a
  common protocol version, the tie-break. (The peer link carries no cluster id; that is
  checked on gossip, which decides whom a node dials.) On the dial side the verdict did
  one thing: it stopped this node connecting to an address whose holder it believed
  gone. An address can change hands, so a membership-driven dialer now links only the
  node it was aimed at — whoever else answers there is hung up on — where before it
  would have linked whichever cluster member answered. The pin protects the dialing
  node only. The node that answered cannot know why it was dialed: it takes the
  connection for the dialer's link to *it*, registers it in place of the real one, and
  sees the hang-up afterwards, so each attempt at a stale address flaps the link of the
  pair that lives there. The dialer therefore stays away from such an address for 60 s,
  or until the member's standing changes (a verdict lands or is withdrawn; a repeated
  `Alive` at the same address does not end the wait). Refusing before the other node
  registers needs the expected node id in the `Hello` — a wire change, for D8's
  protocol step.
- *Measured* (`false_dead_delivery.rs`, three nodes, loopback): in all three "A dials"
  columns of §3 the first publish is acknowledged after 0.76 s and delivered, and the
  two orientations assert the same rows. Left for D1: `$share` with members on B only,
  first publish, in both directions.

### D6 — The receiver side

B holds A dead; A forwards to B. With a link, B applies the forward and answers it today
(observed, §3), because neither the accept path nor `answer_forward` consults
membership; that stays. Without one, A holds (D1). Two things change on the receiver:
the forward window is kept (D4), and a forward that matches nothing while the receiver's
own view is unsettled keeps being answered `Failed` (withheld at the origin) — the
existing receiver-side twin of the settle gate, which is conservative and correct.

### D7 — Mixed versions and the rolling upgrade from v1.1.0

D1–D6 need **no new frame**: every frame involved exists at proto 12, which v1.1.0
speaks. The behaviour is local to each node, so the guarantee arrives node by node: a
publish that enters at a v1.1.0 node is treated as today until that node is upgraded; a
v1.1.0 receiver drops its forward window on its own verdict (a duplicate, not a loss).
D8 is the one wire addition, additive at proto 15 with per-link gating; over an older link
the peer's interest is treated as not durable, i.e. held until the peer answers or is
confirmed gone. *(Open: O5 — or today's re-route discharge for such links, during the
upgrade only.)*

**As built (0087-T2b): one refusal code, no frame.** "The named `$share` member is gone"
is code 3 of `ForwardVerdict::Refused`, a field every proto ≥ 7 build decodes; a build
that does not know a code treats it as an answer it cannot read and withholds. v1.1.0
speaks proto 12 and does not know it, so the code is said only on a link that negotiated
13 or more. With a v1.1.0 node in the mesh:

| Origin | Receiver | A `$share` delivery whose member is not on the receiver |
|---|---|---|
| this build | this build | refused with code 3; the origin places it with another member, or acknowledges a group with nobody |
| v1.1.0 | this build | refused with brownout's code (1: "nothing was stored here"), which v1.1.0 already re-selects on. With another member, that is all. With none, the v1.1.0 node refuses its publisher as it would for a brownout: a v5 publisher gets PUBACK/PUBREC `0x97` (Quota exceeded), a v3.1.1 publisher's connection is closed — for a consumer that simply disconnected, on a cluster that is not in a brownout — and the retry finds a group with the new membership. On the v1.1.0 node this is a WARN line per publish ("publish refused; the publisher is told rather than acked", `refusal=brownout`) and no metric: v1.1.0 counts brownout refusals where the refusal is DECIDED (the receiving node), not where it is relayed, and this build counts none for it. Between two v1.1.0 nodes the same publish is acknowledged and lost |
| this build | v1.1.0 | **held across an outage:** never sent before the peer's membership snapshot, and placed again if the member is not in it — the origin's own check. **In flight in the steady state** (the consumer leaves in the milliseconds between the selection and the delivery): v1.1.0 answers `Stored` and the publisher is acknowledged, as between two v1.1.0 nodes. This residual ends when the receiver is upgraded |
| v1.1.0 | v1.1.0 | answered `Stored`: today's behaviour |

A build between proto 13 and this change (never released) reads code 3 as unknown and
withholds — the safe direction. The ordering gate is local to the origin and needs
nothing of the peer: every build has always sent its interest snapshot, then its
membership snapshot, first thing on a link, and again when a boot scan made them
authoritative (within ten ticks at the latest).

**A second code (2026-12-13, issue #1219).** "The named `$share` member's append lane is
full" is code 4 of the same field. The member's node says it before doing anything for
the delivery, and the origin moves the delivery to another member (ADR 0015). v1.3.0
does not know the code and speaks proto 14, which was this build's ceiling too, so the
code needed a number of its own: **proto 15 is a capability marker with no frame**, as 8
and 9 are, and the code is said only on a link that negotiated 15. With a v1.3.0 node
in the mesh:

| Origin | Receiver | A `QoS` ≥ 1 `$share` delivery to a member whose append lane is full |
|---|---|---|
| this build | this build | refused with code 4 and not counted on the receiver. The origin moves it, each member at most once and at most 8 in all. If none takes it the origin withholds the ack and counts `append-backlog-full` once |
| v1.3.0 | this build | as before: rejected at submit, counted on the receiver, answered `Failed`; the origin withholds |
| this build | v1.3.0 | as before: the receiver counts it and answers `Failed`; this origin withholds and counts nothing |
| v1.3.0 | v1.3.0 | as before |

One count per withheld publish in every row. Code 4 has no `PublishRefusal`, like code
3, and is never said to a publisher. An answer kept in the forward window and repeated
over a link that has since negotiated below 15 is said as `Failed`.

### D8 — Interest that says whether the lease plane owns it (proto 15, additive)

*Note (2026-12-13): proto 15 has since been taken as the marker for refusal code 4
(above). D8's frame joins 15 if no release has shipped at 15 when it is built, as the
fourth rule-state frame joined 14 (ADR 0085), and takes the next number otherwise.*

*Note (2026-12-17): proto 16 is now `IncompleteInterest` (stress seed 6, ADR 0043
amendment of 2026-12-17). D8's interest frame takes the next unreleased number. It
must carry the same completeness meaning, either as a flag of its own or by being sent
only alongside complete snapshots, or it reopens seed 6.*

Interest gossip carries filters only, so the hub cannot tell a durable session's filter
(owed to the committed owner, wherever that is) from a clean session's (owed to that
node and nobody else). Without the distinction the rule forces a choice between two
wrongs: discharge a dead peer's obligation when a successor answers (today — and lose a
clean-session subscriber on a peer that was not dead), or hold it until the peer answers
or is confirmed gone (and turn every durable failover into a 30 s publisher pause). So
the interest snapshot says which filters belong to sessions the lease plane owns; D2's
discharge (2) applies to those and only those. A node sends the new form only on a link
that negotiated 15. *(Open: O2 — whether this is in the first cut. The view here: it is
part of the minimum complete fix, because without it either the loss or the failover
pause is wrong.)*

### D9 — Observability

- `mqttd_publish_held_for_unreachable{peer}` (gauge): obligations held for a peer with
  no link, and whether the peer is under a verdict. *(As built, 0087-T2: the node's
  total, without the label — publishes with a forward owed to a node that has no link.
  The split by peer and by verdict is T7's.)*
- `mqttd_publish_resolved_undeliverable_total{reason}`: publishes acknowledged at D2's
  confirmation because their subscriber's node was confirmed gone, by reason
  (`peer-gone`, `no-shared-member`). *(As built, 0087-T3, with a third reason for the
  durable-mode countdown until T5: `hold-expired`.)*
- `mqttd_publish_dropped_total{reason="peer-unreachable"}`: QoS 0 not forwarded to a peer
  with matching interest and no link. The `no-subscriber` reason is either emitted or
  taken out of the help text. *(As built, 0087-T3: counted once per such peer, for
  every forward nobody answers — `QoS` 0, a Will, an event-derived message. The
  `no-subscriber` reason is T7's.)*
- One WARN line when a hold starts for a peer and one when it ends, with the count and
  how it ended; a shipped alert on the gauge staying above zero; the held count beside
  each peer in `mqttd --admin placement`.

### D10 — The hot path

The steady state is unchanged by D1–D6: a QoS ≥ 1 forward already is the acknowledged
frame and its verdict, on every publish, and that is what the published 40,000 msg/s
(clean) and 17,000 msg/s (durable) per node were measured with. The new work is in the
event handlers (`peer_dead`, `peer_disconnected`, confirmation) and in `$share`
selection, which gains one reachability test per candidate. D8 changes the interest index
(a kind per filter, or two tries) and so is on the path of every forwarded publish. To be
re-measured before any number is republished: the hub publish-dispatch benchmark, the
clean-session QoS 1 rung at ten nodes, the durable rung, and the `$share` QoS 1 lane.

### D11 — Tests

- The six episodes of `false_dead_delivery.rs` and the two unit tests in
  `hub/forwarding.rs` are flipped: every row that says `AckedAndLost` or `HeldThenLost`
  becomes `Delivered`, `HeldUntilHeal` or `DeliveredOnHeal`, and the no-drop-counter
  assertion becomes an assertion on D9's series. A seventh episode holds B really dead
  and asserts D2's resolution and its time bound per kind.
- `cluster_stress.rs`: two injections join the vocabulary — a false `Dead` (the
  membership event, as here) and a full partition of one node (gossip and bus) that
  outlasts the suspicion window — and the ledger gains clean-session and `$share`
  subscribers; acked durability must hold for all of them after the heal.
- `cluster_proc.rs` (real binaries): a nemesis that `SIGSTOP`s a broker for longer than
  the suspicion window and `SIGCONT`s it — a real false verdict, with its clients'
  connections intact — under the acked-facts oracle.
- The rig: a membership fault under load (a stopped broker; gossip cut between two
  brokers with the bus left up), ledgered; and D10's re-measurement.

## 6. Open sub-decisions

- **O1 — What confirms a peer gone. Decided 2026-10-14 (the maintainer):** the
  tombstone pruned with the parting greeting unanswered and no link — `dead_ttl`, 30 s,
  after the verdict — or a new generation of the id. A publisher may wait that long for
  an acknowledgement ("yes 30 seconds is fine"). Not chosen: a separate, shorter bound
  for routing than for membership. Built in 0087-T3 (D2 "As built").
- **O2 — D8 in the first cut?** Proposed: yes (see D8).
- **O3 — At the pending-table bound:** withhold (today) or answer a v5 publisher `0x97`
  when the message is stored nowhere.
- **O4 — Persistent sessions in non-durable mode on a node confirmed gone. Decided
  2026-10-14 (the maintainer), the proposed default:** acknowledge and count at
  confirmation (resolved-undeliverable); do not hold longer for a node that may restart
  with its disk. Built in 0087-T3.
- **O5 — Links below proto 15 during an upgrade:** hold conservatively (proposed), or
  keep today's discharge-on-re-route for them.
- **O6 — A pair that cannot reach each other while both reach a third node.** SWIM does
  not call either dead (indirect probes succeed), so today and under this design the
  publish is held until the pair's link returns. Relaying through the third node is not
  proposed.
- **O7 — A v5 PUBACK `0x10` (no matching subscribers)** for a publish that matched
  nobody: a cheap signal to every v5 publisher; a separate decision, since it changes
  what an ordinary unmatched publish returns.
- **O8 — The README's "none lost"** until this ships. Since this record's change the
  sentence is followed by its condition (the runs inject no fault, and #973 is named),
  and the 1.2.0 release notes list the limit. Whether the headline figure at the top of
  the README should carry it too is open.

## 7. The false verdict itself

It still matters under this design: a false verdict no longer loses a message, but every
publish held for it costs its publisher latency, and at the leader it moves leases. #975
tracks it. Measured with #971's formation simulation (`swim_formation_sim.rs`,
`false_dead_report`): one member of a formed cluster cut off — nothing in, nothing out —
for a given time, 32 seeds per cell; a cell is the number of runs in which some node
turned a healthy member `Dead`.

| Detector | Nodes | 0.5 s | 1 s | 1.5 s | 2 s | 2.5 s | 3 s | 5 s |
|---|---|---|---|---|---|---|---|---|
| **before T10**: 4 s, 1.5 s with three suspecters, no last probe | 3 | 0 | 0 | 0 | 0 | 0 | 3 | 32 |
| | 5 | 0 | 0 | 3 | 7 | 14 | 18 | 32 |
| | 10 | 4 | 4 | 7 | 13 | 24 | 25 | 32 |
| | 14 | 6 | 10 | 16 | 21 | 23 | 25 | 32 |
| | 30 | 6 | 20 | 25 | 28 | 30 | 31 | 32 |
| window × `max(1, log10 N)` | 14 | 3 | 6 | 12 | 12 | 15 | 22 | 32 |
| | 30 | 2 | 5 | 5 | 12 | 15 | 23 | 32 |
| window doubled | 14 | 0 | 0 | 2 | 2 | 5 | 10 | 32 |
| | 30 | 0 | 1 | 1 | 6 | 6 | 11 | 31 |
| memberlist's defaults (floor `4·max(1, log10 N)` s, ceiling ×6) | 14 | 0 | 0 | 0 | 0 | 0 | 1 | 30 |
| | 30 | 0 | 0 | 0 | 0 | 0 | 0 | 23 |
| **one last direct probe before `Dead`** (the default since T10) | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 32 |
| | 5 | 0 | 0 | 0 | 0 | 0 | 6 | 29 |
| | 10 | 0 | 0 | 0 | 0 | 1 | 3 | 31 |
| | 14 | 0 | 0 | 0 | 0 | 1 | 8 | 30 |
| | 30 | 0 | 0 | 0 | 0 | 0 | 0 | 26 |

(As measured on the tree of 0087-T10a, which added the 2.5 s column; the 30-node, 5 s
cell of the last row read 28 before it.)

Up to 3 s every one of the verdicts without the probe was reached after the outage had
ended; each stood for the tombstone's 30 s. What is left with the probe at 3 s is a `Dead` declared *during*
the outage — three suspecters shorten the window to 1.5 s, and the member really was
silent when it was asked — and adopted from gossip by the others afterwards. What each costs when the member is really dead (ms until the
last survivor holds it `Dead`, median / worst): without the probe 5313 / 8037 at 14 nodes
and 6500 / 8347 at 30; the last direct probe 5613 / 8337 and 7005 / 8347; memberlist's
defaults 7775 / 20079 and 10869 / 23494. The full table and the mixed-version rows are in
#975.

The last direct probe is `Config::confirm_before_dead`, added with this record so that it
could be measured, off; `Config::suspicion_scales_with_log_n` was added the same way and
is still off. Neither is operator configuration. The probe's rule is that a suspect which answers it is
never declared dead on that window, whatever its `Ack` carries: usually the `Ack` carries
the refutation; when it cannot (the suspect is already an incarnation ahead of a stale
claim and has nothing left to gossip about itself, or is an older build), the `Ack` alone
keeps it and it is asked for its own claim with a `Join`. That second half was added on
review; without it the 30-node row read 0, 0, 0, 2, 3, 30. The default was not changed with this record, although the probe was
never worse in any cell and adds no wire element: ADR 0016 asks that a change to failure
detection be a change of its own, a clean cut on a lossless network is one fault shape,
and in a cluster part-way through an upgrade the nodes still on v1.1.0 keep declaring —
and spreading — the verdicts the rule would have prevented (14 nodes, 1.5 s: 0 runs of 32
with every node on the rule, 5 with one node left on v1.1.0, 11 with half, 16 with all).

**As built (0087-T10, 2026-10-13).** The maintainer decided the same day to make the
last direct probe the default, and it is: `confirm_before_dead` defaults to `true`, with
no operator switch — none of the detector's settings has one. The change and its
evidence are [ADR 0016](0016-swim-membership-stability.md)'s amendment of 2026-10-13
("a suspect is asked once more"), which re-ran the table above on the final tree (the
same figures) and measured what the table leaves out:

- **the bound**, now a test (`a_member_cut_off_for_up_to_two_seconds_is_not_declared_dead`,
  in place of `a_short_cut_still_ends_in_a_false_dead_on_the_default_window`): a member
  cut off for up to 2 s is declared `Dead` by no node, at 3 to 30 nodes (on the
  simulation's tick grid; what holds in a broker is 2 s less twice the latency — see
  "As hardened" below);
- **the price**: a member that really died is held `Dead` by every survivor about
  0.3 s later in the median, up to 0.6 s later at worst;
- **formation** is untouched (a formation raises no suspicion, so no probe is sent);
- **packet loss**: fewer false verdicts in every cell, not none — at 30 nodes and 10 %
  loss a third of the runs still see one within 75 s — and a dead member is always
  buried;
- **one-way reachability**: the probe spares a suspect only on a round trip between
  the prober and the suspect, so a member that hears nothing, or cannot be heard, is
  declared `Dead` as before; one link lost one way raises no suspicion at all, as
  before, and is D1's member without a link;
- **a stopped process**: one of twelve real brokers stopped for 2 s, 68 times, was
  declared `Dead` in none.

**As hardened (0087-T10a, 2026-10-13, #1002).** An independent read-through of T10
found the bound open on one side: a *prober* that was itself not scheduled for longer
than the ack timeout could wake, find the probe's deadline past and the suspect's `Ack`
unread, and declare it `Dead`. The driver now reads its socket before a tick may
expire anything, and that is all it does about its own lateness: the failure
detector's clock is real time, so a node that is late sees a real death at most one
gap between its wake-ups later at each of five steps, and no later. (A first version also
kept stalled time off that clock and raised the node's awareness; a persistently
late lone survivor then took 64 s to see a death, against 5.7 s. Withdrawn.) The
probe's `Ack` must come from the generation that is suspected. And the bound is
stated as what it is — arithmetic on the release's timings: no node suspects a
cut-off member sooner than two ack timeouts into the cut, nor asks it the last time
sooner than the window's floor of 1.5 s after that, so **in a broker a cut of up to
2 s less twice the network's latency** has ended before the question is put. The
table above reaches 2 s, and 2098 ms, because the simulation's ticks land exactly on
a 100 ms grid and so round each 250 ms timeout up to 300; a broker's ticks are on no
grid and cannot count on that. The table's 2.5 s column is where the zeros stop. The
packet-loss cells are re-measured with both detectors on the same network: with one
datagram in ten lost and nobody at fault, a false verdict within 75 s in 11 runs of
32 at 30 nodes against 27 without the probe, in 2 against 10 at 14 nodes, in none
against 3 at 10. ADR 0016's amendment of the same day for #1002 has the rest.

Under this record's design a verdict costs latency, not a message; with the probe a
short outage of one member no longer costs that either. What is left of #975 —
checking a *relayed* `Dead` about a member this node can still reach, which is what
the 3 s cells and the mixed-version rows need, and whether the window should grow with
the cluster, which is what the packet-loss cells need — is 0087-T10b, together with a
question T10a raises and does not answer: whether membership should run on a thread of
its own, so that a broker whose workers are all busy still answers its probes.

**As built (0087-T10b, 2026-10-25, #975), in part.** Two rules, each answering one of
the two ways the 2.5 s and 3 s cells still ended in a verdict, traced run by run:

- **a `Dead` another node relays is checked before it is adopted**
  (`Config::check_relayed_dead`): about a member it holds `Alive` or `Suspect`, a node
  sends the member the same last probe, carrying the claim, and declares it `Dead` only
  if it stays silent; nothing is passed on meanwhile. This removes the adoptions after
  the cut of a verdict reached during it, and the mixed-version verdicts' spread;
- **the window's floor is 2.5 s** (from 1.5 s): with three suspecters the window still
  shortens, but no node asks a cut-off member the last time sooner than 3 s less twice
  the latency into the cut — the bound of "As hardened", moved from 2 s to 3 s. This
  removes the last probes sent during the cut that ran out just after it, which no check
  can tell from a real silence.

| Detector | Nodes | 0.5 s | 1 s | 1.5 s | 2 s | 2.5 s | 3 s | 3.5 s | 5 s |
|---|---|---|---|---|---|---|---|---|---|
| **the default since T10b** | 3 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 32 |
| | 5 | 0 | 0 | 0 | 0 | 0 | 0 | 2 | 28 |
| | 10 | 0 | 0 | 0 | 0 | 0 | 0 | 3 | 28 |
| | 14 | 0 | 0 | 0 | 0 | 0 | 0 | 2 | 27 |
| | 16 | 0 | 0 | 0 | 0 | 0 | 0 | 5 | 26 |
| | 30 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 23 |
| v1.2.0 (the default of T10/T10a) | 10 | 0 | 0 | 0 | 0 | 1 | 3 | 16 | 31 |
| | 14 | 0 | 0 | 0 | 0 | 1 | 8 | 12 | 30 |
| | 16 | 0 | 0 | 0 | 0 | 3 | 5 | 11 | 28 |

What it costs when the member is really dead (ms until the last survivor holds it
`Dead`, median / worst of 16): 6099 / 8337 at 14 nodes and 7441 / 8956 at 30, against
5613 / 8337 and 7005 / 8347 on v1.2.0 — 0.4 to 0.8 s in the median at 3 to 30 nodes. No
wire change, no operator setting. ADR 0016's amendment of 2026-10-25 has the rest: each
rule alone, the roll from 1.2.0, packet loss, and why a rule sparing a probe that runs
out after the member has spoken again was built, measured to change nothing, and
withdrawn. T10b is not done: whether the window grows with the cluster (the packet-loss
cells at 14 nodes and more; `log10 N` on top of the default clears the 3.5 s column from
14 nodes up for 0.3 to 1.3 s more), whether membership runs on a thread of its own, and
whether awareness decays with time are still open.

## Alternatives considered

- **Only keep dialing (D5 alone).** Measured: it removes the loss for a false verdict in
  about thirty lines, with no wire change, and it was this record's first recommendation
  for 1.2.0. It leaves a bypass — a publish in the first second still depends on the
  settle window, `$share` is still lost, and a real partition between a follower and a
  durable session's owner still acknowledges what it cannot deliver — so it is a part of
  the design, not the design. **Not chosen as the fix** (2026-10-13).
- **Only make the verdict rarer (§7).** Lowers a rate and guarantees nothing. Kept as
  #975, alongside.
- **Refuse instead of hold.** For a v3.1.1 publisher a refusal is a closed connection;
  the broker's stated preference is to hold (ADR 0005; issue #613 item 2.4). Kept only as
  O3, at the bound.
- **A new acknowledged-forward protocol.** Not needed: the one that exists is sound; it
  was being walked around.

## Consequences

- "Acked means durable, cluster-wide" becomes true through a false verdict and through a
  partition, for every subscriber kind, up to the pending table's bound.
- After a real node death, publishers to that node's non-durable subscribers wait for
  confirmation — up to 30 s where it is 8 s today. Durable failover is unchanged, given D8.
  *(As built, 0087-T3: so in plain mode; with a durable plane the 8 s countdown stays
  an upper bound until D8 — the amendment of 2026-10-14.)*
- A node's interest outlives a verdict about it by up to `dead_ttl`; the memory is the
  interest snapshot it already held.
- Operators get series and a log line for what is held and what was resolved
  undeliverable, where today there is nothing.

## Not verified

- The false verdict was injected at one node. What a gossiped `Dead` held by several
  nodes at once does follows from the same code but was not run.
- One cluster size (three nodes), loopback, no load. The race in the leader column was
  seen seven times; its odds under load are unknown.
- QoS 0, Wills and event-derived messages were not measured across a verdict; their rows
  in §1 are from the code.
- The proto-6 rows of §1 are from the code; no supported release speaks proto 6.
- D5 is built (0087-T4), D1, D4 and D6 (0087-T2), and D2 with the counters of D9
  (0087-T3) — in durable mode with the countdown of D1 as an upper bound until D8.
  D3, D7, D8 and the rest of D9 are designed against the code and not built; D3's
  table-fill arithmetic is not a measurement.
- 0087-T3's confirmation is injected in the episodes as the event the link manager
  reads; that SWIM raises it at the prune, after an unanswered greeting, and at a new
  generation is tested on the state machine (`swim.rs`), not on a running cluster. The
  episodes hold B "really dead" by cutting the A–B link with B's process running; a
  killed process was not run.
- The link manager remembers each node confirmed gone (`confirmed_gone` in
  `cluster.rs`) until that id's next `Alive` or `Dead`: one entry per node id that
  departs and never returns under its name, for the life of the process — as its set
  of verdicts did before 0087-T3. Stable ids keep it small; ephemeral ids grow it.
  Not pruned when SWIM forgets the member.
- With D1 built, the hot path was checked by reading the diff — `forward_to_peers`,
  `register_forward` and the constant-time `$share` path are untouched — and by the
  publish-dispatch micro-benchmark (`benches/shared_plan.rs`), not on the rig.
- 0087-T2b's rows of D7 with a v1.1.0 node are from the code and from unit tests that
  speak proto 12 to this build's hub; the two-binary upgrade test passes, but it does
  not disconnect a `$share` consumer during an outage. The ordering episodes run in
  plain mode only: in durable mode a session can be moved during the episode, and a
  moved session's replay is outside the guarantee. A receiver's window of recent
  forwards holds 16,384 per origin (unchanged): a flush of more than that after a long
  outage, answered slowly enough to be retransmitted, can apply an old forward twice —
  a late duplicate, as before this work.
- A peer that is unreachable by TCP while its host is up but silent (a dropped SYN, not a
  refused one) was not run: the 5 s bound on an attempt under a verdict is from the code.
  A host that accepts the connection and then says nothing is run, on loopback, against
  the handshake's deadline; a host that stops after the link is established is not —
  that such a link ends at the next write is from TCP, not from a test here.
- §7's table is a simulation of one fault shape. ADR 0016's amendment of 2026-10-13
  adds packet loss, one-way reachability, a late member and a stopped process; several
  members at fault at once, a fault during formation, and the rig under load are not
  measured. The probe's effect on the membership flap the rig saw near saturation
  (README) has not been run.

## Amendment (2026-10-14): the settle pass re-delivers only to a session that existed before the publish (issues #1011, #1014; PR #1013)

The local re-delivery of a publish held for the settle pass (`redeliver_pending`) used to
take every matching session that was offline or had attached after the publish. A session
created after the publish had attached after it, so a brand-new clean subscriber was handed
a non-retained message from before it existed: on a freshly formed cluster the routing view
stays unsettled for several seconds after `/readyz`, and a publish acknowledged in that time
stays in the settle work set (#1011). It now takes an online session only when that
attach RESUMED a session (`session_present = 1`); offline sessions — the ones the takeover
scan inherits — are taken as before.

In plain mode (`MQTTD_DURABLE=0`) this changes what a client of a dead or falsely-dead peer
gets when it reconnects to the origin with `clean_session = 0`: its session is new there
(`session_present = 0`), so it is no longer handed the held publish, and its attach no longer
releases the ack early or discharges what the unreachable peer is owed (D1 above). MQTT owes
a new session nothing published before it. Not covered (#1014): the re-route to a peer, which
still hands a held publish to a subscriber created there after it, and a persistent session
born inside the window that reconnects with `session_present = 1` (closed on the node by the
amendment of 2026-12-14).

## Amendment (2026-10-14): 0087-T3 is built by mode; durable mode keeps the countdown until T5 (issue #1020)

**Decided by the maintainer the same day**, on T3's analysis before it was built. Holding
a peer's obligations until it is confirmed gone is right for every subscriber kind but
one, and that one is the common case of a durable failover: a publish made after the
lease's new owner has taken over a dead owner's session matches the dead owner's kept
interest and the new owner's, is sent to the new owner and answered — and stays owed to
the dead owner, because the re-route discharge of D2 (2) takes only a peer that was NOT
sent the publish. Before T3 the eight-tick countdown ended that; held to confirmation,
every such publisher would wait out `dead_ttl` — 30 s after the verdict where it was 8 s.
A hub-only test showed it (a successor's `Reached` at once; the acknowledgement at the
eighth sweep), and D8 is what removes it: the dead owner's interest marked durable is
discharged by the committed owner's answer, whoever was sent what.

So:

- **Without a durable plane** the countdown is gone. A hold ends when the peer answers,
  the verdict is withdrawn, or the peer is confirmed gone, and then D2's resolution
  applies, counted. 0087-T3's acceptance is met in this mode.
- **With a durable plane**, until T5, the hold ends at the earlier of confirmation and
  the countdown, and what the countdown ends is counted
  `mqttd_publish_resolved_undeliverable_total{reason="hold-expired"}`. A durable
  failover holds a publisher no longer than before T3 (an episode pins it: acknowledged
  4.0 s after the leader's verdict, stored by the new owner, and the test fails at 20 s).
- **The known gap, until T5:** in durable mode a clean session — or any subscriber —
  behind a partition longer than eight sweep ticks is acknowledged undelivered, as it
  was before T3; it is now counted (`hold-expired`) where it was silent. An episode
  pins it (`durable_a_peer_out_of_reach_is_answered_at_the_countdown_and_counted`), and
  T5 flips it. T3's acceptance in durable mode is T5's.

## Amendment (2026-12-14): a `$share` group left empty by a resolution waits for a new owner, in durable mode (issue #1028)

**The defect.** D2's resolution (`erase_peer`) places each `$share` delivery owed to the
resolved node again, with a member that is left. A group left with nobody was
acknowledged at once and counted `no-shared-member`. That is right in plain mode
(O4: a persistent session does not outlive its node). In durable mode it is not. The
group's members may be persistent sessions that move to the lease's new owner, which
announces them again when its takeover lands, and MQTT still owes them the message. Two
triggers reached it: confirmation, which is instant when a crashed node's next life joins,
and the eight-tick countdown running out (0087-T3, durable mode). It happened when the new
owner had not announced the moved member by then. Before either, a survivor's later
snapshot was already used (`move_shared_from_unreachable` runs every tick).

**Decided.** With a durable plane, a `$share` delivery whose group a resolution leaves
empty is held, not answered (`HeldShare`). It is kept beside its pending entry in
`PendingTable`, as the ingress credits are, and that entry is not answered while one is
held. Every sweep tick places it again as a first placement is (`retry_held_shares`,
`Reselect::MemberGone`): with any member announced since, including one on a node out of
reach, where it is owed and held under that node's hold. The members already tried on
the resolved node no longer count as tried. What that node announces after it was erased
is its next life, or the node back after its countdown, and not a member that was already
offered the message. When `REROUTE_GRACE_TICKS` (8) ticks pass with the group still
empty, the publisher is answered as before: acknowledged, and counted `no-shared-member`.
Plain mode is unchanged.

**Rejected:**
- *Reopening the takeover window at confirmation* (the first sketch). The window is
  opened at the verdict and has drained by the time a countdown ends, so on that trigger
  it waited for nothing. And opening it node-wide at every confirmation makes the node
  answer every peer's `$share` delivery `Failed`, and hold other acknowledgements, for
  eight more ticks on every restart in the cluster.
- *Holding only for persistent members.* That needs a persistent flag on the wire's
  shared membership (proto 16 or later), decided with D8/T5 (#1024). Without it the hub
  cannot tell a persistent member from a clean one.

**Consequences.** A group whose members were clean sessions on a node that died holds its
publisher eight ticks longer before the same acknowledgement. Nothing is lost that was not
lost before, and the wait is bounded. A message held this way and then placed is at least
once, as every re-placement after a node's death already is: the dead node may have
delivered it first. The counter now means what it says: `no-shared-member` is counted only
when nobody was announced in the countdown.

**Evidence** (`crates/mqttd/src/hub/tests/share_obligations.rs`, a hub with a durable
plane):
- `durable_a_share_group_emptied_at_confirmation_is_delivered_where_its_member_moved`:
  the delivery goes to the moved member announced by c, or by b's next life, and its
  owner answers the publisher.
- `durable_a_share_group_emptied_when_its_nodes_hold_ran_out_waits_for_the_new_owner`:
  the same after the countdown, with no confirmation.
- `durable_a_share_group_still_empty_when_the_countdown_ends_is_acknowledged_and_counted`:
  acknowledged at exactly the eighth tick, and counted then and not before.
- `durable_a_held_share_delivery_keeps_the_publish_unanswered_when_its_other_forwards_land`:
  an ordinary forward stored elsewhere does not answer the publish while its `$share`
  delivery is held.

The first three fail without the fix. The plain-mode tests that pin "acknowledged at
confirmation, `no-shared-member`" are unchanged and pass. Eight of nine mutations of the
fix are caught: never holding; holding in plain mode too (the plain test catches it);
keeping the resolved node's members as tried (catches b's next life); never retrying;
a countdown that never counts; a held entry answered by its other obligations; not
counting at the countdown's end; a one-tick hold. The ninth, a removed entry leaving its
hold behind, is equivalent: the next tick's retry finds no entry and drops it, and ids
are never reused.

**Not shown.** Nothing ran on a cluster: peers are simulated on one node's hub. Whether
eight ticks covers a real takeover under load is not measured. A takeover slower than
that still ends in the old acknowledgement, counted. The residual named in #1028's review
remains open: a publish to a session that expires during a hold is acknowledged correctly
but not counted.

## Amendment (2026-12-14): a persistent session born after a held publish is not handed it on this node (issue #1014)

The amendment of 2026-10-14 takes an online session only when its attach resumed a session.
`resumed` belongs to the connection, not to the session. A persistent session created after
the publish (`session_present = 0`) that reconnected inside the window attached the second time
with `session_present = 1`, and was handed the publish. One that disconnected instead was
offline, and was handed it as if the takeover scan had inherited it.

The node now records when it created a persistent session: an attach with
`session_present = 0`. Three settle-window paths skip a session created after the publish (or
after the forward was held), online or offline:

- the local re-delivery of a held publish (`redeliver_pending`);
- the re-application of a held forward once the scan lands (`reapply_held_forward`, #1031);
- the replay of a held publish on another shard of the node (`ShardTarget::Replay`).

A session this node did not create has no such record and is taken as before. That covers a
session resumed from the store and one materialised by the takeover scan, the subscribers these
paths exist for. A clean session needs no record: it is never resumed, and it ends with its
connection.

Still open (#1014):

- **The re-route to a peer.** The receiving node applies a re-routed forward like any other.
  It does not know when the publish was made, so it cannot compare that with when its session
  was created. Fixing it needs the publish's age or origin time in the forward, which is a
  peer-protocol change, plus a decision on how far two nodes' clocks may be trusted.
- **A filter added after the publish to a session that existed before it.** The session
  passes, because it existed. MQTT owes it only what was published after it held a matching
  subscription, which needs a time recorded per subscription.

Tested in the hub with the peer simulated. One test covers a session born after a held publish
that then reconnects (`session_present = 1`), and one born after it that goes offline. Neither
is handed the publish, and a stored session that existed before it still is. A second test
covers a session born after a held forward that is offline when the scan lands. It is not handed
the forward; the session the takeover materialised still is, and the origin is answered
`Reached`. Not shown: the shard replay path, because no hub fixture runs a second shard. Removing
its check fails no test.
