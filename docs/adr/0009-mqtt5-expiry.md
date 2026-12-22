# ADR 0009 — MQTT 5.0 session & message expiry

- **Status:** Accepted
- **Date:** 2026-06-17
- **Deciders:** project maintainers
- **Delivery:** [docs/delivery/0009-mqtt5-expiry.md](../delivery/0009-mqtt5-expiry.md) — plan, progress, and changelog
- **Related:** [ADR 0001](0001-session-durability.md) (session lifecycle/storage),
  [ADR 0005](0005-session-affinity.md) (the owner serves a session),
  [ADR 0008](0008-mqtt-5-codec.md) (the v5 wire that carries these properties)

> This record states the decision only. How it is being built and how far along it is
> live in the [delivery doc](../delivery/0009-mqtt5-expiry.md).

## Context

The v5 wire codec (ADR 0008) is complete; the broker now negotiates v5 but ignores
the v5 *semantics*. The first two are **session expiry** and **message expiry** — the
lifetimes of, respectively, a disconnected client's session state and an undelivered
queued message.

MQTT 3.1.1 has only `clean_session`: `1` discards session state at disconnect, `0`
keeps it **forever**. MQTT 5.0 splits this into two independent controls:

- **Clean Start** (the same CONNECT flag bit) — whether to *resume* an existing
  session at connect (`0`) or start fresh, discarding any prior one (`1`).
- **Session Expiry Interval** (CONNECT/DISCONNECT property `0x11`, seconds) — how long
  to *retain* the session after disconnect: `0` = discard at disconnect,
  `0xFFFFFFFF` = never expire, otherwise a deadline.

**Message Expiry Interval** (PUBLISH property `0x02`, seconds) — a queued message's
lifetime; if still undelivered when it elapses, drop it, and forward the remaining
interval on delivery.

The questions this fixes: how the two v5 controls map onto the broker's existing
`clean_session` lifecycle, where expiry is enforced (especially in a cluster), and how
a message carries its deadline through the store.

## Decision

### 1. Normalize both versions to (clean_start, session_expiry) at the connection edge

The hub speaks only `(clean_start: bool, session_expiry: u32)`; the connection layer
translates each protocol version into that pair:

- **v3.1.1:** `clean_start = clean_session`, and
  `session_expiry = if clean_session { 0 } else { 0xFFFFFFFF }` — exactly reproducing
  "discard now" vs "keep forever".
- **v5:** `clean_start` is the CONNECT clean-start bit; `session_expiry` is the
  `Session Expiry Interval` property (absent = `0`, per spec).

So the hub's lifecycle logic is single, version-agnostic, and the existing v3.1.1
behaviour falls out as the `{0, 0xFFFFFFFF}` special cases — no separate code path.

### 2. The hub owns session lifecycle; expiry is a periodic sweep on the owner

Session lifecycle already lives in the hub (`attach`/`detach`, the durable
`SessionStore`). Expiry extends it:

- **Attach.** `clean_start` discards any existing session first. The session's
  `session_expiry` is recorded, and any pending expiry deadline is cancelled (the
  client is back).
- **Detach.** `session_expiry == 0` discards immediately (the old `clean_session=1`
  path); `0xFFFFFFFF` keeps it indefinitely (the old `clean_session=0` path);
  otherwise the session is kept with a deadline `now + session_expiry`.
- **Sweep.** A periodic tick in the hub actor loop discards every session whose
  deadline has passed (drop subscriptions, in-flight, and `store.remove`).

Discarding is the same operation everywhere (a `discard_session` helper), so the
durable backend's `remove` (which quorum-replicates the deletion) and the in-memory
backend are both covered with one implementation.

**Cluster.** A persistent session is relocated to its placement owner (ADR 0005), so
the **owner's** hub holds it and runs its expiry — no cross-node coordination. *Carried
limitation:* the expiry deadline is in-memory on the owner. If the owner dies and a
replica takes over, the session data survives (it is in the replicated
log) but the deadline is lost — the clock effectively restarts. Persisting the
disconnect time in the session's durable meta snapshot closes this and is a follow-up.

**As delivered — §3's persisted deadline, and the one case it cannot reach
(2026-08-14, issue #284).** The follow-up above was delivered: `detach` persists the
**absolute** deadline through the (group-routed) session store, so a new owner expires an
inherited session at the right wall-clock time. It cannot land, however, when the
detaching node does **not** hold the session group's lease: the write is refused
`NotOwner` by construction. That is now the routine case, because a rehome close (ADR
0005's as-delivered note) happens precisely on a non-owning node. As delivered the write
is therefore **skipped deliberately**, warned, and counted
(`mqttd_session_expiry_unpersisted_total{reason="not-owner"}`) rather than attempted with
its error discarded.

*The residual, stated:* the new owner then holds a session record with no deadline, so a
client that never comes back leaves a persistent session and its queue behind instead of
expiring at its stated interval. It self-heals the moment the client reconnects anywhere
(its CONNECT carries the interval; that owner's next detach persists the deadline) —
~0.1 s in the measured rehome. It cannot be closed inside this seam: only the absolute
deadline is persisted, never the *interval*, so no owner can re-derive it, and no peer
frame carries a session's deadline. The same hole is pre-existing for every takeover of an
**online** session (the deadline is cleared while the client is connected, so a dead
owner's successor inherits none). The follow-up that closes both at once is to persist the
interval alongside the deadline in the durable session record.

**As delivered — the interval is persisted (2026-10-26, issue #1118).** The follow-up
above is delivered, and it closes a third case the residual did not name: a crash or kill
of a node while the client is connected (the deadline was cleared at connect and no
detach wrote it again, so even a single node's restart kept the session forever). The
CONNECT of a persistent session now writes its Session Expiry Interval into the session's
metadata snapshot in the same write that clears the deadline, and every deadline write
carries it too. A node that inherits a record with **no deadline and a known finite
interval** (its boot scan, or a takeover's) arms `now + interval`: the spec's clock starts
when the connection closes, which was no later than the inherit, so this is a valid upper
bound. A clustered node adds a 10 s grace, because the session may still be connected at
the old owner until the rehome closes it and the client reconnects to the new owner; a
short interval must not expire a session that is only moving. `u32::MAX` (v3.1.1
`clean_session=0`) still never expires.

*Compatibility (ADR 0039, ADR 0058).* The interval is the snapshot's last tail, written
only when known, with the two conditional tails before it forced present (counts may be
0) so the read order stays deterministic. A 1.2.0 decoder reads those empty tails as what
they mean and ignores the trailing four bytes; a record 1.2.0 wrote reads as "interval
unknown", and such a session keeps the earlier behaviour (no deadline = never expires)
until its client connects to an upgraded node. A 1.2.0 node that rewrites a record drops
the interval, with the same fallback. The guard is a verbatim copy of 1.2.0's decoder in
`mqtt-storage`'s tests. A backup (ADR 0062) does not carry the interval yet: a restored
session without a deadline is kept until its client connects.

**As delivered — the clock is cleared when the attach lands, not when it starts
(2026-12-13, found while tracing issue #1218).** "Attach: any pending expiry deadline is
cancelled (the client is back)" was done at the start of `attach`, before the store had
answered. A persistent attach recovers the session off the hub's loop, and in a cluster
that takes as long as the recovery read does. Three things could happen in that window,
and each ended with a live session discarded, kept for ever, or revised by a connection
that no longer held it:

- *The previous connection's detach arrived.* A client that reconnects before its old
  socket's close has been processed, which is what a rehome produces. The detach found
  no connection online, armed `now + interval`, and nothing cleared that clock when the
  attach then landed. The sweep discarded the session one interval later, under a
  connected client: its subscriptions and queue were gone, publishes to it matched
  nothing, and its next CONNECT was answered session present 0. [MQTT-4.1.0-1] forbids
  discarding session state while the network connection is open.
- *The CONNECT was refused* (the client id belongs to another user; the store
  unavailable). The clock had already been cancelled, so a session whose client never
  came back was kept until the node restarted. On a node with a durable plane the
  periodic scan of the store armed it again within about 30 s.
- *A connection that had been taken over sent its DISCONNECT late.* Its Session Expiry
  Interval replaced the newer connection's, and an interval of 0 discarded the session
  the newer connection was using.

As delivered: the clock is cleared in `finish_attach`, when the session is granted (a
clean start discards the session and its clock together, as before). The sweep skips a
client whose attach is in flight, and never discards a session that has a connection:
finding a clock against one, it drops the clock, keeps the session, and warns. Once
another connection holds the client id, the old connection's detach revises nothing.

*Not closed, and not this seam.* Two cross-node cases remain, both for a session with a
finite interval that moves between nodes. (1) §2's inherit rule arms `now + interval +
10 s` on the new owner, but the old owner can keep the client connected for longer than
10 s: the rehome close is deferred by a 30 s per-session cooldown, by the per-tick close
cap, and for an owner that is not relocatable, indefinitely. An interval shorter than
that wait expires a session that is still connected elsewhere. (2) The write that clears
the persisted deadline at CONNECT can fail, and its error is discarded; a stale deadline
left in the record is then inherited verbatim by the next owner. Neither needs an attach
to race a detach, so the change above does not reach them.

### 3. Message expiry rides in the stored queue entry; the deadline is absolute

A queued message carries an **absolute expiry deadline** (not the original interval),
stored alongside it in the `SessionStore`. On enqueue, `deadline = now + interval`
(none if the property is absent). On replay/delivery: drop entries past their deadline,
and set the outbound `Message Expiry Interval` to the **remaining** seconds
(`deadline - now`), as the spec requires. An absolute deadline (rather than re-deriving
elapsed time) is what survives a broker restart or a takeover correctly.

This needs the stored message to gain an optional deadline; that is a storage-format
change.

### 4. Typed property accessors, not raw `Vec` scans at every use

Per ADR 0008, the broker reads v5 properties through thin typed accessors on
`Properties` (e.g. `session_expiry_interval() -> Option<u32>`), added as each is needed
— keeping the generic wire model while giving the broker ergonomic, single-scan reads.

## Consequences

- The v3.1.1 `clean_session` behaviour is now a degenerate case of the v5 model;
  existing tests must continue to pass unchanged (they pin the `{0, 0xFFFFFFFF}` cases).
- A new periodic tick enters the hub actor loop — cheap (a map scan), bounded by the
  number of disconnected-but-retained sessions on the node.
- Absolute deadlines make expiry correct across restarts and (once §2/§3 land) takeover,
  at the cost of trusting wall-clock skew between nodes — acceptable for second-grained
  expiry intervals.
