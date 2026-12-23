# ADR 0057 — Durable outbound in-flight state: exactly-once across a broker crash

**Status:** Proposed
**Date:** 2026-08-10
**Relates to:** ADR 0005 (sessions), ADR 0018 (durable replication), #124 (in-flight
durability), #130 (this decision's tracking issue)

## Context

The #124 fix made the *message* durable before it reaches the wire: a QoS 1/2 delivery to
a persistent subscriber survives a broker crash and is replayed on resume. What is not
durable is the **packet id it was in flight under and its acknowledgement phase**.
`Hub::inflight` holds `PendingOut { message, state, offset }` in memory; after a restart
the message is replayed under a **fresh** id.

For QoS 1 that is spec-legal and harmless: the redelivery carries `DUP` and at-least-once
allows a duplicate.

For QoS 2 it breaks exactly-once in precisely the window it is bought for. A subscriber
that has already PUBRECed under the old id cannot match the redelivery — its dedup window
keys on the packet id — so the application sees the message twice. Exactly-once currently
holds across a *client* reconnect but not across a *broker* crash. The README's
Limitations section says so.

The inbound direction already has the durable shape this needs: `record_received` /
`clear_received` / `received` on `SessionStore` maintain the incoming QoS 2 dedup window,
and that state replicates with the session. The outbound equivalent does not exist.

## Decision

### 1. Persist outbound in-flight state for QoS 2 only

`SessionStore` gains the outbound mirror of the inbound window:

- `record_outbound(client, packet_id, offset, phase)` — written when the id is allocated
  (phase `AwaitingPubRec`) for a QoS 2 delivery
- `advance_outbound(client, packet_id, phase)` — on PUBREC (phase → `AwaitingPubComp`),
  i.e. "PUBREL territory": the subscriber has the message; only the release handshake
  remains
- `clear_outbound(client, packet_id)` — after PUBCOMP and durable queue retirement
- `outbound(client) -> Vec<(packet_id, offset, phase)>` — read at session restore

QoS 1 deliveries are **deliberately excluded**: a fresh-id `DUP` redelivery is what
at-least-once means, and persisting ids for it would buy nothing while doubling the write
surface. This keeps the added cost proportional to actual QoS 2 traffic, which is the
traffic that asked for exactly-once by name.

### 2. On by default — correctness is not an opt-in here

The alternative — a `strict_qos2` flag, off by default — was considered and rejected.
This broker's headline is that an acknowledged fact survives; QoS 2 is the protocol's
spelling of "I will pay for exactly-once". A default where exactly-once quietly means
"unless the broker restarts" is the kind of asterisk this project exists to remove, and
the cost lands only on QoS 2 flows, which are rare and already the slow path (a
four-packet handshake). If measurement (below) shows the cost is unacceptable, the
fallback position is a flag to *disable* it — loudly — not one to enable it.

### 3. Restore reconstructs the handshake mid-phrase

On session resume after a restart:

- entries in `AwaitingPubRec`: resend the PUBLISH with `DUP` under the **original** id
  (the subscriber may or may not have seen it; its dedup window matches the id either way)
- entries in `AwaitingPubComp`: send **PUBREL** under the original id — never a second
  PUBLISH, because the subscriber holds the message and is waiting for release
- the packet-id allocator seeds itself past every restored id, so a new delivery cannot
  collide with a restored one

### 4. Measured before merge, in the existing harness

The per-delivery cost is one additional durable write at allocation, one at PUBREC, one
delete at PUBCOMP, on QoS 2 flows only. The delta is recorded in the delivery
document (T5). **Measured 2026-08-11**: the QoS 2 persistent-durable lane roughly doubles
in wall time (dev-grade, single machine), the QoS 1 control lane is unchanged, and the
verdict is **defensible — Decision 2 stands**. One correction to the original plan here:
the comparative bench lane runs durable-off with clean sessions, where this code never
executes, so measuring there would have reported a zero delta without running the code. A
dedicated harness exercising exactly the changed path was used instead.

### 5. Schema

Pre-1.0: the session-store schema changes freely (ADR 0039 applies from 1.0.0), so the
outbound table is added without a version bump, matching the standing decision that all
planes reset to schema 1 at first release.

## Acceptance

`crates/mqttd/tests/inflight_durability.rs` gains the QoS 2 shape from #130: subscriber
PUBRECs, broker SIGKILLed, and on resume the subscriber receives **PUBREL for the id it
already knows** — not a second PUBLISH under a new one. A companion case covers the
`AwaitingPubRec` phase (crash before PUBREC arrives → PUBLISH redelivered with `DUP`
under the original id).

## Tasks

| id | title |
|----|-------|
| 0057-T1 | `SessionStore` outbound in-flight table: record / advance / clear / read, replicated with the session |
| 0057-T2 | Hub wiring: write at allocation and PUBREC, clear at PUBCOMP, fail closed with the ack withheld when the write fails |
| 0057-T3 | Restore: rebuild `pending` from the table, resume at PUBLISH+DUP or PUBREL under the original id, seed the allocator past restored ids |
| 0057-T4 | The SIGKILL acceptance test, both phases |
| 0057-T5 | Measure the QoS 2 delta in the bench lane; record it; revisit Decision 2 if indefensible |
| 0057-T6 | Remove the Limitations entry the fix retires — the README claim and the code must change together |

## As delivered — 2026-09-07: the completion order was the hole (issue #533)

This ADR's Acceptance already required the invariant: *"on resume the subscriber
receives PUBREL for the id it already knows — not a second PUBLISH under a new
one."* The implementation did not hold it. `pub_comp` retired the durable
outbound id BEFORE truncating the queued delivery, so a crash between the two
left the entry in the log with its id record gone — and the restore, which
resumes only offsets it still finds in the log, had nothing left to suppress. A
subscriber that had already answered PUBCOMP was re-sent the message as a FRESH
publish, `dup=false`, under a new packet id it could not dedup against.

That is a duplicate at `QoS` 2, and it was NOT covered by the tolerance the
neighbouring designs lean on: `SessionStore::ack`, ADR 0074 Decision 2 and the
`truncate_acked` comment all scope replay tolerance to `QoS` 1 in those words,
which is precisely why `QoS` 2 was carved out of ADR 0074.

**The fix is the order, not a schema.** The durable id record must OUTLIVE the
queued delivery. `pub_comp` now truncates first and clears the id second, and
skips the clear entirely when the truncate failed. A crash in the remaining
window leaves an id record whose message has left the log — a state
`finish_attach` already handles and this ADR already priced in: released phase
sends the spurious PUBREL, the subscriber answers PUBCOMP (MQTT-4.3.3), and the
unconditional clear retires it. A tolerated extra PUBREL in place of an
unrecoverable duplicate.

Evidence: `hub::a_completed_qos2_delivery_does_not_replay_when_the_truncate_is_lost`,
mutation-proven — under the old order it returns pkid 1025 against the original
1. Its control, `..._when_the_truncate_lands`, passes both before and after, so
the window is the cause rather than restore-replays-in-general. The oracle
asserts IDENTITY, not silence: nothing, a bare PUBREL, or the same message under
its ORIGINAL id with DUP are all legal recoveries; a different id is not.

**Compatibility: patch-level, no break.** No API, wire, storage-schema or config
change — the durable format is untouched and the ordering is node-local, so
there is no version-skew or rollback implication under ADR 0039. The only
client-visible difference is that a crash in this window now yields a spurious
PUBREL (spec-legal, MQTT-4.3.3) where it previously yielded a duplicate PUBLISH
(a `QoS` 2 violation).

At that point the quorum-replicated backend and clearance-failure boundary
remained unexercised. Those follow-ups moved to #577 (0057-T8), rather than
being silently closed with #533.

## Completion retirement amendment — #577

Ordering alone is insufficient: a successful prefix no-op says nothing about
retirement of a later completed delivery. The ID must remain reserved until a
**successful durable prefix covers its own offset**, then its metadata clear
succeeds. Failed writes never advance the durable watermark. Repeated PUBCOMP
is not evidence that an unknown ID is an orphan.

- `CompletedQos2` retains completed deliveries in the quota/ID reservation until
  retirement. The sweep retries failed queue/ID writes without another client
  packet; the subscriber owes nothing after PUBCOMP. Orphan clearance retries too.
- `SessionStore::ack_durable` / `ReplicatedLog::truncate_durable` establish full
  retirement durability. Clustered retirement requires a write quorum even if
  a previous lazy truncate already changed local state. Local redb uses immediate
  durability. Ordinary QoS 1 `ack` / `truncate` remain lazy.
- Restore refuses an unreadable outbound-ID snapshot before admitting the
  connection. All recovered IDs are reserved before replay allocation; matched
  offsets pin the prefix, and unmatched IDs also pin it until resolved. Absence
  from the bounded replay window is not proof of absence from storage. Orphan
  clearance verifies prefix absence and establishes durable retirement first.
- Session metadata read-modify-write operations are serialized per client within
  the shared `ReplicatedSessionStore`. Otherwise clearance of one ID could erase
  a concurrently recorded ID or phase. Weak lock entries are pruned; unrelated
  clients do not share an async I/O lock. This is not a substitute for the log's
  owner/epoch fencing, nor a cross-instance transaction mechanism.

**Compatibility differs from the #533-only repair above:** no wire, disk-schema,
config or state-path change, but these are stronger public backend contracts.
Their defaults fail closed for implementations that do not support durable
retirement. Custom stores/logs must implement or delegate them. Older binaries
remain format-compatible but do not acquire these correctness guarantees merely
by sharing a cluster; rollback reintroduces their completion hazards.

Evidence is in `hub/tests/qos2_retirement*` (14 cases) and
`mqtt-storage/src/logged/metadata_concurrency.rs` (two cases). Five deliberate
mutations are caught: lazy quorum retirement, premature clearance, pre-write
watermark advancement, completed-ID reuse, and missing restored-offset tracking.
The quorum fixture uses production group routing, cluster logs and redb replicas
with controlled transport/lease failures, not a real Raft/network HA experiment.
The local fixture closes/reopens redb. This does not establish general replay
pagination or stalled-store isolation: bounded replay can still require another
reconnect; QoS 2 storage awaits remain on the hub loop (#575/#405). ADR 0076's
amendments falsified default store sharding/linger; #403 is not a prerequisite
for that isolation work.

## QoS 1 redelivery marking — #1058 (2026-12-14)

The Context above says a QoS 1 redelivery after a crash "carries `DUP`". The queue replay
did not do that. `replay_entry` sent every queued entry through `send_to_client`, and
`send_qos_publish` built it with `DUP = 0` under a fresh id. Only the in-memory resume of
a client reconnect set `DUP`, and a restarted process, or a session's new owner, has no
such memory. The out-of-process harness found it (`cluster_proc` seed 5, history-check
check 5). In both of the issue's shapes the subscriber got a message again with `DUP = 0`:
once after the owner was killed, once after a rehome.

**Decision.** The hub keeps, for each session, the highest queue offset whose send
history it cannot vouch for (`Inflight::unknown_through`). A `QoS` 1 entry at or below it
goes out with `DUP`, under a fresh id as before. The bound works like this:

- It starts at the top when the hub creates the record for a session it did not create:
  one restored at startup, inherited, or resumed after a move.
- It comes down to just below the first entry the hub appends for the session itself
  (`note_own_append`, at the lane's `Stored` completion). From that entry on, the hub sent
  the entry, parked it, or left it to its own replay, so it knows what happened to it.
- It is `None` for a session the attach created, whose queue was empty.
- It rises to cover a takeover re-delivery or re-route the hub appends (#784, an append
  that skips a session already holding the publish). Such a copy is of a publish another
  node may already have handed to the client before it died.
- It goes back to the top at an attach under an epoch of the session's group lease other
  than the one it was last vouched under. A lease's epoch is minted only when the group is
  assigned, never on renewal. So a changed epoch means the group may have been elsewhere
  in between, and that owner's sends are not in this memory. The durable driver pushes
  the epochs with the owner map (`Placement::set_lease_epochs`).

The history lives in memory only. It costs no write, and one placement read per attach.
`QoS` 2 needs no change: an entry sent under a recorded id resumes from that record with
`DUP`, and an entry with no record was never sent, because the record is cleared only
after the durable prefix covers the entry (#577 above).

**Rejected.** Two alternatives were weighed.

- The issue's option 1, a lazy durable "sent watermark" written with the truncation
  write. That write is driven by acknowledgements, so the watermark misses every send
  after the last write that landed. In shape A of the issue, the lost write is that
  acknowledgement's own truncation, so the watermark would have been lost with it.
- Outbound-id records for `QoS` 1. They were rejected for the cost reason in §1, and that
  reason still holds.

**Consequences.** A message that was never sent can arrive with `DUP` after a restart or
a move: one queued while the client was offline, before the restart, say. MQTT allows
that: `DUP = 1` means "this might be a re-delivery" [MQTT-3.3.1-1]. On the node that
queued it, with no restart and no ownership change in between, such a message still
arrives with `DUP = 0`. So does every message the hub appends and sends itself. The id is
still fresh, so [MQTT-4.4.0-1]'s "original packet identifier" is still not met for
`QoS` 1 across a crash, as §1 decided.

**Residuals.** Two remain.

- A node that is not the session's owner can serve the session locally, if it cannot
  relay the connection to the owner (ADR 0005). Meanwhile the owner stays alive and keeps
  its memory. When the owner later replays entries that node sent, they go out with
  `DUP = 0`, unless the ownership epoch changed in between.
- Entries a restarted hub queues for an offline session before that session's first
  reconnect are marked too. The hub keeps no record for a session until it attaches,
  so it cannot vouch for them. This errs on the conservative side, and it is legal. So
  does a takeover re-delivery's mark, which covers whatever the hub queued below it.
- Found in review and not caused by this change: a write-elision fallback could land
  while the session was re-attaching. Then the attach's replay sent a second copy of a
  delivery the resume had just re-sent under its original id. Fixed under #1275 (ADR 0089
  Amendment 5).

**Evidence.**

- `hub/tests/replay_dup.rs`, seven cases. A second hub over the same store stands in for
  the restarted process or the new owner. Two cases cover a lease moving in the session's
  own group and in another group, and one covers a takeover re-delivery.
- `durable_node.rs`: `the_driver_pushes_each_groups_lease_epoch_with_its_owner`.
- `tests/inflight_durability.rs` now asserts `DUP` on the redelivery after a `SIGKILL`
  and restart, with write elision off and on.
- Nine mutations are caught. The DUP flag removed at the send; own appends not lowering
  the bound; the lease epoch never resetting it; every resume resetting it; a new record
  vouching for everything; the attach not settling the history; a re-delivery vouched
  for as a first delivery; the cluster-wide ownership epoch in place of the group's; the
  driver pushing no epochs.
- Two mutations survive because they are equivalent. `None` for a created session is
  equivalent to the top lowered at its first own append, since its queue holds nothing
  older. The `QoS` 1 test at the send is equivalent too, since `QoS` 0 and recorded
  `QoS` 2 never reach that line.

Not shown: the cross-node shape B under the harness (seed 5's steps belong to #1055),
and a cluster run of any kind.
