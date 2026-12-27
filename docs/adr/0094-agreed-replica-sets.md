# ADR 0094 — Agreed replica sets: the lease group names a group's copies, and a new owner reads the old ones first

- **Status:** Proposed
- **Date:** 2026-12-27
- **Deciders:** project maintainers
- **Delivery:** [docs/delivery/0094-agreed-replica-sets.md](../delivery/0094-agreed-replica-sets.md) — plan, progress, and changelog
- **Issues:** [#1030](https://github.com/mbilling/fss-mqtt-broker/issues/1030)
- **Related:** [ADR 0006](0006-consensus-and-replication.md) (the epoch fence and the
  argument this record corrects), [ADR 0007](0007-durable-store-integration.md) (leases
  driven by the lease group's leader), [ADR 0043](0043-elastic-cluster-resize.md) (replica
  sets are not committed; caught-up stamps), [ADR 0073](0073-scale-out-durable-ownership.md)
  (a lease has no time in it), [ADR 0080](0080-replication-factor.md) (the factor change
  and its joint rule), [ADR 0042](0042-durable-plane-stress-harness.md) (acked
  durability), [ADR 0058](0058-one-dot-zero-stability-contract.md) (rolls in both
  directions, no format change in a patch),
  [ADR 0087](0087-delivery-across-a-false-dead-verdict.md) (which cannot be stronger than
  the store's commit)

> **Written 2026-12-27** from three failing tests and from reading. Three designs were
> written independently, each was attacked by a reviewer who looked for a schedule that
> breaks it, and this record is the one that held, with the repairs the attacks found.
> **Nothing of the design is built or run.** Every statement about the design below is
> an argument from reading the code, not a measurement. Four decisions are the
> maintainer's. The first was taken on 2026-12-27; three are open: see "Open decisions".

## Context

### What goes wrong

Two owners can acknowledge appends to one log at the same time. After the heal one side's
are gone. Three tests show it on today's code
(`crates/mqtt-cluster/src/cluster_store/tests/partition.rs`, five nodes, each with the real
store, cut two against three):

- **Replication factor 3, the holder keeps one more replica on its side.** The holder
  acknowledges offset 2 with two of its three copies. The other side takes the group over
  with the third copy and acknowledges offset 2 as well.
- **Replication factor 2, both replicas on the smaller side.** The larger side holds no
  copy. Once the lease group has dropped the two nodes from its membership, it recovers
  the log as empty and acknowledges offset 1, which was acknowledged before the cut.
- **After the heal** the new owner's log holds offset 1 only. The append the cut-off
  holder acknowledged is not in it. Nothing re-appends it.

Five nodes cut two against three is the smallest cluster with every default. Three nodes
are safe: the side without a lease quorum is one node, and the write floor refuses a set
of one.

### Why the fence does not stop it

A lease is a holder and an epoch. A replica refuses any write below the highest epoch it
has accepted. ADR 0006 argues that a holder that lost its lease "cannot reach quorum":
the new holder has written to a majority, and any two majorities share a member.

That holds when both epochs count their acknowledgements over **one** replica set. They
do not have to:

- **Replica sets are not agreed.** Consensus holds a group's holder and epoch, one
  cluster-wide replication factor and the lease group's membership. Each node computes a
  group's set from its own gossip view. ADR 0043 says so: "Replica sets are not
  committed".
- **A holder re-forms its set by itself**, at the same epoch, once its gossip buries the
  far side.
- **A new owner recovers from its own set.** A quorum of answers and one complete copy
  are enough, and nothing from the old set is asked for. With no old replica on its side
  it is refused only until the lease leader drops the buried members; then every copy is
  empty and it recovers an empty log.
- **A takeover's read does not fence.** A replica's fence rises only when the new owner
  first writes to it.
- **Nothing on the write path** asks the lease leader, a clock or an expiry.

So the cut-off holder's write quorum and the new owner's recovery read can be disjoint.

### What a time limit would not fix

A lease that expires, or a check with the lease leader before each acknowledgement,
stops the old holder. Neither changes what the new owner reads. What the holder
acknowledged before it stopped can sit only on copies the new owner never asks. The
recovery rule is the second half of the defect.

### What the project promises

The glossary says the durable plane is CP: "the side of a partition without a quorum
refuses new durable writes". ADR 0042 holds the plane to acked durability across an owner
crash, a takeover, a follower's loss and a full restart; a partition is not in its list.
The release notes of 1.2.0 and 1.3.0 list this defect as a known limit, and 1.4.0
carries it over.

## Decision

### D1 — The lease group agrees each group's replica set

The lease state machine holds, per placement group, next to the holder and the epoch:

- **the set** that epoch counts its acknowledgements over, holder first;
- **the chain**: the earlier (epoch, holder, set) entries whose acknowledged appends are
  not yet shown to be carried forward;
- the epoch the present holder's tenure began at.

It also holds the nodes' names, because the lease group's membership stores ids only and
the id-to-name table is process memory today.

A set never changes within an epoch.

### D2 — When an append is acknowledged

All of these hold:

1. This node's applied lease state names it the group's holder at epoch `e`, with the
   agreed set `S`. The set comes from the lease state, not from gossip.
2. The takeover of D4 is complete for the key at `e`.
3. **The holder's own copy holds the append durably.** Today it is only counted, so two
   followers can carry an acknowledgement without it.
4. A majority of `S` accepted it at `e`, the holder's copy among them.

The hot path gains nothing beyond the local read it has. No clock, no call to the leader.

Rule 3 is what lets a live holder change its set from its own copy alone. It is open
decision O4.

### D3 — Only the lease leader changes a set

A set changes by one committed entry, which always mints a new epoch and pushes the
entry it replaces onto the chain. A holder never re-forms its set.

The leader's gossip view decides liveness and preference only. Safety does not rest on
it: D4 enforces the read rule whatever the leader proposed.

- The leader proposes a change only when the members it sees alive can read every set in
  the chain (D4). Otherwise it holds the group: the lease stays where it is.
- Holder dead: the highest-ranked live member of the set takes over.
- A member dead, a spare alive: the same holder, a new set, a new epoch.
- Rebalancing, a factor change and a decommission move a group only when its chain is
  empty and every member of its set is alive.
- With no lease leader there is no set change.

### D4 — A new owner fences, then reads, the old sets

Before a holder at epoch `e` serves anything in a group:

1. **Fence.** It asks every member of its own set and of every set in the chain to raise
   its fence to `e`. A member answers after the fence is on disk, through the same writer
   its replicated writes go through, so every write queued before the fence is in what it
   then reads, and every write after it is refused.
2. **Who must answer.** For every entry of the chain: its holder, or every other member
   of its set. With D2 rule 3 those are exactly the sets without which that epoch could
   not have acknowledged anything. Only a copy that vouches counts: one that was filled
   by a completed hand-over and has not lost its store since.
3. **If they do not answer, the group is refused.** Never an empty log.
4. **Per key, on first touch:** read the key from the fenced members, merge, re-commit
   at `e` to the holder's copy and a majority of the new set, then serve.
5. **Carry and seal.** In the background the holder takes over every key the fenced
   members listed. When all are carried, the lease leader commits a seal and the chain
   empties.

A takeover that dies half way acknowledged nothing at its epoch for a key it had not
finished. Its entry stays in the chain, and the next holder reads it too.

### D5 — A fence never falls, and a copy that lost its store stays silent

- A replica's fence for a group only rises. Today one path assigns it and can put an
  older value back (found while writing this record; see D8).
- A replica also refuses a write below the epoch at which, by its own applied lease
  state, the group's present tenure began.
- A store that does not hold a fence for every group accepts nothing until its lease
  state has caught up to a point it heard from the lease leader after it started.

As built on 2026-12-27 (the last two; off until the gate of D7 turns them on):

- **The floor is the epoch the group's lease was last minted at.** That is all the
  lease state holds for a group until D1 adds the start of the tenure, and a lease is
  minted again for its own holder by a factor change and, rarely, when two leaders
  propose the same assignment. So the floor is the start of the present tenure or later.
  It refuses a deposed owner, and a rightful one only until that owner has applied the
  re-mint of its own lease: its next apply of the lease log, or as long as it is cut off
  from the lease leader. A factor change re-mints every group at once, so an owner that
  is behind on it gets no quorum for any group meanwhile; the fence raise of ADR 0080
  does the same to it today, a second later.
- **The barrier fills the fences when it lifts, and leaves a mark.** A store only ever
  got a fence for a group it took a write for, so nearly every healthy store lacks some,
  and counting them says little: the fence raise of a replication-factor change writes
  one for every group. So when the barrier lifts, every group without a fence gets one,
  at its lease's epoch, and the store gets one row more, a fence for a group number no
  group has. A store with that row and a fence for every group was filled and has kept
  its rows; any other starts barred. That is a store that lost its rows or one of its
  files, and once, a store that has not been opened with these rules on. An older
  release reads the row and makes nothing of it. The fence raise of a factor change
  waits for the lift, so that the fill finds no fence below a lease's epoch.
- **The point is a commit this process heard**, made under the lease leader it follows.
  A single node hears its own first commit. If the node follows another leader by the
  time it has applied that far, it starts over. It is not a point a quorum confirmed
  when the node asked; see what this record does not fix.
- **The node's own writes are held too**, and a node behind its barrier reports not
  ready.

### D6 — A group whose copies cannot be read waits

A group whose old copies are cut off or destroyed is refused: publishes to its sessions
get no acknowledgement, and the group is named on `/statusz` and counted by a gauge.

The ways out: a node returns with its disk, or an operator runs a command that names the
lost nodes and accepts the loss, which is logged per group. Nothing does this by itself.
This is open decision O3.

### D7 — The gate, and the way back

- A new peer protocol version marks a node that understands agreed sets.
- Nothing new is proposed, sent or stored until every member speaks it and the setting
  is on. Until then a cluster behaves as today, defect included.
- **Arming** is one committed lease entry. From that entry on, a release without this
  record cannot read the lease state. It refuses to start; it does not corrupt anything.
- **Rolling back after arming needs one step first**: disarm. The leader waits until
  every chain is empty, commits an entry that puts the lease state back in the old shape,
  and each node drops the lease-log entries an older release cannot read. A node then
  reports that a rollback is safe.

Whether arming is on by default is open decision O2.

### D8 — Three defects found on the way, each fixed by itself

They exist today, were found by reading, and need their own failing tests first. None
changes a format.

1. **A fence can fall.** One step of the batched apply assigns a group's fence where it
   should take the maximum. Two writes come from outside the shard writers and can land
   between a batch's decision and its apply: the fence raised for a factor change, and
   the collection's delete of a copy. The fix: both wait for the batches under way.
2. **A takeover that dies half way can cost acknowledged entries.** It re-tags a key's
   entries lowest first. A copy left with a new tag below old ones reads to the next
   merge as a stale tail, and the merge cuts it. The fix: re-commit from the top down, on
   the owner's copy and on each follower, so that no copy ever holds a new tag below an
   old one. The merge rule stays as it was, and a node of an older release that merges
   reads such a copy correctly too. Where the rules of D5 are on, a follower is sent the
   top entry by itself first, and nothing below it unless it took that one: a copy
   behind its barrier refuses, and takes writes a moment later.
3. **A replaced log still answers.** A caller that holds a group's old log after it was
   rebuilt can be acknowledged at an offset the new log then writes again, and so can an
   append that was under way on it. The fix: the old log gives out no offset; before the
   new one reads a key, what the old one has under way for it is waited for, for a
   bounded time, and then refused; and the new log's tags start above the old one's.

As built on 2026-12-27, items 2 and 3 are the second attempt at each. The first sent a
key's top entry alone and changed the merge rule to keep what lies below a later high
tag; its review found a log it refused for ever, a case it still lost, and entries of
two owners it served side by side. The first attempt at item 3 refused every append
under way; its review found that a Will, which nobody sends again, was then lost.

## What each side of a cut can do

Five nodes, `X A | C D E`, the lease leader on the larger side, holder first. `T` is the
Dead verdict plus one tick and one commit.

| Factor | Set | The holder's side | The other side |
|---|---|---|---|
| 2 | `X A` | goes on acknowledging | refused until the heal (today: starts the log over) |
| 2 | `X C` | refused for the whole cut | after `T`, `C` holds, reads its own copy, serves |
| 2 | `C X` | — | `C` pauses until `T`, then serves with a new second copy |
| 3 | `X A C` | goes on acknowledging | refused until the heal (today: both acknowledge) |
| 3 | `X C D` | refused | after `T`, `C` holds and reads `C` and `D` |
| 3 | `C X A` | — | `C` pauses until `T`, then moves the set from its own copy |
| 3 | `C D X`, `C D E` | — | no pause |

A single crash:

- **Factor 2, the holder dies:** the other copy takes over from its own copy, in about
  today's time.
- **Factor 2, the replica dies:** the holder pauses until the leader commits a new
  second copy. Today the holder re-forms the set by itself; this now needs a lease
  leader.
- **Factor 3, the holder dies:** a survivor takes over after reading both survivors.
- **Factor 3, a replica dies:** no pause.

## Why it is safe

An argument from reading, not a proof.

For one group the lease log gives epochs in order, each with one holder and one set. An
acknowledged append at an epoch was accepted by that epoch's holder and a majority of
its set.

1. Before a new holder serves a key it has fenced, and got answers from, the old holder
   or every other member of the old set, for every entry in its chain.
2. After that, the old epoch can acknowledge nothing: every acknowledgement needs the
   old holder and a majority, so it needs a member that is now fenced.
3. Everything the old epoch acknowledged before is on a fenced member, which the new
   holder reads after the fence.
4. If the new holder cannot get those answers, it serves nothing and the old holder goes
   on. One owner either way.
5. Nothing in this depends on time, on gossip or on the leader's view. A partition, a
   one-way cut, a false Dead verdict or a restart can only decide whether the members
   answer.

Loss then needs every such member of some unsealed set destroyed, or the operator's
command.

## What it costs

- A group whose old copies are cut off is refused on the side that cannot read them,
  until the heal. In a two-against-three cut that is some groups on the larger side.
- Every set change needs a lease leader. A replica's death at factor 2 pauses its groups
  until the leader has committed a new set.
- With D2 rule 3, a slow or failing disk on a holder stalls its groups at factor 3.
- After every set change the holder takes over every key of the group once.
- A rollback after arming needs the disarm step.
- A node whose store lacks fences takes no write, its own included, until it has heard
  the lease leader. After a full restart of such stores nothing durable is written
  until the lease group has a leader; today a holder goes on from the lease state on
  its disk.
- D8's re-commit from the top down writes the top of a log first. A copy that lacks an
  entry below it, one that only a single other copy held and that was never
  acknowledged, has a hole there until the next write. Two owners in a row that each die
  inside that one write, and then the loss of the single holder, leave every copy with
  the hole, and the key is refused until that holder returns. Nothing acknowledged is
  lost. On a follower the same hole can stay if one of its writes fails and the next
  ones do not. A follower can also take the top entry of a re-commit, lose the next
  frames and take later ones, over a link that came back in between; it then holds new
  tags below old ones, the shape the fix avoids, until the owner tries again. One frame
  for a whole re-commit, applied whole or not at all, would end that; it is a change to
  the wire.
- With the rules of D5 on, a takeover's re-commit, and a catch-up, cost one more round
  trip to each follower: the top entry goes out by itself and is answered before the
  rest.
- It is the largest change to the durable plane since ADR 0080, in its most delicate
  code: the lease state machine, the store's routing and recovery, the re-commit and the
  merge, and the leader's assigner. It needs a multi-node test harness over the real
  lease group, which the crate does not have.

## What it does not fix

- A cluster that is not armed keeps the defect: during the roll, with the setting off,
  and after a disarm.
- Promises made on one copy: the `Local` durability tier, and a set of one.
- A holder that has not learned it lost its lease still serves reads of keys it had
  recovered, and a client can be attached on both sides of a cut.
- A key that is removed and created again: a removal is best effort and a truncation
  mark carries no epoch.
- A data directory restored from an old backup.
- A store that lost its fences and has heard only a lease leader that has lost its
  quorum, by the time it has applied that leader's commit. That leader goes on reporting
  its old commit, and the store opens on it. Asking the leader for a point that a quorum
  confirms needs a request the mesh does not carry; the protocol version of D7 can carry
  one.
- A lease leader of a release before 1.4.0. Its older openraft lets a restarted leader
  go on under its old vote and report the commit it had applied, which can be below what
  it had committed. The rules of D5 may come on only where every member runs 1.4.0, which
  the gate of D7 requires anyway.
- A founder that lost its data directory. It founds a lease group of its own and lifts
  its barrier on its own word. The readiness quarantine for a refounded node is the
  defence there.

## Open decisions

**O1 — Which release carries it. Decided 2026-12-27: 1.4.0.** It changes the lease
log's format, so it cannot be a patch release (ADR 0058). The choice was between 1.4.0
shipping with D8's three fixes and the known limit, and 1.4.0 waiting for all of it. The
maintainer decided that every fix is released in 1.4.0, D8's three first. The
recommendation had been the other option. 1.4.0 therefore waits for this record, and so
for O2 to O4.

**O2 — On by default, or opt-in at first.** Opt-in in its first minor keeps "rolling
back needs nothing" true unless an operator chose otherwise, and by the time it is the
default the previous minor understands it. On by default protects sooner and makes the
disarm step part of every rollback. Recommended: opt-in first.

**O3 — A group whose copies are all gone.** Refuse it until an operator accepts the
loss, or start it over by itself after some minutes. A timer brings the defect back for
every cut that outlasts it. Recommended: refuse, with no timer.

**O4 — The holder's own disk in every acknowledgement at factor 3.** With it, a live
holder replaces dead followers from its own copy and a takeover reads the old holder
alone. Without it, any two of three carry an acknowledgement as today, a takeover needs
two of the three old members, and a group whose two followers die waits for one of
them. At factor 2 nothing changes either way. Recommended: with it.

## Alternatives

- **A lease that expires, or a check with the lease leader before each
  acknowledgement.** Does not close it alone: see Context. It also puts clock rate, or a
  round trip to the leader, into every durable acknowledgement.
- **Sets drawn from the lease group's membership instead of gossip.** Not enough as
  written: the leader drops dead members on its side while the cut-off side keeps the old
  membership, and the two sets come apart again.
- **Sets recorded with requests an older release can decode** (reserved group ids in the
  lease map), so that no rollback step is needed. It fails open: an epoch whose records
  do not line up runs by today's rules, and a rollback followed by a second upgrade
  loses acknowledged appends in a way its reviewer could not repair inside the lease map.
- **No agreed sets: fence every member and read all but one before any takeover.** Its
  premise, that every acknowledged append is on two copies, is false for a cluster grown
  from one node. Two unreachable members would stop every takeover in the cluster.
