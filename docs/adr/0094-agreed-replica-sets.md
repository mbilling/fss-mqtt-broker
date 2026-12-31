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
> **Of the design, the node's side is built; apart from the fixes of D8, none of it
> runs in the broker:** the fixes of D8, the rules of D5, the lease state of D1, and
> the store's and the copies' side of D2 and D4, which is the write rule, the
> takeover, what vouches for a copy, the writer's gate, the carry with its record and
> the emptying of copies. Each says so under "As built". The leader's side (D3) is
> built too, the planner's rule and its task, and runs only where copies are guarded,
> which no broker does; a harness of real nodes over the lease group shows it, with
> three of its cases still to write (task T9). What an operator sees and asks for (D6)
> and the gate that arms (D7) are not built. Every
> other statement about the design below is an argument from reading the code, not a
> measurement. Four decisions were the maintainer's. The first was taken on
> 2026-12-27 and the other three on 2026-12-28: see "The decisions".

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
- **the chain**: the earlier (epoch, set) entries, holder first, whose acknowledged
  appends are not yet shown to be carried forward;
- the epoch the present holder's tenure began at.

It also holds the nodes' names, because the lease group's membership stores ids only and
the id-to-name table is process memory today.

A set never changes within an epoch.

As built on 2026-12-27 (dormant: nothing proposes these requests before the gate of D7):

- **Armed or not.** The state holds all of this only while it is armed. Not armed, it is
  byte for byte what 1.3.0 wrote. Armed, its bytes begin with a marker no lease table
  can begin with: a release without this record fails on the first thing it reads, and
  never takes an armed state for a smaller one.
- **Four requests**: arm, change sets, seal, disarm. Each says what it was decided
  against. An arming and a disarming name the epoch counter, a set change names the
  group's epoch. Epochs are never minted twice, so a request that arrives late, or
  twice, or from a leader that looked at an older state, changes nothing. A group
  moves once in one request: every epoch on a chain is one a holder could have served
  at.
- **What arming does to a running group.** One entry carries a set for every leased
  group. Every lease is minted again under its holder, and the lease it replaces goes
  onto the group's chain with the set the entry gives. That entry is the one that is
  not agreed. Its epoch ran by today's rules, under which the holder forms its set by
  itself and its own copy is one vote among the others; the set is the lease leader's
  reading of it. The state marks the entry: its epoch is at or below the arming point.
  D4 says how it is read.
- **The tenure.** Arming starts none: the start is the epoch the lease had. So it is
  exact only for a tenure that began while armed. A change of the holder's own set
  keeps it, another holder starts one, and a node that gets a group back starts a new
  one.
  What reads the start is the floor of D5 and the number the hub knows a session's
  group by, which says that the group was given out again. The retained token and the
  token of a session export take the lease's epoch, which a change of the holder's own
  set raises too: they need only that it never falls.
- **A set never changes within an epoch, within one armed period.** A disarming mints
  nothing, so an epoch that had an agreed set goes on without one.
- **A chain is bounded.** A change that keeps the holder is not applied once the chain
  holds 16 entries, whatever made them, and no change is applied once it holds 32. A
  full chain holds the group (D6). The higher limit for a change of holder is the way
  out for a group whose members were replaced faster than its holder could carry:
  another holder can still be given it.
- **Names.** The state names the nodes its sets and chains mention, and no other. A
  name comes in the entry with the set that first uses the node and goes with the seal
  that removes the last mention. One name to a node and one node to a name: a node that
  returns under another certificate name is another node. Every member of a new set
  comes with its name, a node the state names already too, and a name that differs
  from the one the state holds for that id stops the whole request: so a node whose id
  collides with a named one cannot enter a set, as long as the leader sends the node's
  own name. The state stores a pair as given and does not compare a name with its id.
  Whoever turns the stored names back into nodes checks that: the store when it makes a
  group's grant, the node's driver when it hands the owners and the sets to placement,
  and the read of the carry's records. A member whose name fails the check counts for
  nothing.
- **The replication factor.** The requests of ADR 0080 do nothing to an armed state:
  its joint phase counts over sets that nobody agreed on. An armed cluster cannot
  change its factor until the factor change on agreed sets exists, which has to come
  before anything arms. A cluster armed with no lease founds its factor before its
  first set.
- **The limits are part of the format**: 256 groups, 7 members, the two chain limits,
  1024 names of at most 255 bytes. Two builds that differ in one would apply the same
  log differently, so changing one goes through the gate.

### D2 — When an append is acknowledged

All of these hold:

1. This node's applied lease state names it the group's holder at epoch `e`, with the
   agreed set `S`. The set comes from the lease state, not from gossip.
2. The takeover of D4 is complete for the key at `e`.
3. **The holder's own copy holds the append durably.** Today it is only counted, so two
   followers can carry an acknowledgement without it.
4. A majority of `S` accepted it at `e`, the holder's copy among them.

The hot path gains no clock and no call to the leader: it reads the node's own applied
lease state, as it does today.

Rule 3 is what lets a live holder change its set from its own copy alone. It was
decision O4, and is taken: the rule holds.

**As built, 2026-12-28, off in the broker.** A group's log over an agreed set counts a
write only when the holder's own copy took it, and puts that copy first: a write it
did not take is sent to no follower. That goes for every write the log counts: an
append, a takeover's re-commit with its fence and its truncation mark, a key's start
above a floor, and a durable truncation. The second half matters as much as the first.
A follower that held an attempt the holder's copy never took would hold a tag that the
holder's next life does not know and can give out again. The store keeps a group's
set and chain until the lease state moves.

### D3 — Only the lease leader changes a set

A set changes by one committed entry, which always mints a new epoch and pushes the
entry it replaces onto the chain. A holder never re-forms its set.

The leader's gossip view decides liveness and preference only. Safety does not rest on
it: D4 enforces the read rule whatever the leader proposed.

- The leader proposes a change only when the members it sees alive can read every set in
  the chain (D4). Otherwise it holds the group: the lease stays where it is.
- Holder dead: the first live member of the set, in the order the set is stored in,
  takes over.
- A member dead, a spare alive: the same holder, a new set, a new epoch.
- Rebalancing, a factor change and a decommission move a group only when its chain is
  empty and every member of its set is alive.
- With no lease leader there is no set change.

The building of task T8 showed what else the leader has to keep to (task T9; built since,
see "The planner's rule, as built"):

- A live member whose copy does not vouch for the group's epoch, because its store was
  lost or it was named before its barrier lifted, gets a new epoch: by a change of
  holder among the same members, since a change to the same set is refused.
- Only a node whose barrier has lifted is named.
- Before a group's first seal no node outside the set from before the arming is named,
  and never as holder: rows it holds from before can be neither emptied nor written on.
- A holder whose own copy is held for that reason (`own-copy-held`) is replaced, or the
  record of an earlier holder is sealed.
- The lease log goes on to every node a set or a chain names. A node that does not get
  it takes no append of a newer epoch.

### D4 — A new owner fences, then reads, the old sets

Before a holder at epoch `e` serves anything in a group:

1. **Fence.** Its own copy first, through the writer its own writes go through, and
   no frame at `e` leaves the node before that copy has answered. Then, for a key that
   its own copy cannot read by itself, the members of the earlier sets that have to be
   read. A member answers after the fence is on disk, through the same writer its
   replicated writes go through, so every write queued before the fence is in what it
   then reads, and every write after it is refused. The reader sends its read only
   after that answer: a copy does not order a read against the writes it has queued.
   The fence needs no message of its own. It is a truncation up to 0, which changes no
   data, at epoch `e`. The other members of the holder's own set are not asked: their
   fences rise with the first write at `e`.
2. **Who must answer.** For every agreed entry of the chain: its holder, or enough of
   the other members to meet every acknowledgement, which is all but half of the set,
   rounded down: both of two others, three of four, four of six. For a set of one, its
   holder. With D2 rule 3 an epoch could not have acknowledged anything without one of
   those answering. Only a copy that vouches counts.

   The holder's own epoch is read as well when its own copy was fenced at `e` already:
   an earlier life of the node may have acknowledged there. Its own copy is enough if
   it vouches; else every other member of its set. A copy that lost its rows says
   nothing by its fence, which is why the fence is read only from a copy that has its
   fences from the lease state (D5), and a touch before that is refused.

   The entry that arming put on the chain is not an agreed one (D1). Its holder alone
   does not vouch for it, because its copy was only counted. It is read from a majority
   of the set the chain names, each copy vouching. Or, when those that vouch are no
   majority, from every member of that set, once every one of them has answered after
   its fence, at least one vouches, and the copies that stand from before the arming
   (a filled store with a start below the first agreed epoch, stamped or not) meet
   every majority of the set: one of two, two of three, three of five. Then all of
   them are merged, entries and truncation mark alike, also the copies that do not
   vouch. That is the recovery rule from before the arming with its wait for every
   member made strict, and it is what lets a group of two go on when one member was
   hollow or unstamped at the arming: that member never makes up a majority, and
   nothing heals it while the group is refused. A copy that lost its store after the
   arming answers, and brings its mark, and is not one an acknowledgement is looked
   for on: at factor 3, two such copies beside one that vouches are refused, because
   an append only those two took is gone and nothing would say so. A member that
   does not answer still holds the group, one the lease state has no name for
   leaves only the majority, and a set in which no copy vouches is refused. No copy
   of the group is deleted before it is sealed.
3. **If they do not answer, the group is refused.** Never an empty log. The error is
   the one a recovery without a quorum gives, not the one for a group another node
   holds, which a scan takes for a clean skip.
4. **Per key, on first touch:** the witnesses of each entry are chosen among the members
   that count (for the entry from before the arming read by its second way, above:
   every member of its set), their copies are merged and no other copy is, and the result is
   re-committed at `e` to the holder's copy and a majority of the new set: first the
   key's truncation mark, then the entries, numbered above every tag of `e` that any
   copy read holds. Then the key is served.

   A witness gives what it took at its entry's epoch or later, from the earliest of
   them when it is the witness of several, and everything for the entry from before
   the arming. Every write carries its log's epoch, so nothing an epoch acknowledged
   is left out; what a node holds from an earlier time it was named is, and with it a
   key that was removed while the node was named nowhere.

   A truncation mark carries no epoch and is taken from a witness whenever it is from.
   A mark from an earlier time the node was named can so stand above a key that was
   removed and begun again meanwhile, and hide its entries. Two things stand against
   that (task T8, both built): a copy that is named again after a gap takes no write
   before it is emptied, and a removal under a chain that is not sealed leaves a mark
   the key's next life starts above. What stays open is under "What it does not fix".

   When there is nothing to read (the group's first lease, a sealed chain, or a chain
   that this life of the holder has carried: see "The carry", below), the key
   goes on above the truncation mark the holder's own copy holds for it, and takes no
   entry of an earlier epoch from that copy. A queue that was read to its end is a mark
   and no entry, and numbered from 1 again its next record would sit below that mark.
   What the copy holds of the key at the present epoch is taken: it is an earlier try
   of this very touch, whose re-commit reached the holder's copy and no quorum. The key
   goes on with those entries and numbers above their tags, or its next records would
   be given the tags of that try.
   A try that put only the top of its re-commit on the holder's copy left the top of
   the key and not the key; the key is then refused, since what lay below can no
   longer be read.
5. **Carry and seal.** In the background the holder takes over every key that its own
   copy or a fenced member lists. When all are carried, it writes a record under a key
   of the group that names its epoch. The lease leader reads the record from any member
   and commits a seal for the epoch the record names and no other. A seal names
   the group and the epoch whose holder carried, and removes the chain's entries below
   that epoch and no other. If a set change committed in between, the entry it put on
   the chain stays: the chain is empty afterwards only when none did.

A takeover that dies half way acknowledged nothing at its epoch for a key it had not
finished. Its entry stays in the chain, and the next holder reads it too.

**As built, 2026-12-28, off in the broker:** steps 1 to 4, in the store
(`cluster_store/takeover.rs`, and the rule in `cluster_store/agreed.rs`). What
"vouches" means, since task T8: a copy is judged by what it is, entry by entry, and
this node's own copy by the same rule as a member's. A member does not judge. It says
what its copy is with its read, each page and the facts under one lock of the copy, in
frames of their own under peer protocol 17: whether the store has its
fences from the lease state, the epoch the copy stands from (D5), the set its caught-up
stamp names, and whether the key is gap-free. For an agreed entry, and for the
holder's own epoch, a copy vouches when its store is filled and it stands from before
that epoch; a hole in the key does not count against it, since what an epoch
acknowledged lies on its witnesses between them. For the entry from before the arming
it vouches by a stamp that covers the entry's set, a start below the first agreed
epoch, and a gap-free key. For an agreed entry no gossip goes into it and no stamp: a
store that was lost and stamped again does not vouch for the epoch it was filled at.
For the entry from before the arming that holds for a store lost after the arming.
One lost and stamped again before it still vouches, as under today's rule, until the
group's first seal ("What it does not fix"). Its stamp is laid, shrunk and cleared by
the sweep, which under agreed sets goes by the set the lease state names ("The
catch-up sweep under agreed sets", below). A member on a
link below 17 gives no such read and does not count. It is sent the fence once, which
stops its old holder there as on any member, and is asked for no read: a read that
fails takes a member off the fenced ones, and it would be fenced again at every
touch. The first touch that finds it on a link that carries the read, having found
it on one that does not, fences it once more before it reads it: on the older build
a node that lost its store took writes before it had its fences back. The read frames from before are
answered as before, also by an armed node, for a reader that is not armed trusts their
verdict by the rules from before. A touch waits for a member only as long as its answer can
change the outcome, the keys of a group wait together, and a member whose link is up
and that does not take the fence, because it refuses it or does not answer, is asked
once and then left alone for a moment: half a second after a refusal that came at
once, a second after one the link gave up. Armed, a store asks the lease state who
holds a group before anything else, and placement, which follows gossip, not at all:
a holder that gossip has buried or does not name yet serves its group, and a node
that gossip names and the lease state does not answers as for a group another node
holds, which a scan of the sessions takes for a clean skip (choice 4 of task T8).
What that gives up is gossip as a second witness: a holder that is cut off and has
not applied a move of its group goes on answering as holder, from what it holds,
until its lease state catches up, where gossip naming another owner used to stop it
sooner. Its writes are refused by the members, which are fenced; its reads are as
old as its copy, as a cut-off holder's reads are under any lease.
Placement holds a copy of the agreed sets, which the node's driver pushes from the
lease state every tick beside the lease owners, every node named by the name the
state holds for it and checked against its id. The owner placement gives is then
the lease state's holder, also one that gossip has buried: no node takes itself for
the owner by the fallback, which is for sets that move with membership. The sets
placement gives are left as they were, the ones gossip forms: the read frames from
before agreed sets answer by them, and a reader that is not armed has to get what
it always got. What reads the agreed sets asks for them by name. The roster a node
shows its readers stays the lease group's membership, armed too. What a chain needs of
a node the lease group has dropped is asked group by group: a retirement and a first
stamp wait for the nodes the group's own sets name as well. A removal reaches the
members of the earlier sets, which hold the key until the seal. Seeded schedules over
five real stores (lease moves to any set, cuts, stalled links, restarts, a lost store)
find no offset acknowledged twice and no acknowledged append missing from what the
present holder serves. They find one or the other when one of six rules is taken out:
the fence to the members, the own epoch, the number of others that read an epoch, the
two ways a copy vouches, and the holder's copy first. Two rules they cannot show,
because their steps run one after the other: the fence on the holder's own copy, and
reading a member only after its answer. Tests of the takeover hold those. Step 5 is
built up to the seal ("The carry", and the two parts after it, below). Not built: the
leader's side (D3), which proposes the seal.

**The catch-up sweep under agreed sets. As built, 2026-12-28, off in the broker.** A
copy is stamped caught up for the set the lease state names for its group: the set of
the entry from before the arming while that entry stands, whose copies vouch by that
stamp, and the present set after. Gossip's set earns nothing there and shrinks
nothing: when one member of three dies before a group's first seal, the two that are
left keep the stamp for the three, and vouch for the entry. A group the lease state
has no entry for goes by gossip, as before. The rules of the sweep are the ones from
before, with five more.

- A set the lease state cannot name in full is no target. A stamp is neither laid nor
  cleared for it, since this node cannot tell that it left the set either. A node
  that holds a stamp for the group, or that the group's sets name, waits and says for
  which groups; a node the group has nothing to do with does not.
- A first stamp waits for every node the group's own sets name, beside the lease
  group's members it waited for before (choice 11). The lease leader can have dropped
  a dead member from the lease group while the group's chain still names it.
- Once the entry from before the arming is gone, only the key lists of the nodes the
  group's sets name count. Every acknowledged write is then on a majority of a set
  the chain names, and a set leaves the chain only when its entries were carried.
  What a node outside them still lists is rows of a sealed epoch, a key removed since
  among them, and counting it kept a copy hollow for good. While that entry stands
  every node's list counts: the history from before the arming can sit on any member.
- The node asked to re-commit a hollow key is the lease state's holder. A node the
  present set does not name asks for none: the holder re-commits to the present set.
- A holder that is about to carry a group asks its store for no re-commit of the
  group's keys: the carry brings them, and a re-commit before it would read the sets
  before once per key. That lasts until the group's first carry at its lease version
  has answered, a refusal too; from then on the sweep heals the group as it does
  without a carry. While it lasts the sweep goes on, as it does for a member that
  does not answer, and warns of nothing. Whether a carry is pending is the store's
  to say, and a store without the task that carries says no.

The sweep is armed by what armed it before, and by a change of what it reads of the
agreed sets: a number over the groups that are the node's or that it holds a stamp
for, taking in each one's target, the nodes its sets name, its holder, and whether
the entry from before the arming stands. Such a change brings one sweep within the
usual spacing, however many changes fall in it, since the lease leader moves groups
in a row and a sweep makes every member list its keys. A sweep that clears a stamp
changes the number itself, and is followed by one more that finds nothing to do.

The factor change of ADR 0080 does nothing while the state is armed. The lease state
takes none, its sets do not move with the factor, and a copy a node left by gossip's
set at the new factor may be one the lease state counts: a proposed factor is held
and not sent, the leader starts no verification round, the list of groups to collect
is dropped, and a deletion that was queued before the arming asks the lease store,
with the copy held, and deletes nothing after it. The store it asks is the node's
own, which can be behind: a node that has not applied the arming still deletes, and
that is safe because a guarded copy refuses an append of an epoch its state has not
minted (choice 10, the writer's gate).

**A copy that is emptied. As built, 2026-12-28, off in the broker.** A guarded copy
counts its keys group by group: an entry, or a truncation mark above 0. A mark of 0
alone, which a fence leaves, is no key. Every five seconds while its lease state is
armed, a node reads each group's fence and what its own lease state says of the node
there, and lists the groups whose copy is unwanted by the rule of choice 12 and holds
something that goes; a settled node pays 256 readings of its lease state for that and
builds nothing. A key always goes. A stamp alone goes where nothing names the node. On
a node that a set names anew, a copy without a key holds nothing from before the gap,
and the stamp on it can be the one the sweep has just laid for the set that names it:
that one stays, or sweep and purge would undo each other for as long as nothing is
written to the group. An older stamp that outlived the gap stays too: armed, a stamp
speaks only for the entry from before the arming, and what was written during the gap
was written at agreed epochs. One task empties the listed groups, one at a time, in sections of
1,024 keys. A section runs with no write of the store under way and reads the fence
and the lease state anew, so a write that names the node again, or a lease state that
has moved on, ends the purge where it stands. A section first clears the group's
caught-up stamp, in a write of its own, and then, in one batch, raises the copy's
start to its fence and removes the keys, a mark of 0 with them. The fence, the start
and the store's fill mark stay, and the fence is not raised: the copy still refuses
what it refused, and stopped anywhere it vouches for nothing below its fence. A store
that was never filled is not emptied. A purge lists a group's rows by an index of
every key the copy holds, built at the first purge, or at the first page of a group
listing asked over the wire, and dropped when a purge pass ends with no group
waiting. A listing does not drop it. While it stands every write pays a lookup for
it.

What goes and what stays is choice 12. Nothing goes while the entry from before the
arming stands. A copy nothing names goes once its fence is below the group's present
epoch, and one whose fence stands at that epoch stays, a fence that came with no
write included: that only delays it by an epoch. A copy named only above its fence,
a node that a set names again after a time nothing did, is emptied before it stands
for the epoch that names it. A node behind on the lease log keeps what it took above
its own state's counter. The first write of the naming epoch onto a copy named anew
is refused by the writer's gate, below, which asks for the purge at once; the pass
finds the copies nothing writes to.

The sweep and the purge keep out of each other's way by two rules. A stamp the sweep
decided on before the copy was emptied of the group is not laid after it: the sweep
waits on its peers between the two, and an emptied copy with a stamp for its set
would never be looked at again. And each purge that wrote something arms a sweep,
at the usual spacing, which is what fills a copy that a set names anew; one that
could not write arms nothing.

**The writer's gate. As built, 2026-12-29, off in the broker.** With its copies
guarded, a node's replica writer puts every write to the custody rules before the
copy takes it, a follower's and the holder's own: op by op, in the order they came,
inside the batch's decision. An op the fence refuses is refused as ever. One the
fence would take is judged by what the node's own lease state says of the node in
the op's group, by the group's fence as it stood before the batch, and by whether the
copy holds anything of the group, which is a count. What is refused is not stored and
raises no fence: the copy has answered for nothing by it. Where a copy has to be
emptied before it takes the write, the writer asks for the purge before it answers.
Refusals are counted by reason, and logged once in ten seconds.

As a sender sees it (choices 10 and 12): an append of an epoch the node's lease state
has not minted is refused, on any copy and whether or not the state is armed, since
the state cannot say whom that epoch names; a fence of such an epoch is taken onto an
empty copy, so that a takeover can fence a member that is behind, and refused onto
rows. A node a set names anew, holding rows from before, refuses the first write of
that epoch, is emptied, and takes the same write then, onto a copy that stands from
its old fence. An append at an epoch whose set does not name the node is refused
whatever the fence; a newcomer that holds rows is refused until the group's first
seal. While the first epoch that names the node is above its copy's fence, every write
below that epoch is refused, a fence or a removal too. Two ops of one group in one
batch are judged against the fence before the batch, so a second new epoch in the
same batch on a node that is behind is refused with the first taken. Nothing is
remembered between two batches.

The gate sits in the writer, so it covers what goes through the writer: every write
of a broker node, its own copy's included. A store built without a writer applies
its own copy's writes directly and is not gated; no broker node is built so.

The holder's own copy passes the same gate, and a refusal reaches the takeover as a
bare no. So the takeover puts the question again for the words: to the lease state it
reads, and to the copy as it stands then. A node named holder before the group's first
seal, outside the set from before the arming, with rows on its copy, is refused with
`own-copy-held`: the copy can be neither emptied nor written, the group is refused
whole at any factor, and what ends it is the seal of an earlier holder's record or
another holder. A copy that is being emptied first is refused with the fence's code
and says so. Anything else is said in the words from before. The verdict that counts
is the writer's; the words are read after it and can differ where the copy or the
lease state has moved in between.

**A removal under a chain that is not sealed. As built, 2026-12-29.** While a
group's chain holds an earlier set, the removal of a key keeps a mark where the key
ended (choice 7). A plain removal leaves nothing, and the key's next life begins at
offset 1; a member of an earlier set that missed the removal still holds the old
life's mark, and the takeover that reads it drops every offset of the new life at or
below that mark and serves the removed life. So the holder truncates the key up to
its committed top, keeps that as the key's start, and sends the same truncation to
its followers, its own copy first. The key's next life is numbered above the mark.
The members of earlier sets are sent the removal as before, from tasks of their own,
by the lease the mark was chosen by; whether it arrives no longer decides what a new
life keeps.

The mark is the committed top and never above it. Choice 7 says the highest offset
the key reached; that was built first and taken back after its review. A mark above
what a write quorum holds, on the holder's copy alone, hides what the next holder
acknowledges there: the next holder numbers on from what it reads, which is the
committed top, and when the old holder's copy is read again its mark drops those
offsets. A mark at the top hides nothing a later holder can number, as long as the
top is on a write quorum, which the `Local` durability tier does not give (see "What
it does not fix"). The price is that an attempt above the top, one that failed or was
under way and was never acknowledged, stays on the copies that took it. The key's
next life writes over it at a higher tag; where no next life comes, a takeover that
reads such a copy can read the attempt back as the key's.

For the next life to write over such an attempt its tags have to rise, and a removal
that leaves nothing of the key left no count of its attempts either: a follower that
kept an attempt of the removed life held a higher tag than the next life's first
record, answered that it had the record, and stored nothing. That was so before this
work, on a cluster that is not armed too. The count now outlives the removal where a
key had an attempt beyond what was committed, one that failed or was under way. A key
whose every attempt was committed is numbered from 1 again, as it always was: its
next life's tags then equal the ones a copy can still hold, and a copy takes a write
at an equal tag. This holds for as long as the holder's process lives. Numbering
every first write above the log's highest number was built first and taken back: a
holder that restarts at its epoch numbers from 1 again, and every copy that had
missed a removal would then have held a higher tag.

The mark is counted like a write. When a write quorum holds it the key may live
again at once. When not, the removal answers as before, and the key is given no
offset until a write quorum holds the mark: the first append that comes puts the mark
out again, and is refused like an append without a quorum while that falls short. At
factor 2 the follower so holds the mark before it holds a record of the next life. A
holder that restarts needs no memory of this: its copy holds the mark, and its first
touch re-commits it counted.

An append that was under way at the removal belongs to the life that ended and is
refused. A key nothing was committed to has nothing to keep a mark at, and is removed
as before. With a sealed chain, and on a cluster that is not armed, a removal is the
removal from before, but for a key the group's log has let go already: that key keeps
a mark at every later removal by the same log, because a truncation up to its first
mark can still be on its way to a follower. The mark stays after the seal: the key
is a mark from then on, as a queue that was read to its end is.

**The group listing. As built, 2026-12-29, sent nowhere yet.** A holder that carries
a group forward has to know every key each member of the earlier sets holds of it.
Protocol 17 carries a listing for that beside the read with facts. A request names a
group and a cursor. The answer is one page of the group's keys after the cursor,
every key with an entry or a mark above 0, and what the copy is as of that page:
whether its store is filled, the group's start, the set its stamp names. Page and
facts are read under one lock of the copy. A page counts every row it walks, so it
may hold no key and still be followed by more. The reader asks each page after the
cursor the one before gave, takes what the pages say of the copy at its least, and
gives the whole listing up when a page does not come, when the link is gone or comes
back below 17, or when a cursor does not move. A number that is no group's lists
nothing and vouches for nothing. The carry is its one user.

**The carry. As built, 2026-12-29, called by the task described below, which no
broker starts yet.** `carry_group` is what a holder runs for a group whose chain is
not sealed. What allows the seal is the part after the next; the seal's proposal is
the leader's (task T9), and gauges for the carry are the operations task's (T10).

1. The record's own key is taken over first, like any key of the group. It is
   `c/` and the group's number, hashed into the group as its floor key is. Its body
   is the epoch of the log that wrote it, eight bytes.
2. The group's keys are listed. This node's own copy is listed under one lock. Each
   member of the earlier sets is listed only after it answered this round's fence,
   and its listing counts by the rule a key's takeover reads an entry by: the facts
   that came with it have to vouch for the entry. A listing that does not count
   still adds its keys; it never stands for an entry. An entry that no listing
   stands for refuses the carry, by the name of the rule a key's touch gives.
   Where the holder's own copy reads every entry of the chain by itself, as after
   a change of the set under the same holder with nothing older unsealed, nobody
   is fenced or listed.
3. Every key listed is taken over, sixteen at a time, by the same touch a client's
   first use of the key makes: read from the earlier sets, written at this epoch on
   the holder's copy and a write quorum of the present set. A drained queue is a mark
   and no entry, and is carried like any key. A key that is refused does not stop
   the ones under way. After sixteen refusals no further key is begun: no record can
   be written while one is refused.
4. The own copy is listed once more, and what it holds that this log has not taken
   over is. A touch that began after the first listing and stopped half way leaves
   only the top of its re-commit there; sealed like that, the key would have nothing
   left to read the rest from.
5. The lease state is asked once more, with the write floor on. A set change shows
   nowhere until somebody touches the group under it; found here, nothing is
   recorded and the answer is that the group moved. A set below the write floor
   leaves no record either: the seal that follows a record moves what the earlier
   sets promised onto this set.
6. The record is written, counted like any write, and the record below it is let go
   of, so the key holds one value.

One carry of a group runs at a time. A carry that took every key over and could not
write its record, because the set was below the write floor or the write fell short,
owes the record alone from then on: it does not list the earlier sets again. Nothing
below its epoch was acknowledged since its listing, since the copies that stood for
each entry were fenced before they were listed, and the members of those sets may
be gone for good by the time the record can be written.

What the record says: every append and every counted mark that an epoch below this
one acknowledged to a quorum, and that was not let go since, was written again at
this epoch on the holder's copy and a write quorum of this epoch's set, before the
record was handed in. That is true whether or not the record itself reached a
quorum, so "recorded" is read from the holder's own copy, by the body of the last
record and never by its tag, which a later holder renews when it takes the key over.

From then on a first touch of a key reads the holder's own epoch at most, and no earlier
set, where the holder's own copy holds the record of its epoch. Three conditions, each
from an attack on the plan. The copy has to vouch for the epoch: a store that was lost
and filled again holds the record and none of what it stands for. What the copy holds of
the key at the epoch has to run from its mark without a hole: the top of a re-commit
that stopped is not the key. And a holder that came back at its epoch has to hold
something of the key: it numbers the key on from what it reads, and a key it holds
nothing of can still have an attempt at a higher number on a member. Such a key is read
as it was before there was a record. That finds the number only where the read reaches
the member: with the holder's own copy standing for every entry nobody is asked, and a
member of the present set alone is not waited for. So the condition narrows the gap
named under "What it does not fix" and does not close it, and until the seal a holder
that restarted still refuses a key it holds nothing of, new keys included, while an
earlier set cannot be read.

A holder whose store was lost, with no earlier set left or with the record already
on its copy, is filled again by the same listing and the same touches, without a
record. Once in the life of a log: such a copy never comes to vouch for the epoch it
was filled at, and what says it holds the keys is that this log took each of them
over. Members of the present set that missed a carry, or were named again, are not
filled by this; that is a step of its own before the switch can ship.

`carry_group` answers what it did: nothing to do, carried at an epoch, filled again,
moved, or waiting with the rule that refused and how many keys are left. Carried is
also the answer where the record is found on the holder's own copy and the copy
holds what it stands for; such a record can be one that reached no quorum. Moved
says that no record is known to stand: one of the old epoch can have reached some
copies while the group moved, and is true. The store keeps the last answer for each
group a carry was asked for; the caller says which groups it still holds, and the
others' answers go.

**The record read, and the seal it allows. As built, 2026-12-29, called by nothing
yet.** The lease leader does not take the holder's word that a group is carried; it
reads the record. `read_carried` asks every copy the lease state names for a group,
of its present set and of every set of its chain, for the record's key, sixty-four
at a time, and reads its own copy directly. A member that gives no answer is asked
for nothing more in that read: its other groups come back without a report, and the
next read asks again. A copy reports the epoch its last record names.
One copy's word is enough: the record says what was done before it was written, so
it is true wherever it is found, with the holder gone too. A record under an epoch
below the one it names is no report; no writer leaves one. Over a link that does not
carry a copy's facts the record is read alone.

A record allows one seal: the one that names its epoch (`LeaseMap::seal_for`), and
that only where it takes an entry off the group's chain. Where the group has moved
on since, the record of the epoch it left still allows the seal at that epoch, which
keeps that epoch's own entry and everything after it; nothing makes a seal at the
later epoch of it, whose holder has carried nothing yet. Of the seals several
reports allow for one group the highest is asked for (`seals_for`). A later holder
takes the record over like any key and writes it again under its own epoch with the
body as it was, so a record keeps naming the epoch whose log carried.

With every answer comes what the member's copy is, for a group whose chain is empty
too: from that the lease leader sees which copy does not vouch for the group's
epoch, a store that was lost and filled again, before it lets the group rest on it.
The leader's planner proposes the seals (its rule as built is below). No broker
starts the planner yet.

**The task that carries. As built, 2026-12-29; the driver starts it where copies
are guarded, which no broker does yet.** Nobody asks a holder to carry: the lease state changes, and a task of
the store that reads it once a second sees the work. It asks the lease state, for
each group, whether this node holds it under agreed sets, at which lease version,
and whether earlier sets are left. A group has work where earlier sets are left, or
where the node's own copy does not vouch for the group's epoch. Four groups are
carried at a time, each taking sixteen keys over at a time. A carry under way is not
waited for before the next look: a group that waits for a member holds one of the
four places and no more, and a place that comes free is filled at once. Four groups
that all wait hold the others until one of them has answered. A group that was refused waits a second before its next try and twice as long
each time after, up to thirty seconds; a set change or a seal ends the wait, since it
can have taken away what refused. Groups that were never tried at their version go
first, and of those that waited the one whose wait ended first: taken in the order of
their numbers, enough groups that are refused for good would keep the higher ones
from ever being tried again. A store that has not got its fences from the lease
state carries nothing: its copy can neither vouch nor take the fence.

With each answer the store keeps the lease version it was asked under, read before
the carry began. The lease state only goes forward, so the carry ran under that
version or a later one; kept for the earlier of the two, an answer can cost a group
one more carry, which finds its record and asks nobody, and can never stand for a
version that was not carried. Carried, filled again and nothing-to-do are done at
their version: a refill runs once for a group and epoch in the life of a process,
though the copy never comes to vouch for the epoch it was filled at. A carry asked
for by hand is kept the same way.

The catch-up sweep asks whether a carry is pending before it heals a group's hollow
keys one by one: the carry brings them, and a re-commit of each before it would read
the earlier sets once per key. A carry is pending from the moment a group has work
at a lease version until a carry has answered at that version. Any answer ends it, a
refusal too, and that is where the build leaves the design, which kept the group
pending until it was carried: with the members of an earlier set gone for good the
carry is refused for good, and a pending that stood would hold the sweep's heal for
good, of the keys it can still heal as well. So the sweep stands back for a group's
first carry at a version and then goes on as it does without one, while the task
tries again. Without the task nothing is pending.

The index a copy answers group listings from is let go by the driver, every sixty
ticks where the copies are guarded, once nothing has read it between two checks: a
listing, a carry and a purge build and use it, and it holds every key's text a second
time. The purge task still lets it go at the end of a pass of its own; a carry that
runs beside a purge builds it once more and misses no key.

The driver owns the task and does not run it in its loop. It is started only where
the copies are guarded, and is kept in a set the driver's own function holds, so that
stopping the driver stops it: a handle that is let go of would leave it running with
the store's files open, and the node could not start again over its data directory.
A task that ends takes back its word that it runs, and the driver logs it. On one
real node the whole path runs in a test: the node founds its cluster and arms its
lease state, the task carries a group and leaves its record at the group's epoch,
the record read as the lease leader reads it allows the seal, the seal empties the
chain, and nothing is left to carry or pending.

**Health, the gauges and the drain under agreed sets. As built, 2026-12-29.** What a
node says of itself goes by the agreed sets once the lease state holds them; a group
without an agreed set, and every group of a state that is not armed, is read as
before.

- Replication health counts, for a group with an agreed set, the members of that set
  gossip holds alive. An agreed set does not shrink when a member dies, so its length
  says nothing; a member gossip has buried holds no copy that takes a write, and
  neither does one without a usable name. The number is no longer "a group commits
  on fewer copies": an agreed group never does. It stops committing where its set no
  longer makes a quorum, and the number says how near that is. The factor a group is
  held to follows the roster down a few ticks after a member is buried, and gossip's
  sets close ranks with it; an agreed set does not. So a set with a member that is
  not alive is held to its own size where that is above the factor, and five members
  with two dead do not read as whole at three.
- A copy's stamp is current for the set the lease state gives for it. A group whose
  set cannot be named in full is tracked and not current, and its stamp is not
  reported as outside custody: nobody can say that such a set excludes the node.
- A copy is outside custody where neither the group's present set nor a set of its
  chain names the node, every member of those sets has a usable name (one without
  can be this node), and the entry from before the arming no longer stands. Such a
  copy is emptied only once its fence is below the group's present epoch (choice 12),
  so in a settled group it can stay, and it shows until then.
- A copy is caught up by what it is, not by a stamp: the group's present set names
  the node, no earlier set is left unsealed, and the copy holds something, has no gap
  and vouches for the group's present epoch. While an earlier set is unsealed it is
  not: a takeover judges those sets' entries by rules of their own, and the carry has
  yet to bring what they hold.
- A decommission drain hands nothing off and reads no peer. A hand-off would put a
  copy on a node the set does not name. It waits while a group's present set or a
  set of its chain names the node, while the entry from before the arming stands, and
  while a set, the present one or one of the chain, has a member without a usable
  name, since a drain is about to let the node's copies go and nobody can say that
  such a set does not name it. Whether the state is armed it asks of the lease state
  itself: placement is given the sets a tick after a start, and an armed node that
  has not been given them yet counts every group. A group the lease state holds no
  set for has no lease there and is not under agreed sets: a key of it on the node is
  verified and handed off as before, never let go unverified. Nothing in
  this task moves a draining node out of its sets. The lease leader's planner does,
  once it is told that the node is leaving; what tells it in a broker is the
  operations task's (T10), and until then an armed drain only waits. A node alone in
  its cluster is done at once, as before.

### D5 — A fence never falls, and a copy that lost its store stays silent

- A replica's fence for a group only rises. Today one path assigns it and can put an
  older value back (found while writing this record; see D8).
- A replica also refuses a write below the epoch at which, by its own applied lease
  state, the group's present tenure began.
- A store that does not hold a fence for every group accepts nothing until its lease
  state has caught up to a point it heard from the lease leader after it started.

As built on 2026-12-27 (the last two; off until the gate of D7 turns them on):

- **The floor is the start of the tenure where the lease state knows it, and else the
  epoch the group's lease was last minted at.** An armed lease state holds the start
  of a tenure that began while it was armed (D1): the floor then refuses a deposed
  owner and never the present one, whose lease is minted again at every change of its
  own set. For a tenure from before the arming, and in a lease state that is not armed,
  the state holds one epoch for a group, and a lease is minted again for its own
  holder by a factor change and, rarely, when two leaders propose the same assignment.
  So there the floor is the start of the present tenure or later.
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
- **The fill also says from which epoch a copy stands** (the copy's start, as built in
  task T8). A fence says what a copy refuses, not what it holds: a store that lost its
  rows and was filled again has a fence at its lease's epoch and nothing of that epoch.
  So each group gets one row more, its start: the highest of the fence it had and its
  lease's epoch when the store was filled. Of an epoch above its start a copy holds
  what it was sent; of the start and below it may hold a part or nothing, and does not
  vouch (D4). It is decided group by group, for a group that has no fence or no start:
  a store that lost one of its files starts that file's groups anew and keeps the
  others. The starts are written before the fences and the mark, so a store that reads
  as filled has them wherever the fill was cut. A start never falls. The rows are of
  the fence kind, numbered 840 above the group, which puts them in the group's own
  file for any number of files; an older release reads them as fences of groups it
  does not have. A copy that deletes a key (the collection after a factor change)
  first clears its caught-up stamp for the group and then raises the group's start to
  its fence: it no longer holds the group as its epochs left it. A store that was
  never filled does none of this.
- **A copy refuses more than the floor and the barrier do, and can be emptied**, by what
  its node's own lease state says of the node (choices 2, 10 and 12). D4 has both: "The
  writer's gate" and "A copy that is emptied".
- **The point is a commit this process heard**, made under the lease leader it follows.
  A single node hears its own first commit. If the node follows another leader by the
  time it has applied that far, it starts over. It is not a point a quorum confirmed
  when the node asked; see what this record does not fix. Since task T8 more rests on
  it than what a copy refuses: the fill takes the copy's start from the lease state as
  it stands at the lift, and the start decides what the copy vouches for.
- **The node's own writes are held too**, and a node behind its barrier reports not
  ready.

### D6 — A group whose copies cannot be read waits

A group whose old copies are cut off or destroyed is refused: publishes to its sessions
get no acknowledgement, and the group is named on `/statusz` and counted by a gauge.

A publish that matches no session the node knows is another matter. While the holder
cannot read the group its scans of the sessions are incomplete, and such a publish is
held. The hub's quarantine (issue 1049) ends that after about two minutes where the
node has up to `SessionScan::UNREAD_KEPT` (16) unread sessions: the publish is then
acknowledged and stored nowhere. With more than that it is held without end. And a group whose holder gossip has buried,
and which the leader cannot move, is reported by nobody: every live node takes it for
another node's, its scan is complete, and such a publish is acknowledged and stored
nowhere. The hub gets one unit for each held group, for both cases, from the operations
task (choice 5): T10, which comes before T11.

The ways out: a node returns with its disk, or an operator runs a command that names the
lost nodes and accepts the loss, which is logged per group. Nothing does this by itself:
decision O3, taken, is that there is no timer.

Accepting a loss is a committed lease entry of its own, which names the members or the
entries given up. It is not a seal: the entry given up need not be the oldest, and one
lost member is not an entry. A timer, had O3 gone that way, could only be such an entry
proposed by a lease leader: the state machine has no clock, and with no leader nothing
starts over either.

A group whose chain is full is held as well (D1): no further change of its set applies
until a seal makes room.

### D7 — The gate, and the way back

- A new peer protocol version marks a node that understands agreed sets.
- Nothing new is proposed, sent or stored until every member speaks it and the setting
  is on. Until then a cluster behaves as today, defect included.
- **Arming** is one committed lease entry. From that entry on, a release without this
  record cannot read the lease state. It refuses to start; it does not corrupt anything.
  That is a node that starts. A node of such a release that is running when the cluster
  arms does not stop: it cannot decode the entry and goes on with the lease state it
  had. Only the gate keeps such a node out. An arming that was refused is in the log
  too, and is as unreadable to an older release as one that applied.
- **What has to hold before the arming** (task T11, not built). Every node guards its
  copies and its store is filled. In every group every member of the set the request
  names holds a caught-up stamp that covers that set, and no hollow key: checked against
  the sets of the request and not against gossip's. After the arming the sweep earns
  such a stamp only where the holder can read the entry from before it. And no node has
  copies left to collect after a factor change, since the arming drops that list.
- **Rolling back after arming needs one step first**: disarm. The entry puts the lease
  state back in the old shape, byte for byte that of a cluster that was never armed; it
  mints nothing. It applies only when every chain is empty, no factor change is open,
  and the state is the one the leader looked at: it names the epoch counter. Empty
  chains are needed and are not enough. A disarming drops every set, and each holder
  then forms its own again at the epoch it has, so the leader first stops changing sets
  and brings every set to what the unarmed rule forms. One held group blocks a
  disarming, and after arming a running cluster it waits for every group's first seal.
- **A node that has not applied the disarming yet** goes on by the agreed sets. It
  refuses an append at an epoch its state has not minted or whose set does not name it,
  which at factor 2 pauses a group that counts on it until it has caught up. A
  disarming alone pauses nothing: it mints no epoch, so every holder writes on at an
  epoch that node has, over a set that names it where it did before, and the pause
  begins with the next epoch a group gets. And it
  deletes nothing it was counted for, an append or a truncation: a copy that nothing
  names is emptied only below the group's present epoch. These are rules of the node's
  own and do not rest on the leader. If a disarming is made to mint an epoch for every
  lease, the last of them can be relaxed (choice 12).
- **Open for task T11:** what a node that was down for a whole armed period may claim
  after a disarming by the caught-up stamp it had before. The same stands for a node
  that is only behind on the lease log. One that applies, in one go, a change that
  takes it out of a set, the change that names it again, their seals and the
  disarming is never emptied, since only an armed state empties a copy, and ends
  with its old rows and a stamp for the same members: unarmed rules then count it
  for what was written and removed while it was out. A disarming does not ask how
  far each node has applied the lease log. At factor 2 such a stamp can leave an
  acknowledged append on one copy while two are stamped for it. And after a
  disarming a node with any stamp is taken to hold the history when its set changes,
  so the stamp passes to the new set without the answer of a member that is gone.
  All three were found by reading the code while the harness case of a disarming
  was drawn (2026-12-31); none was run.
- **After the disarming** each node builds a new snapshot, because the stored one is
  kept as bytes and may be of an armed state, and then drops the lease-log entries an
  older release cannot read: the refused ones and the disarming itself among them. A
  node then reports that a rollback is safe.

Arming is off by default in 1.4.0, and an operator turns it on: decision O2.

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
   Under an agreed set the new log also waits, once, for everything the old ones have
   under way, before it fences its own copy: the fence would have them refused.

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

An argument from reading, not a proof. It is about agreed epochs: those minted while the
state is armed. The epoch a group had when it was armed is not one, and what holds for
it is said after the list.

For one group the lease log gives epochs in order, each with one holder and one set. An
acknowledged append at an epoch was accepted by that epoch's holder and a majority of
its set.

1. Before a new holder serves a key it has fenced, and got answers from, the old holder
   or enough of the other members to meet every acknowledgement (D4 step 2), for every
   entry in its chain. Its own copy, which it fenced first, can be one of them.
2. After that, the old epoch can acknowledge nothing: every acknowledgement needs the
   old holder and a majority, so it needs a member that is now fenced.
3. Everything the old epoch acknowledged before is on a fenced member, which the new
   holder reads after the fence.
4. If the new holder cannot get those answers, it serves nothing. The copies it did
   reach stay fenced, so the old holder may be stopped as well until the copies answer.
   At most one owner either way.
5. Nothing in this depends on time, on gossip or on the leader's view. A partition, a
   one-way cut, a false Dead verdict or a restart can only decide whether the members
   answer.

Loss then needs every such member of some unsealed set destroyed, or the operator's
command.

The epoch from before the arming ran by today's rules. Its set in the chain is the lease
leader's reading, and an acknowledgement at it needed a majority of whatever set its
holder had formed, the holder's copy counted like any other. Steps 1 to 3 do not hold
for it. The new epoch's holder reads it in one of the two ways of D4 step 2. One is a
majority of the set the chain names, each copy vouching: by a stamp that covers the set,
a gap-free key and a start below the first agreed epoch. The other is every member, when
all have answered, one vouches, and enough copies stand from before the arming. If the
set the chain names is not the one the holder counted over, an acknowledged append can
be missed, once, as today. And every copy read gives its truncation mark, so one from an
earlier life of a key that was begun again can hide the new life, as today. That window
closes with the group's first seal.

## What it costs

- A group whose old copies are cut off is refused on the side that cannot read them,
  until the heal. In a two-against-three cut that is some groups on the larger side.
- A takeover that is refused, or dies, has fenced the copies it reached. If the old
  holder needed one of them, it is stopped too, and nobody serves the group until the
  copies answer. The leader's hold (D3) is what keeps such a takeover from being
  proposed; the store does not rely on it.
- A member that does not take the fence is asked again a moment later, not by the
  next touch: after a second when it was slow to say no, and after half a second,
  the lease group's heartbeat, when it refused at once. One that refuses because it
  stands behind its barrier (D5), or because its lease state is a moment behind,
  costs the touches that need it up to that half second of refusals even when it
  could have answered sooner. That adds to the time a takeover takes. The answer to
  a fence is one bit, so a member fenced at a later epoch, which will never take
  it, is asked twice a second as well.
- A set change can pause a group for about a heartbeat: a follower, an empty new member
  included, takes no append of the new epoch before its own node has applied the
  change. At factor 2 the group stands still for that long. A member that is being
  emptied refuses the group's writes meanwhile. One that comes back after a cut with
  rows of the group refuses the fence, and so is not read, until its node has caught up
  on the lease log.
- A member that lost its store vouches for nothing until the group's next epoch, and
  until then the group has one copy fewer that can stand for it. A holder that lost its
  own reads every other member of its set for each key's first touch after a restart,
  and lists the group and takes every key over again once per restart.
- Before a group's first seal a new member that holds rows from an earlier time takes
  no write. The group is one copy short until the seal, and is refused whole where that
  member is the holder.
- A member on a link that does not carry the read with a copy's facts (peer protocol
  17) does not count, and a takeover that needs it is refused. The gate (D7) arms only
  once every link carries it.
- Before a group's first seal, at factor 3 and up: when as many members lost their
  stores after the arming as a majority has, the entry from before the arming is
  refused though every member answers and one vouches, until the operator accepts
  the loss (D6). At factor 2 one lost follower does not hold the group: the holder's
  copy held every acknowledgement.
- A node that a set or an unsealed earlier set names stays in the lease group, and in
  the roster that the catch-up sweep, a group's first stamp and the reap wait for,
  until a seal takes away its last mention (the planner's task, below). Those waits
  are then the cluster's and not one group's. Where no spare can take a dead
  member's place, three nodes at factor 3, it stays named until it returns.
- A move that can wait is capped (choice 6): sixteen groups with unsealed sets by
  the planner's own wish, each after ten ticks of an unchanged view. A node that
  joins or leaves a cluster of 256 groups is rebalanced over some minutes. That
  time was not measured on a cluster.
- A set with a member the lease state holds no usable name for is no set a copy can
  be current for. The nodes it does name, and any node that holds a stamp for the
  group, keep their stamps as they are, sweep for about two minutes at the usual
  spacing and then about once a minute for as long as the name is missing, and warn
  once, with the groups. The name does not come by itself: it is a state the lease
  leader never writes, and what clears it is the operator's.
- A holder that is about to carry a group heals none of the group's hollow keys by
  itself until the group's first carry at its lease version has answered, and its
  sweep does not stand down while that lasts. Once the carry has answered, a refusal
  too, the sweep heals within its usual budget and stands down. A carry that
  succeeds later does not arm the sweep again: keys still hollow then wait for the
  next thing that arms it, a link gained or a change of the sets.
- A node the present set dropped, still in the set of the entry from before the
  arming, asks for no re-commit: one would go to the present set. If its copy was
  hollow it stays unstamped, and vouches for that entry no more than it did.
- A member the present set dropped and named again keeps its stamp throughout, since
  the set of the entry from before the arming named it all along, and no later sweep
  looks at a copy that is stamped for its target. A key written while it was out
  reaches it with the new holder's carry or not at all: missed, the key is on the
  other members only, with nothing said, and after a disarming that copy answers for
  a key it does not hold. The same holds for a member that was dropped and named
  again between two sweeps. The carry as built fills the holder's own copy only. A
  refill of the members of the present set is a step of its own, and nothing arms
  before it.
- The copies a committed shrink of the factor took a node out of are not collected
  once the state is armed, and are not taken up again at a disarming. They stay
  until the node is in the group's set again, where they become its copy, or until
  they are removed by hand: the deletion of a copy nothing names (choice 12) reaches
  them only while the state is armed and the group's first seal is past. After a disarming such
  rows are listed in key discovery as any stale leftover is, and a key removed since
  can keep a member that needs a new stamp from getting it.
- While the state is armed a proposed replication factor is held, with a note on
  `/statusz`, and is proposed after a disarming by whichever node then leads.
- A guarded copy keeps a count of its keys for every group, at two lookups of the
  key for every write it applies. And every node reads its lease state 256 times
  every five seconds while armed, to find the copies it is to empty.
- A purge that cannot write to disk is tried again when the pass or a refused write
  asks for it, at most once a second for that group, and logs each time. The copies
  of other groups are emptied meanwhile.
- A write the gate refuses is answered when its batch has been written, where a write
  below the floor is answered at once: in a batch with other writes the refusal waits
  for their fsync.
- A copy that is being emptied holds the store's write gate for a section of 1,024
  keys at a time: no write of any group of the node is decided meanwhile.
- Until a group is sealed, letting go of a retained topic's last record waits for the
  members of the group's earlier sets, also one that is dead: the record stays, as a
  cleared topic's record, and is let go after the seal. A removal is sent to them
  without waiting.
- A key removed while its group's chain is not sealed stays on every copy of the set
  as a mark, a few dozen bytes, until a later log of the group removes it again under
  a sealed chain. For a key that is not used again that is for good: nothing sweeps
  such marks after the seal yet, and their number grows with the keys removed during
  unsealed times, not with what is live. The holder keeps the key's start in memory
  until the group's log is replaced.
- When the mark of such a removal reached no write quorum, the first append to the key
  afterwards sends the mark again and waits for every follower's answer, a silent
  one's for its link's timeout.
- Every set change needs a lease leader. A replica's death at factor 2 pauses its groups
  until the leader has committed a new set.
- With D2 rule 3, a slow or failing disk on a holder stalls its groups at factor 3.
- After every set change the holder takes over every key of the group once.
- A rollback after arming needs the disarm step.
- Arming a running cluster: every holder carries every key of every group once. Until a
  group's first seal its entry from before the arming is read by today's rule, so
  today's defect can bite once more at arming if the views are not settled, and no copy
  of that group is deleted meanwhile.
- An armed cluster cannot change its replication factor until the factor change on
  agreed sets is built.
- The armed lease state is three to four times today's table at factor 3 with empty
  chains, about 13 KB beside 3.6 KB, and is written whole on every apply. With every
  limit reached at once it stays under 1 MiB.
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
  merge, and the leader's assigner. It needed a multi-node test harness over the real
  lease group, which the crate did not have; task T9 built one.

## What it does not fix

- A cluster that is not armed keeps the defect: during the roll, with the setting off,
  and after a disarm.
- A group that was armed while running, until its first seal: what it acknowledged
  before the arming is read by today's rule.
- Promises made on one copy: the `Local` durability tier, and a set of one. And what
  such a promise leaves behind: the offset of a `Local` append is committed on the
  holder's copy alone, and a truncation up to it, or a removal's mark at it, on that
  copy before a follower has it, hides what a later holder acknowledges at that offset
  once the copy is read again.
- A retained topic's start above its group's floor that reached no write quorum leaves
  the floor as a mark on the one copy that took it. A later holder that still finds a
  record of the topic numbers on below that mark.
- A holder that restarts at its epoch numbers a key's attempts on from what it reads.
  A follower it did not read can still hold an attempt at a higher number: of a life
  that was removed, or, on a cluster that is not armed, one that failed and that the
  holder's own copy never took. It answers that it has the next record and stores
  nothing.
- A holder that has not learned it lost its lease still serves reads of keys it had
  recovered, and a client can be attached on both sides of a cut.
- A key that is removed and created again: a removal is best effort and a truncation
  mark carries no epoch. Under a sealed chain, and unarmed, that is as it was: a
  member of the set that misses the removal keeps the old life's mark, and a takeover
  that reads it drops what the key was acknowledged next, below that mark. Under a
  chain that is not sealed the next life is numbered above the mark and is not lost
  that way. Two things stay open there. A removal whose mark reached no write quorum,
  with the holder lost before the key's next life, leaves a follower that missed the
  mark with the removed life, and the next holder serves it. And an attempt that was
  never acknowledged, above the mark, can be read back as the key's where no next
  life wrote over it. That is not always one copy's leftover: an append that was
  under way at the removal is refused to its caller and can still reach a write
  quorum afterwards. The removal from before cleared such attempts on the copies it
  reached.
  An epoch stored with a mark would end the loss of a new life below an older mark; it
  would change the stored format.
- A lazy truncation that only the holder's own copy took before that copy was lost: what
  it let go of is served again.
- A carry begins no further key once sixteen of a group's keys were refused, and
  takes the keys in the same order at every try. Keys it could take over, behind
  sixteen it cannot, are not begun by it; the sweep heals those it knows to be
  hollow, key by key, once the group's first carry has answered, and a later carry
  skips what was taken over that way.
- What the carry's record does not cover. Content acknowledged at the `Local` tier
  on the old holder alone: the listing stops once enough copies stand for an entry,
  and a key only that holder has may not be among them. After the record such a key
  is not looked for again at that epoch. Mark-only keys are carried at every epoch
  and never swept. And the higher attempt a member may still hold of a removed key
  (the point above on restarts) is found only by a read that reaches that member:
  not after the seal, and before it not where the holder's own copy stands for
  every entry.
- A data directory restored from an old backup.
- A store that lost its fences and has heard only a lease leader that has lost its
  quorum, by the time it has applied that leader's commit. That leader goes on reporting
  its old commit, and the store opens on it. If the store lost its rows, its groups can
  then get a start below epochs it had taken writes of, and it vouches for epochs it
  holds nothing of. Asking the leader for a point that a quorum
  confirms needs a request the mesh does not carry; the protocol version of D7 can carry
  one. Task T11 decides before anything arms whether the point has to be such a one.
- A lease leader of a release before 1.4.0. Its older openraft lets a restarted leader
  go on under its old vote and report the commit it had applied, which can be below what
  it had committed. The rules of D5 may come on only where every member runs 1.4.0, which
  the gate of D7 requires anyway.
- A founder that lost its data directory. It founds a lease group of its own and lifts
  its barrier on its own word. The readiness quarantine for a refounded node is the
  defence there.

## The decisions

All four are the maintainer's, and all four are taken. So are the twelve choices the
design of task T8 left, listed after them.

**O1 — Which release carries it. Decided 2026-12-27: 1.4.0.** It changes the lease
log's format, so it cannot be a patch release (ADR 0058). The choice was between 1.4.0
shipping with D8's three fixes and the known limit, and 1.4.0 waiting for all of it. The
maintainer decided that every fix is released in 1.4.0, D8's three first. The
recommendation had been the other option. 1.4.0 therefore waits for this record.

**O2 — On by default, or opt-in at first. Decided 2026-12-28: opt-in at first.** Opt-in
in its first minor keeps "rolling back needs nothing" true unless an operator chose
otherwise, and by the time it is the default the previous minor understands it. On by
default would protect sooner and make the disarm step part of every rollback. As
recommended.

**O3 — A group whose copies are all gone. Decided 2026-12-28: it is refused until an
operator accepts the loss, and there is no timer.** The other choice was to start it
over by itself after some minutes. A timer brings the defect back for every cut that
outlasts it. As recommended.

**O4 — The holder's own disk in every acknowledgement at factor 3. Decided 2026-12-28:
with it.** A live holder replaces dead followers from its own copy and a takeover reads
the old holder alone. Without it, any two of three would carry an acknowledgement as
today, a takeover would need two of the three old members, and a group whose two
followers die would wait for one of them; for five members three of the five, for
seven four of the seven: enough to meet every majority. As recommended. The maintainer
added that the default factor is to be 2. It is: a new cluster is founded at 2 unless
`durable.replicas` says otherwise (ADR 0080). At factor 2 an acknowledgement needs
both copies already, so this decision changes nothing there. Its cost, a holder's slow
disk stalling its groups, falls on clusters that chose 3 or more.

### The choices of task T8. Decided 2026-12-28: all twelve as recommended

The design of the task that makes agreed sets group-wide (carry, seal, deletion, what
vouches) left twelve choices to the maintainer. Each was put with its options; the
maintainer took the recommended one in all twelve.

1. **New messages between nodes.** Two pairs, a read that carries what the copy is and
   the listing of a group's keys, appended under peer protocol 17. No link uses 17
   before the gate (D7).
2. **A copy that is named again after a gap.** It refuses a write of an epoch its node's
   lease state has not minted, an append only at an epoch whose set names the node is
   taken, and a copy that has to be emptied refuses while one task empties it. This adds
   refusals to D5. A follower that is behind on the lease log refuses a new epoch's
   appends for about a heartbeat, which pauses a factor 2 group that long.
3. **The entry from before the arming.** A copy vouches for it by a caught-up stamp that
   covers its set, a gap-free key, and a start below the first agreed epoch. It is read
   from more than half of its set, each vouching; or, when every member answered after
   the fence and at least one vouches, from all of them, every mark taken, as today's
   recovery does. A member that does not answer still holds the group. As built it
   asks one thing more of the second way, which the review of the build found: the
   copies that stand from before the arming have to meet every majority of the set
   (D4). A copy's start says when its store was lost after the arming, which today's
   recovery cannot know.
4. **A holder gossip has buried.** Armed, the lease state's holder is the owner whatever
   gossip says, and no node takes itself for the owner by the fallback.
5. **A held group and publishes that match no session the node knows.** The task leaves
   the hub alone and gives the accessors; the operations task gives the hub one unit a
   held group, before the gate.
6. **The holder's report that it has carried.** A key of its own in the group.
7. **Removals.** Under an unsealed chain a removal keeps a mark at the highest offset
   the key reached, and the key's next life gets no offset before a write quorum holds
   the mark. Not closed by it: with that count short and the holder lost before the next
   life, a follower that missed the mark hands the removed life back. (Built with the
   mark at the key's committed top, not above it: see "A removal under a chain that is
   not sealed" under D4 for why the higher mark was taken back.)
8. **Gauges and the drain on an armed node.** They go by the agreed sets; a
   decommission drain waits until no set and no chain names the node.
9. **Where a copy's start is stored.** As rows of the fence kind, with no schema step,
   decided group by group when the fences are filled.
10. **A guarded copy on a node whose state is not armed.** It refuses an append of an
    epoch its lease state has not minted there too. Today's broker does not guard its
    copies, so nothing changes for it.
11. **A first stamp that waits for a member its group names.** Nothing ends the wait by
    itself: the member answers, a seal removes the entry that names it, or an operator
    accepts the loss (O3: no timer).
12. **When a copy that nothing names is emptied.** Only once its fence is below the
    group's present epoch. In a settled group such a copy can stay, and after a
    disarming its marks fall under the unarmed rules. Whether a disarming mints epochs,
    which would let the copies go at once, is the gate's to decide.

### The choices of task T9. Decided 2026-12-29: all eight as recommended

The design of the leader's planner (D3) was written from a map of the leader's side and
attacked by two readers. No schedule was found in which the planner as designed loses an
acknowledged write or lets both sides of a cut acknowledge: a wrong change is stopped by
the store, which fences and reads before it serves (D4). What the attacks found is holds,
waits and tests that could not fail, and the design was repaired for them. Eight choices
were the maintainer's. Each is given with its options and the one recommended. The
maintainer took the recommended one in all eight.

1. **What says that an old set can be read, and who takes over.** D3 says "the members it
   sees alive can read every set"; the store counts only copies that vouch. (a) Liveness
   alone: no read is needed first, and the leader can propose a takeover the store then
   refuses, after the copies it reached are fenced. (b) The copies' facts required: every
   takeover waits for a read, up to five seconds for a silent member. (c) Liveness decides
   and a known fact vetoes: a copy known to have lost its rows does not count, one nobody
   has heard from does, and the first live member is passed over where it is known to have
   lost its copy. **Recommended: (c).**
2. **A new epoch for a group whose follower lost its store.** The records say "by a change
   of holder among the same members". The state machine refuses only the same order of
   the same members. (a) As written: a new tenure, and the group's sessions move. (b) At
   three members and more, turn the followers around under the same holder: one epoch,
   the tenure stays. (c) Swap the empty follower for a spare: the tenure stays at every
   factor, all rows go to a third node. **Recommended: (b) at three and more; at two, (c)
   where a spare can be named and (a) only without one.** The member that lost its copy is
   never made the holder while a spare is there.
3. **A buried node that a set or a chain still names stays in the lease group**, demoted
   from voter, while armed. Else a node buried by mistake with its links up refuses
   fences until it is taken in again. The cost is waits: a group's first caught-up stamp,
   a retained topic's last record and the reap of cleared topics wait for that node, and
   the derived write floor does not follow the cluster down. **Recommended: yes.**
4. **A voluntary move brings a node in as a follower first** and makes it the holder
   after the carry and the seal: two epochs and two carries, about twice the time of a
   rebalance. In one step the new holder would be empty and read every first touch from
   others, and a cut in that time would hold the group. **Recommended: in two steps**, for
   rebalancing and for a leaving holder alike.
5. **The drain.** Nothing tells the leader that a node is leaving: the flag is local to
   the process. (a) This task adds the signal, which is format work in front of the gate.
   (b) The planner takes the set of leaving nodes as an input, empty in a broker, and the
   operations task (T10) fills it. A leaver without a spare is dropped from its sets
   where two members and the write floor remain, and is held otherwise. A leaving
   follower may be replaced under the same live holder while the chain stands, which
   goes past the letter of D3 and gets a sentence here when decided. **Recommended: (b).**
6. **The numbers**, as constants with a test each and no settings: a move that is not
   urgent waits for ten ticks of an unchanged view of the nodes it touches; at most
   sixteen groups open by the planner's own wish, with repairs counted apart; the same
   holder up to twelve unsealed sets, any change up to twenty-four where the holder
   lives and thirty-one where it is dead; a held holder's group is given back after
   thirty ticks; records are read every two seconds and all facts once a minute. Urgent
   changes keep today's pace and are not capped. The cost: a node that joins or leaves a
   cluster of 256 groups is rebalanced over some minutes, and a store lost behind a link
   that never dropped can go unseen for a minute. **Recommended: as given.**
7. **What of the arming, and of "no PUBACK on the side that cannot serve", is this
   task's.** Recommended: this task builds the Arm and Disarm requests as pure functions
   and the standing still, called by tests only; the gate's task (T11) builds the
   trigger, the checks over the wire, the proposing and the way back. And this task shows
   the store's half of the PUBACK case, that an append on that side is refused for as
   long as the cut stands; the hub's half goes to T10, whose work on held groups changes
   what the hub answers.
8. **A member the lease log has not reached.** The review of this task's design found
   that the driver waited without a bound for a member it takes into the lease group,
   and the review of that fix found more of the kind: 1.3.0 makes such a member a voter
   and gives it leases though it has acknowledged nothing, and since the move to
   openraft 0.10 a request of the lease group has no deadline. (a) Fix them now, by
   themselves. (b) Record them as known limits and make the fixes a condition of the
   gate. **Recommended and built: (a)**, since they are defects of the broker as it is
   and the planner's spare nodes come from that loop. See the release notes of 1.4.0.
   The planner's rule on who may be named is the same one: a node the leader's
   replication has not reached is not named.

### The planner's rule, as built

`planner::rule::plan` is a pure function. From the lease state, the nodes the leader may
use, what is known of the copies, the records of carries and a few counts of ticks, it
gives the one request to propose next and the groups it leaves as they are, each with a
reason. The planner's task calls it (the next section); no broker starts that task yet.
What follows is the rule as it stands in code,
where it says more than D3 and the choices above. It was reviewed by three readers after
it was built, and what they found is in it.

**A seal goes first and alone.** While the records allow a seal, that is the whole
request, and set changes come with the round after it.

**Changes a group cannot wait for** all go into one request: a first set for a group
without a lease; a dead holder's group to a live member of its set, one that is not
known to have lost its copy before one that is, one that follows the lease log before
one that does not, one that stays before one that is leaving, and among equals the
first in the order the set stands in; a live holder that cannot serve
hands over to a follower that follows the lease log and is known to vouch for the
present epoch; a live holder with too few members to write gets a spare for each that
is missing. Each waits one tick for the nodes it leans on, which are the present set
and the new one, so a node that is gone and back the next tick moves nothing.

**Changes that can wait** need an empty chain and ten ticks of an unchanged view of the
nodes they lean on: a follower whose copy was lost, a dead member of a group that still
writes, and the move toward the set the ring wishes for. Sixteen groups with unsealed
sets stop further wishes and thirty-two stop further repairs; repairs go first where
room is short. A group that is held does not count. And a change that can wait never
hands a group to a member that does not follow the lease log: that member would not
learn of it, and a group that served would serve no more. A follower that is leaving
waits for an empty chain like the rest: choice 5 allowed its replacement while a chain
stands, and that was not built.

**The tests** between any of these and the request: the store's own read rule finds no
epoch a holder could not read; the members of the new set that can take a write are a
write quorum of it; the chain is below its limit. A change that cannot wait and fails
one is a hold with the reason, named with the epoch where that is the reason. One that
can wait is dropped without a word: the group serves as it is. So a dead holder's group
is held also where it could be read and the new set would have no live write quorum.
The lease state refuses a change to the set a group has, which means the same members
in the same order: the same members in another order are a change, and get an epoch.

**What vouching means.** A copy vouches for an epoch when it stands from before it. For
the set from before the arming the store's bound is the first agreed epoch and not that
set's own: the copies were filled while the lease stood there, and stand from that
epoch. The planner ranks the members by that bound, and asks a follower that is to
take a group from a live holder for the present epoch only; whether the older sets can
be read is the read rule's to say.

**Every group that is held back is said.** A change that is due and waits, for the
seal that goes first, for the planner to be let move, or for a node it leans on to
stand still, is held as due with its reason. Unsealed sets that have stood for thirty
ticks with no record of a carry are said too; where their holder does not follow the
lease log it is taken not to know of the group, and a follower that vouches takes it.

**The limits of a chain.** Up to eleven unsealed sets a group that cannot write gets its
spares under the same holder. From twelve it goes to another holder, a follower that
follows the lease log or else a spare with the old holder second. From twenty-four a
group whose holder lives is left to its seal, and from thirty-one a dead holder's group
as well. From eight on a change that cannot wait still waits, one tick more for each
further set, for the nodes it leans on to stand still.

**The way to the wish** takes two changes at most, and the holder after a change is
always a member before it: a node enters as a follower. That holds for every change
the planner makes by its own wish. The one change that hands a group to a node from
outside its set is the forced one at a long chain, above, where no follower that
follows the lease log is left to take it. Where the wished holder is a
member it holds after the first change. Where it is not, the present holder stays for
one change with the wished holder among the newcomers; a holder that is not wished and
has only wished followers hands over to the first of them, and the newcomer takes its
place. The order of the followers is not compared. A leaving member is dropped only
down to two members; below that it stays. A wished node that cannot be named is waited
for, and the next of the order does not take its place. Where a member is leaving, or
the set is narrower than the factor, that wait ends after thirty ticks and the nodes
that cannot be named are passed over. A leaver that cannot leave is reported, though
its group serves.

**Stores without fences.** A store that has not got its fences takes no write and is
handed no group. That passes within moments of a node's start, so it is waited for, and
said where it keeps the group from writing. One that has been so for thirty ticks is
counted with the dead: a holder hands over, a follower's place goes to a spare. The
count is the store's own and not the group's age. D3 does not speak of this case.

**Not here.** The write floor is no input yet, so "two members and the write floor" is
two members; the operations task (T10) brings the floor with the leaving nodes. A
member of whose store nothing is known is taken to serve, in the count of members that
can take a write as in the read rule (the choices above, 1): the store has the last
word on both. Nothing by the planner's own wish moves until every member's store is
known. And the rule is told what it sees: the reads that bring the facts, the counts
of ticks and the task that proposes are the next section.

### The planner's task, as built

`planner::run::run_planner` is the task. The lease driver owns it, beside the carry's,
and starts it only where a node's copies are guarded, which no broker's are until D7's
gate is built. On a state that is not armed it looks and does nothing. What follows says
more than D3 and the choices above. Three readers reviewed the task, its reads, the
arming requests and the kept nodes after they were built; 24 points held up and all were
taken.

**Who plans.** A node plans where it leads the lease group, has applied an entry of its
own term, and was acknowledged by a quorum within a lease's time. The second keeps a
leader that was only just elected from planning on a state behind its log. Once it holds
it holds for the term: an entry that is committed and not applied yet does not make the
leader forget what it has learned. The third keeps a leader that was cut off from
filling its log with requests that cannot commit. A sole voter is its own quorum.
Everything the task has learned belongs to one term of one lead: the facts, the counts,
the read under way, and one that came back and was not taken yet. A lead that was lost
and won again starts with nothing.

**A tick.** The task looks once a second. The first round of a tick sees the links,
takes the read that came back, begins the one that is due, and counts for how long
things have stood: each node as it is, each store known to be without its fences, each
group at one lease, set and chain. A new leader counts every node as just come. Then it
plans, and proposes the request with a wait of ten seconds. After a seal that committed
it plans once more in the same tick, so that a set change does not wait a tick for the
seal before it. That second round counts no tick, a group the seal changed stands from
then, and it plans only where the same nodes live as at the first round. In each round,
who lives and the order in which nodes are taken come from one look at the ring.

**What is read, and when.** The groups with unsealed sets every two ticks, since a seal
waits for their record. Every leased group at the start of a lead, once a minute, when
a link has come, and when a store that was without its fences has got them. One read is
under way at a time. A linked node is asked whether its store has its fences until it
has said yes. A node that no set names is asked again with every read of all groups,
since no group's read reaches it. A node that gave no answer is asked again after ten
ticks, so that one silent node does not make every read last as long as its timeout.

**What is forgotten.** A store can only be lost across a restart, and a restart drops
the link. The links are looked at every tick, each with the count its registration got
from the transport, so a link that was replaced without ever being seen down counts as
gone and come. What was known of that node is forgotten, and what a read that was under
way brings of it is not taken. When a store gets its fences, what its copies said
without them is forgotten as well: they stand from now, and are asked again at once.
This narrows choice 6. A lost store goes unseen for up to a minute only where the node's
link never changed.

**What is said.** A request as it is proposed, with its groups and its reason. A hold
when it still stands at a tick after the one it began at, and its end. A chain at eight
unsealed sets. A refusal by the lease state when it begins. A node that is left out,
once. The board shows whether the node plans, what it holds and why, and what the last
set change that committed moved, and it takes the mode: moving, standing still, off. It
rests when the task ends, however it ends.

**A named node that lost its lease log.** Choice 3 keeps a node that a set names in the
lease group while it is away. Before, such a node left the group and came back as a new
member, and was fed from the first entry. Now it comes back as the member the leader
holds an acknowledgement of, and the library refuses a log that is shorter than what was
acknowledged unless it was told to allow it. So the leader's driver allows, at every
tick, the log of each non-voter that the lease state names to start over once. A
non-voter counts in no decision of the group, so nothing decided leans on what it had
acknowledged. The leader keeps what it was told about a member across a change of
members, so the driver takes the leave back in the step that decides to make the node
a voter, before the promotion, and from every node the step no longer names. A taking
back that gets no answer within the tick's second is asked for again at every tick.
Until the lease group has answered, the step that makes that node a voter is held as a
whole: nothing of it is applied, also not what it says about other nodes. A lease group
that works answers at once, so this lasts as long as the group is too slow to do
anything else either; the hold is logged when it begins, as a warning at every tenth
tick that it lasts, since the removal of a dead voter waits with it, and when a step is
no longer held. A node that votes already is made a voter by no step, so a leave that
may stand for such a node by the driver's books holds nothing back: it is asked for
again all the same. That covers the completing of a change of voters, which is never
held: the nodes it is on its way to vote since its first entry, and that entry went
through the same gate. It covers a removal of other voters around such a node as well,
though the node weighs more among fewer. No leave stands for it at the lease group: a
leave is given only to a node that does not vote, by the group's voters as the step
reads them at the moment it gives; this driver makes a node a voter only after the
group has answered that the leave is taken back; the leader keeps the leave across a
change of members, which is why that answer is waited for; and a leader that is elected
holds none. A node that is unsure and votes was made a voter under another leader, and
the driver's books are behind. Holding the removal would keep a dead voter in the
quorum for as long as the group does not answer, and take no leave away. Three limits
remain. A voter that loses its lease log is not covered, armed or not; that is as it
was. A non-voter that loses its lease log and is made a voter before the leader has
heard of the loss is made one with the leave taken back, and is then such a voter. The
leader takes a member for caught up by the acknowledgement it holds, and until the
node's first answer after the loss that is the one from before. A member that does not
vote fills a place only while the leader has a link to it, whatever gossip says. So the
time for it is that of a link the leader still has to a node that is gone, and, once
the node is linked again, the time to its first answer: a heartbeat's half second, or
longer where its disk is slow under its vote. A place among the voters has to be free
in that time: a voter died or left, or the cap was raised. The harness met it with a
lease store that took two seconds for a write: the node answered with its empty log as
a voter, and the library's assertion stopped the leader's lease task, in a debug build.
Without the assertion, which a release build does not have, the leader asks the node
again at once and the node refuses again, without an end. That was run, with the
library's debug assertions off: for twenty-eight minutes the process used a whole
processor and the harness's clock stood still. Three looks into it found a frame being
handed to a node, the leader's replication stream to the node building its next request,
and a task woken by the leader's changing metrics. In the harness a link answers at once
and nothing else gets to run. In a broker the two nodes would go on at the pace of the
round trip. By the library's source the leader keeps the old acknowledgement all that
time, so the node counts as one that follows the log and is not fed, until the leader
has let go of its own log past that entry and sends a snapshot, or until another node
leads. That part was read and not run.
Nothing the group decided leans on what such a node acknowledged as a non-voter, as
above. A way to narrow it is known and not built: remove a dead voter in one change and
fill its place in a later one, so that a member fills a place only when it has
acknowledged an entry written after the place came free. A loss between that
acknowledgement and the step that fills the place is left; closing it needs an
acknowledgement asked for after the leave is taken back and before the promotion (T10
and T11). And the step reads the voters once, before it tells the group, which takes a
second at the most: a node made a voter under another leader within that second, with
this node leading again by its end, would still be given a leave. For that this node has
to lose the lead and win it again inside the second, two elections, and one alone takes
a second and a half at the least, counted from the last word a follower had of its
leader. The code holds the two constants against each other
when it is built. So this is said for completeness.

**What leans on the task.** A node that a set names stays in the lease group, and in
the roster that the catch-up sweep, a group's first stamp and the reap wait for, until
a seal takes away its last mention. Only the planner's task proposes that seal, and
the change that moves a group off a dead node. Where the task is off, stands still or
has ended, a dead node that is named stays, and those waits do not end. A task that
ends is said by its name and is not started again, and a broker's task starts in the
mode that moves. Both are to be settled before the gate opens: the task is started
again when it ends, and the mode a broker starts in is decided with the gate (T10 and
T11).

**What a silent member costs.** A member that gossip sees alive and that answers nothing
holds up every node's driver: the catch-up sweep waits five seconds for its answer inside
the driver's loop, in each round that asks it, and the leader's driver waits two seconds
more, once, for a member it has just added. What the loop does once a round waits with
it, the push of the lease state's sets to placement among it: a round of up to eight
seconds instead of one. The store asks the lease state itself and does not lean on
that push. The planner has its own task and its rounds go on; its reads wait five seconds
for the silent node too, and the seals with them. A node whose link is gone costs none of
this, every request to it fails at once. None of it is new with agreed sets: the sweep
has waited in the loop since it was built. It is measured now, by a case of the harness,
and is to be settled with the gauges (T10): the sweep's wait belongs outside the loop.

**Shown on the real lease group.** Six things here had no test that failed without them
when the task was built, and have one since, each a case of the harness of real nodes.
The second round after a seal, by the case of a dead holder. That the driver asks the
step with the lease state and applies what it says, so that a node a set names stays in
the lease group, by the case of a carry across a cut. That a running driver gives a
named non-voter the leave for its lease log to start over, by the case of a node that
loses its disk and comes back: without the leave, in a build with debug assertions, the
leader's lease group stops there. What a build without them does at that point was not
tried. The own-term condition on a real change of leader, by the case of a leader that
dies between a set change and its seal: the node that leads next has a slow lease store,
leads with a quorum answering it for seconds before an entry of its own term is applied,
and plans nothing in them. The lead that is lost, by the case of a leader cut off with a
set change on its way: its board comes to rest, and what it had on its way changes
nothing when it arrives. And one read at a time, by a case in which one member is silent
and every read waits five seconds for it: over sixty ticks, with a read due at every
second one, twelve begin.

**Not shown.** That a read under way is dropped when the lead is lost. The case of the
lost lead sees the planner's board, and no read. The read is a task the lead owns and
goes with it; no test fails if it were kept.

**An arming and a disarming that one node does not hear of**, on the same harness
(2026-12-31). The arming: the holder of a group is kept from the lease group, the
others are armed, and it goes on acknowledging at its old epoch with followers that
are armed. The group is then given to one follower while the other has not heard of
that either, and the old holder is acknowledged once more, by itself and that
follower. The new holder serves nothing until the follower has heard, then reads
those records from the follower's copy and serves all of them. When the old holder
hears at last, its copy is emptied and filled, a record it had tried in vain with it,
and the group goes back to it with what was acknowledged and nothing else. The case
fails where the entry from before the arming is read from one copy, where an arming
starts the tenure at its new epoch, where a change of holder does not move the
tenure's start, where a copy takes a write below it, and where a copy named again
above its fence is not emptied. It is drawn at factor 3, with every copy vouching
and with appends only.

The disarming, at factor 3 and at factor 2: clients write while four of five nodes
are disarmed, and none waits a tick. Right after it every group is acknowledged at
the first try, the groups of the node that is behind too, and that node refuses
nothing. A group that then gets a new epoch is refused by the node behind: at factor 3
it goes on, at factor 2 it waits until the node has heard. In the end no node is
armed, what was acknowledged is served, and no lease has moved but by the case's own
new epoch. The case fails where a copy takes a write ahead of its lease state, where
a disarming does not ask who holds a group or is applied over an open chain, and
where the assigner gives a group at its owner a new lease. Not drawn: a node behind
by more than the disarming, which is the open point of D7; a truncation or a removal
sent to the node behind; a write at an epoch whose set does not name it; and a copy
that nothing names.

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
