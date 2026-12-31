---
adr: "0094"
title: "Agreed replica sets: the lease group names a group's copies, and a new owner reads the old ones first"
adr_status: Proposed
tasks:
  - id: 0094-T1
    title: "Characterise and design: three tests that show both sides of a partition acknowledging one log on today's code, the map of the write path, lease plane, placement and recovery it comes from, and this record"
    status: done
    date: 2026-12-27
    evidence: "Issue #1030. crates/mqtt-cluster/src/cluster_store/tests/partition.rs: five nodes with the real store each, cut two against three. All three tests fail on main and are ignored as known defects: at factor 3 both sides acknowledge offset 2; at factor 2 the side without a copy acknowledges offset 1 after the roster shrank; after the heal the log holds offset 1 only. The design was written three times independently (agreed sets in the lease state; sets recorded with requests 1.3.0 can decode; no agreed sets, read all but one), each attacked by a reviewer looking for a schedule that breaks it; ADR 0094 is the first, with the repairs its attack found. By reading throughout: no part of the design is built or run."
  - id: 0094-T2
    title: "D8.1: a fence never falls: the batched apply takes a fence only where it is higher, and what writes from outside the shard writers (the factor change's raise, the collection's delete) waits for the batches under way"
    status: done
    date: 2026-12-27
    evidence: "Issue #1030. cluster_log.rs: a batch on a shard writer decides with the state locked, writes with it released and applies with it locked again; the fence a factor change raised in between was assigned back to the batch's epoch, in memory and on disk (the test read 5 where 9 was raised). ReplicaState::raise_fences_on takes the state's gate alone, a batch holds it shared from decision to apply, and a batch's fences are taken only where higher (ReplicaState::raise). The driver raises through raise_fences_on. Tests: a_fence_raised_while_a_batch_is_written_does_not_fall (memory and after a reopen) and a_batch_cannot_lower_a_fence; each fails with its half of the fix taken out. The review of the change found a second write from outside the writers: the collection's delete of a copy the node no longer has to hold (replica_change.rs collect_round). It now waits at the same gate (ReplicaState::alone); before, a delete between a batch's decision and its apply left the batch's entry in the deleted copy, and its fence row could land below the batch's. Test: a_copy_deleted_while_a_batch_is_written_stays_deleted_or_whole. The compare when a fence row is written, which the record names, is not built: with every outside write at the gate nothing writes a lower row after a higher one, and the rows a batch writes are already only those above what the state takes the disk to hold."
  - id: 0094-T3
    title: "D8.2: a takeover that dies half way costs nothing acknowledged: the re-commit goes from the top down, on the owner's copy and on each follower, so that no copy holds a new tag below an old one"
    status: done
    date: 2026-12-27
    evidence: "Issue #1030. cluster_log.rs: a takeover re-tagged a key's entries on its own copy from the lowest offset up, then sent them all at once. An owner that died after one of three left [1 at the new epoch, 2 and 3 at the old], and the next merge cut 2 and 3 as a tail from a lower epoch: the test read one record where three were acknowledged. recommit_retagged now goes from the top down: the owner's own copy one entry after the other, and one task for each follower that starts the deliveries in that order, so that the follower is sent and applies them in it. Whatever a re-commit that stopped has re-tagged is then the top of each copy, and tags rise along the offsets. The merge rule is unchanged, so a node of an older release that merges reads such a copy correctly too. Tests: a_takeover_that_stops_half_way_costs_nothing_acknowledged (the owner's writer stops after one and after two of its own writes; fails when the owner's copy goes from the lowest up) and a_takeover_that_stops_in_its_fan_out_costs_nothing_acknowledged (the transport stops after five deliveries; fails when the followers are sent from the lowest up). a_takeover_whose_own_copy_refuses_a_write_leaves_no_new_tag_below_it: the owner's copy stops at the first write it refuses. durable_sim.rs: acked_durability_holds_when_takeovers_stop_half_way, seeded schedules of six owner generations in which a new owner may die in its re-commit, each replica having taken a seeded number of the top entries; with the entries taken from the lowest up instead, seed 0 loses three acknowledged offsets. concurrent_first_touches_recover_a_key_once now asserts the recovery turn itself, since a copy read midway merges whole. Where T5's rules are on (ClusterLog::with_top_alone, from the builder's guard_copies), a follower is sent the top entry by itself first and nothing below it unless it took that one (a_follower_that_refuses_the_top_of_a_recommit_is_sent_nothing_below_it): a copy that refuses and takes writes a moment later, as a store whose barrier lifts does, kept the top at its old tag and took the entries below at the new ones. It costs one more round trip to each follower for each re-commit, so it comes on with those rules. A first version sent the top entry alone, then the rest, and changed the merge rule to keep what lies below a later high tag. Its reviews found three faults: the top written above a hole on a copy that lacks an adopted entry, where a later merge never reached its tag or the key was refused for ever; a given-up attempt of the same epoch served below a later one; and unacknowledged entries of two owners served side by side. Going top down needs no change to the rule and has none of them. One round to the replicas, as before."
  - id: 0094-T4
    title: "D8.3: a replaced group log gives out no offset, what it has under way for a key is waited for and then refused before the new log reads the key, and the new log's tags start above its own"
    status: done
    date: 2026-12-27
    evidence: "Issue #1030. A group's log is replaced when its replica set changes under the same lease. A caller that still held the old one was given the next offset by it, which the new one gave out too, under an equal tag; an append under way on the old one was acknowledged after the new one had recovered without it. Both tests read Ok(2) from the replaced log. cluster_log.rs: ClusterLog::close, called by the store when it replaces a group's log, after which submit_open hands the record back and the store submits on the group's present log (GroupRoutedLog::submit). Before the new log recovers a key, each log it replaced settles the key (ClusterLog::settle): it waits until nothing is under way for it, two seconds at most, and then lets nothing staged for it commit. The new log's seqs start above the old one's (with_seq_base), because a write of the old log can still reach a copy afterwards. A removal that was under way on a replaced log is made again on the present one. A log that replaces another also re-tags a key's entries above the other's seqs, and a re-commit notes its seqs before it sends them (a_log_that_replaces_another_retags_above_its_recommit): both number a key at the same epoch, and counted from 1 on both a delivery of the old log's still on its way would land under an equal tag. An append whose wait is dropped fails as one without a quorum does (an_append_whose_wait_is_dropped_is_no_longer_under_way): counted as under way for good, it kept a replaced log alive and made every first touch of its key wait out the two seconds. No caller in the broker drops one except at shutdown; the next append to the key no longer waits behind such an offset either. A wait knows which life of its key it belongs to: a key removed while an append was under way and created again by the next one is left alone by the first one's guard, and by the first one's wait, which used to commit into it (a_dropped_wait_leaves_the_next_life_of_its_key_alone, a_wait_that_outlived_its_key_does_not_commit_into_its_next_life). Tests in cluster_store/tests/rebuild.rs, with the owner's writer and the followers holding writes back: a_replaced_log_takes_no_append, an_append_still_under_way_when_the_new_log_reads_is_not_acknowledged, an_append_under_way_is_waited_for_and_kept and a_removal_under_way_on_a_replaced_log_is_made_on_the_new_one; each part taken out (the refusal at submit, the wait, the seal, the seq base, the second removal) fails one of them. A first version refused every append under way when the log was replaced. Its review found that an append nobody sends again (a Will, a retained message sent on subscribe) was then lost, and that a publisher's resend of one the copies had kept was delivered twice. Whoever holds a pending append has to drive it, as the hub's session lanes do: the new log waits for it."
  - id: 0094-T5
    title: "D5: a replica refuses a write below the start of the group's tenure in its own applied lease state, and a store without a fence for every group accepts nothing until its lease state has caught up to a point heard from the leader after it started"
    status: done
    date: 2026-12-27
    evidence: "Issue #1030. Built and tested, and off: the broker passes false for it (build_durable_node_with's guard_copies) until T11. durable_plane.rs: Admission is asked by the shard writers for every replicated write, a follower's and the node's own, before the write reaches the copy; DurablePlane::guard_replica_writes arms it, inside the node's builder, before the driver runs and before a link exists. The floor is the epoch the node's own lease store has for the group. That is the epoch the lease was last minted at, not the start of the tenure, which the state does not hold before T6: it refuses a deposed owner, and a rightful one only until that owner has applied a re-mint of its own lease (a factor change, or two leaders proposing one assignment). The barrier is up unless the replica store was filled before and has kept its rows (ReplicaState::filled: a fence row for a group number no group has, which only the fill writes, and a fence for every group; the fences alone prove nothing, since a factor change's fence raise writes those too, and the mark alone does not either, since it lies in one of the store's files and the store can open without another). A task lifts it once the node has applied up to the first commit this process heard that was made under the leader it follows (openraft's cluster_committed, which is never restored from disk; on a leader it is its own first commit of the term), starting over if the node follows another leader by then; before lifting it gives every group without a fence one at its lease's epoch and leaves the mark (ReplicaState::fill_fences, through ReplicaState::alone). The driver's fence raise for a factor change waits for the lift, and so does the catch-up sweep, which the lift arms afresh. A barred node is not ready (lease_group_ready) and says so once in its log. Tests, each failing with its rule taken out: a_copy_refuses_a_write_below_its_nodes_lease_epoch_for_the_group and a_store_without_its_fences_takes_nothing_until_its_lease_state_is_current, on two planes over a real lease group; a_restarted_node_that_hears_no_leader_stays_barred (the applied index a lease store comes back with lifts nothing); a_restarted_follower_opens_with_its_fences_at_the_leases_epochs; a_fence_raise_does_not_open_a_store_that_came_up_without_its_fences; a_node_behind_its_barrier_is_not_ready; a_factor_changes_fence_raise_waits_for_the_barrier and a_guarded_node_opens_by_itself_and_is_not_barred_after_a_restart (durable_node.rs); a_filled_store_holds_a_fence_for_every_group_and_keeps_them (both store backends, rows at 0 among them, and a fence raise that is not a fill); a_store_that_lost_a_file_is_not_a_filled_store; admission_is_off_until_armed_then_bars_and_then_floors. durable_sim.rs: a_replica_that_lost_its_store_goes_below_nothing_it_acknowledged, seeded schedules in which a replica loses its store in the middle of a generation while ops of deposed owners are on their way to it; without the barrier seed 77 reports epoch-fencing. That schedule cannot show the floor: once the fences are filled they refuse what its catalog counts. Not shown by a failing test: that the commit heard must be of the followed leader's term, that the lift waits for the apply and starts over under another leader, and that the sweep asks no owner behind the barrier. Found by a review round of four readers, each finding traced a second time, and fixed before this was pushed: the fence raise that made a lost store look whole, a barrier lifting inside a re-commit burst (0094-T3 sends the top entry alone first where these rules are on), the sweep's budget spent behind the barrier, the fill's epoch untested. Not built, and written under the ADR's limits: a point confirmed by a quorum (it needs a request to the leader), and a lease leader of an older release. Refusals are counted (Admission::refused) and logged; the metrics, and the barred state on /statusz, are T10's."
  - id: 0094-T6
    title: "D1: the lease state holds each group's set, chain and tenure start and the nodes' names; the requests that change them; dormant until armed, with the unarmed bytes pinned by a golden test from the 1.3.0 release"
    status: done
    date: 2026-12-27
    evidence: "Issue #1030. Dormant: nothing proposes any of it, and a lease state that is not armed is byte for byte what 1.3.0 wrote (the_lease_table_and_every_request_keep_the_1_3_bytes, unchanged and passing). lease_raft/agreed.rs: an armed LeaseMap holds, for every leased group, its set (holder first), the epoch its holder's tenure began at and its chain of unsealed (epoch, set) entries, and the names of the nodes those mention. Four requests, appended as variants 5 to 8: Arm { at, names, sets } gives every leased group its set in one entry, applies only to the epoch counter it names, mints every lease again under its holder and chains the lease it replaces, marked as from before the arming (Counted::Legacy), with the tenure left at the epoch the lease had; Place { names, changes } changes sets, each change against the epoch it names, minting one epoch and chaining what it replaces, the tenure moving only with the holder, every member of a new set carried with its name, and a group moved once in one request; Seal { seals } removes a group's entries below the epoch it names and none at or above it, so a seal that lost the race with a set change keeps that change's entry; Disarm { at } applies only with every chain empty, no factor change open, a lease in the table and the counter it names, and leaves the bytes of a state that was never armed. Armed, the older requests do nothing, except SetReplicas while no group has a lease. Limits, each a pinned literal: 256 groups, 7 members, 16 chain entries from changes that keep the holder and 32 in all, 1024 names of at most 255 bytes. Armed bytes: ten 0xFF, a format byte, then the table, the record (written whether set or not) and the sets; the decoder takes the armed path on the marker alone and never falls through. A copy of 1.3.0's decoder fails with a bad varint on every armed state and every cut of one, and reads the state after a disarming (a_release_without_agreed_sets_fails_on_an_armed_state_and_reads_the_others). LeaseMap::refusal says why a request would change nothing; the read side is one view of one state (LeaseStore::lease_view), tenure_start, a three-valued copy_wanted, the names, and LeaseStore::older_release_blockers (an armed state, a stored snapshot of one, log entries of the new requests, refused ones too). T5's floor now reads tenure_start: the same number while not armed, and on an armed state a holder's write from before its own set change is taken (a_copy_takes_a_write_from_the_start_of_the_tenure_and_none_below_it; fails with the floor at the lease's epoch). invariants.rs: check_agreed (one state) and check_lease_step (one applied request), and LeaseLog::observe_step, which feeds the mint history from what a request changed; every rule of both checkers has its own fault text, is broken by hand once, and the test asserts that text. durable_sim.rs: agreed_sets_keep_their_rules_across_seeded_schedules, 1000 seeded schedules of every request, fitting, late, twice and malformed, checked after each apply against both checkers, the mint history, a decision made in the test from the rules as written on whether each set change should have applied, an independent count of each group's unsealed epochs, a second replica, a replica rebuilt from the state's bytes part of the way, and a copy's floor. Each of 47 rules in apply, the decoder and the read side, and each of the 49 rules of the two checkers, was taken out or changed once, and a test fails for each. A review round of five readers, each finding traced a second time, found before this was pushed: one request could move a group twice and leave an epoch on its chain that no node ever held (a group now moves once in a request); a member the state named already entered a set without its name, so a node whose id collides with a named one could (every member now comes with its name); the checker tests asserted only that some fault was reported, so most rules could be deleted unseen; the sweeps' refusal rule compared apply with itself for a set change (the test now decides for itself); a request's names were searched once for each member (indexed once now); and several comments said more than the code does about the tenure's start at an arming. Golden bytes for the armed state and for the four requests are this release's own and are frozen when 1.4.0 is. Not in this task: anything that proposes a request, the guards outside the state machine (listed under T7, T9 and T10), the read rule for a chain entry, and the request that accepts a loss."
  - id: 0094-T7
    title: "D2 and D4 in the store: the agreed set in routing, the holder's own copy in every acknowledgement, the fence round, recovery from the old holder or enough of the other members of each chain entry, and the refusal when they do not answer; the three partition tests pass"
    status: done
    date: 2026-12-28
    evidence: "Issue #1030. Off in the broker: the switch rides on the copy rules of T5, which the broker passes false for, and nothing arms a lease state. The store takes a group's lease as a grant, the set and chain by node name with each name checked against its id (cluster_store/grant.rs), and builds the group's log over the set the lease state names; a log is keyed on whether the state is armed as well as on the epoch. A key's first touch at a new epoch is a takeover (cluster_store/takeover.rs, the rule in cluster_store/agreed.rs): the replaced logs get their wait; this node's own copy is fenced through its writer before any frame at the epoch leaves the node, and what its fence was before is read only from a copy that has its fences from the lease state; the members of the earlier sets are fenced and each is read only after it answered; one witness per earlier epoch is merged and no other copy; the truncation mark is re-committed, then the entries, numbered above every tag read; a key whose earlier epochs cannot be read is refused with its reason and nothing written for it. A log over an agreed set counts a write only with its holder's own copy and sends no follower a write that copy did not take (ClusterLog::with_holder_copy), for every write it counts. The round holds no lock while an answer is out, ends a wait when its outcome is decided, and asks a silent member once a second and not once a key. A removal and a retirement reach the members of earlier sets; the hub is told the tenure's start; the grant is made once for a version of the lease state. Tests: the three partition tests run and pass with their assertions unchanged, with two controls; cluster_store/tests/agreed.rs holds the takeover's rules one by one; an unarmed store sends frame for frame what the store sent before this task, against a recording from the commit before it; and cluster_store/tests/schedules.rs runs 400 seeded schedules over five real stores, with lease moves to sets no planner would propose, cuts, links that stall after a few frames, restarts and one lost store, and checks that no offset is acknowledged twice and that the holder at the present epoch never serves without everything that was acknowledged. Taking a rule out fails a test: more than 70 such changes were tried over the task, each named in its commit. Five fail nothing, with their reasons there: the four places where the write rule counts, which cannot be reached while a write the holder's copy refused is not sent, and a guard against reading a member twice. Two more fail no seeded schedule, whose steps run one after the other, and fail a unit test: the fence on the holder's own copy, and reading a member only after its fence was answered. A review by five readers, each finding checked by a second, came before the first commit of the takeover; two defects it found are fixed in it. Not built here, and named for later tasks: what vouches for a copy is a stand-in (a peer's verdict is tied to its own gossip set, the own copy counts on any stamp), and placement still decides ownership first, so a holder the lease state names and gossip does not answers NotOwner (T8); a mark for a removal that an earlier member missed (T8); a retirement waits for a dead member of an earlier set until the seal, which T8's carry and seal end; a member that refuses the fence at once is asked again by every touch, with no pause as for one that is slow, and one interleaving of two keys' touches has no test, the first waiting for the other's renewed fence and then counting the read it already holds (both T8, with what vouches); the leader's side, the hold and the seal (T8, T9); the design's model with checker functions was not built, the seeded schedules run the real stores in its place."
    notes: "Size L. The core of the fix, in the store's routing and recovery. The test harness hands out what the lease group would commit; the tests' assertions do not change. Dormant in production until T11. To consider with the new protocol version: a re-commit as one frame to a follower, applied whole or not at all, which ends the copies that hold part of one."
  - id: 0094-T8
    title: "D4 group-wide: agreed sets in placement for the sweep, health and the drain; the stamp rules; the carry in its own task; the seal; copies deleted when no set and no chain names a node and the group has moved on"
    status: done
    date: 2026-12-29
    evidence: "Issue #1030. Off in the broker: every production call site passes guard_copies false and nothing arms a lease state; the unarmed paths were shown unchanged step by step, by frame recordings, golden bytes and the multi-node and real-broker suites. What vouches for a copy is its facts: a store that has its fences, and a start per group that the fill and every emptying raise. The takeover judges every copy by them, its own too, entry by entry, over frames of protocol 17 that carry the facts; the entry from before the arming is read from a vouching majority, or from every member with one that vouches. Placement holds a copy of the agreed sets beside the set gossip forms: armed, the store asks the lease state first, the sweep stamps toward the lease state's sets, and health, the gauges and the drain read them. A copy takes a write by what its node's lease state says of the node (the writer's gate) and is emptied by one task, where nothing names it and its fence is below the group's present epoch or where it is named only above its fence, never while the entry from before the arming stands. A removal under an unsealed chain keeps a mark at the key's committed top. A holder lists a group after its fence, takes every key over, writes a record that names its epoch, and refills its own copy where that was lost; a task the driver owns carries the groups its node holds; read_carried and seals_for give the one seal a record allows. Tests: the rules one by one (cluster_store/tests/agreed.rs, custody.rs, cluster_log.rs, lease_raft/agreed.rs); two seeded worlds over five real stores, schedules.rs and carried.rs, the second with several keys, acknowledgements, removals, gated writes, emptied copies, late frames, a lost store and seeds that begin before the arming: 5,000 seeds, each served and written at the end; and every rule of the design taken out once: 45 mutations, the second world failing a seed for 25, the first for 7, the named unit tests for 40, none failing nothing. Each step was reviewed by independent readers, every finding tried by a second. Not built here: the seal's proposal with the rest of the leader's side, and the cases that need a real lease group, a disarming at the end of a schedule among them (T9); the gauges, the hub's unit for a held group and the command that accepts a loss (T10); the gate, and the refill of members of the present set (T11). Found for the planner by the second world: a node with rows from before the arming must not be named alone before a group's first seal, and a chain has to be sealed before it reaches its limit. Known gaps of the tests: what the second seeded world cannot show is listed in its module doc, and twenty of the 45 rules are held by unit tests alone (changelog, 2026-12-29)."
    notes: "Size M to L. Many readers of the replica set. Closes the second way of today's defect: an empty copy stamped once the roster dropped the members that held the data. The driver's id map is seeded from LeaseStore::node_names, each pair checked against the id's hash. A copy is emptied by custody::unwanted and not by copy_wanted: never while the entry from before the arming stands, and then where nothing names the node and the copy's fence is below the group's present epoch, or where the node is named only above that fence (choices 2 and 12). A node behind on the lease log is covered by that fence and by two rules of the writer's gate: no append ahead of the lease state, and an append only at an epoch whose set names the node. The seal's proposal is T9's; what else is handed on is in the notes of T9, T10 and T11. The holder's report that it has carried at an epoch is what a seal rests on. The state machine does not check who proposed a seal or on whose report: a leader that seals on a report from a node that is no longer the holder at that epoch, or on a report it took from before a set change, removes entries nobody carried. The report has to name the epoch, and the leader may propose a seal only for the epoch the report names. Two things close the gap the takeover's merge leaves with truncation marks, which carry no epoch, and both have to be in before anything arms a lease state: a copy that is named again after a gap takes no write before it is emptied, and a removal under an unsealed chain leaves a mark that the key's next life starts above. The carry must not report a group carried while a touch of one of its keys has failed and not been tried again; that rule is for the group staying served as much as for nothing being lost, because a key whose touch left only the top of its re-commit on the holder's copy is refused until the group's next epoch."
  - id: 0094-T9
    title: "D3: the leader's planner: forced, replacement and voluntary set changes, the hold when the old sets cannot be read, arming and sealing; with a multi-node test harness over the real lease group"
    status: done
    date: 2026-12-31
    evidence: "Issue #1030. Off in the broker: the planner's task starts only where copies are guarded, which no broker does, and nothing arms a lease state. The rule is a pure function (planner::rule::plan) with its own tests and a seeded world; the task that calls it, the reads it leans on and the arm and disarm requests are built and called by tests only. Shown on real nodes by the harness crates/mqtt-cluster/src/durable_node/cut.rs: twenty-eight tests, among them the two sides of a cut at factor 3 and 2, a dead holder, a carry and its seal across a cut, a node that lost its disk, a leader that dies between a set change and its seal, a lost lead, a missing quorum of the lease group, an absent member, a node behind on the lease log, a member that lost its stores, a holder that stops, a leaving node, a far-behind node, clients that write while a group is carried, an arming that the old holder does not hear of, and a disarming that one node does not hear of at factor 3 and 2. Each case was run with the rules it leans on taken out one at a time; what each catches and what it does not is in the changelog below. ADR 0094 has the rule as built, what it costs, and what the last two cases show and do not draw."
    notes: "Size L. The crate had no harness that cuts a real lease group into two sides; this task built it (crates/mqtt-cluster/src/durable_node/cut.rs), with a five-node partition test and cases H1 to H12 on it. First edit: the assigner proposes nothing on an armed store, after its founding step. A replication batch of the lease group is bounded by bytes since 2026-12-28 (LeaseStore::limited_get_log_entries; raft_mesh.rs, a_member_far_behind_large_entries_catches_up_over_the_wire, which fails without it): openraft bounds it by 300 entries, a set change over every group at factor 7 is about 20 KiB, and a batch over the mesh's 4 MiB limit failed and was sent again as it was. One request over that limit still cannot be sent, so the planner keeps a request far below it. The planner asks LeaseMap::refusal before it proposes, carries the name of every member with every set, leaves out a node whose id collides, founds the factor before the first set of a cluster armed empty, holds well below the chain limits, and uses a change of holder as the way out when the same-holder limit is reached. From T8: name only a node whose barrier has lifted; keep the lease log fed to every node a set or a chain names, since a node that is behind takes no append at a newer epoch; before a group's first seal name no node outside the set from before the arming, and never as holder, because one with rows from an earlier time can be neither emptied nor written, and a set it alone makes up can never be read; where a holder refuses with own-copy-held, seal an earlier holder's record if read_carried finds one, else give the group back to the set from before the arming; read the records with read_carried, off the path that moves leases, and propose a seal only as seals_for gives it; a copy whose facts do not vouch for its group's epoch, which a copy reported without facts is not, gets a new epoch by a change of holder among the same members, and until T9 does that one lost store leaves the group one failure from a hold; seal what was carried before a group is moved again, since at sixteen unsealed sets only another holder can be given and at thirty-two nothing; move the sets of a draining node off it, or an armed drain never finishes. The harness also hosts the cases T8 could not show: a carry, a seal applied through the lease group and a deletion across a cut; a node behind on the lease log that is named again; no PUBACK on the side that cannot serve; a set change that names an absent member while the placement push still lands each tick; clients appending and removing while a carry runs; and a disarming at the end of a schedule, with one node behind. From the fixes of 2026-12-29: the view of the lease group now holds the nodes the leader's replication has reached (RaftView::caught_up), and the planner names only those, not every member; its harness needs the driver run with a silent member while a holder fails, and the case of a node that lost its lease log and comes back under its old name, which the library does not feed again under the same leader."
  - id: 0094-T10
    title: "D6 and operations: the decommission drain, the factor change on agreed sets, the operator's command that accepts the loss of named nodes, /statusz, the gauges for held groups and chain length, readiness"
    status: planned
    issue: 1030
    notes: "Size M. T11 must not ship without the gauges. With them: the refusals T5 counts (below the floor, behind the barrier) as metrics, and whether the node is behind its barrier on /statusz. Also a gauge for the keys a catch-up sweep finds held as a truncation mark below a member's entries, which today is a debug line: a member's entry above the mark that was never committed keeps a group unstamped until the key is written again. And what makes two waits visible that T8's choices 2 and 11 add: a follower that refuses a new epoch's writes because it is behind on the lease log, which pauses a factor 2 group, and a first stamp that waits for a member its group names, which has no timer. The request that accepts a loss is appended to the lease requests and removes named members or entries; a seal is not that. The factor change on agreed sets is format work, has to say what a disarming in mid-change does, and has to land before T11 arms anything; the factor-change driver already holds a proposed change while armed (T8). A gauge for chain length that warns long before 16. And a gauge for GroupRoutedLog::removals_not_sent, the removals a member of an earlier set was not sent because it had its share on their way: until the group is sealed such a key can come back from that member where its removal's mark reached no write quorum or the key had nothing committed. And the rows a hole in a chain leaves: a key removed while a node was not named, whose removal did not reach that node, stays there as rows nothing reads after the seal (custody.rs says why the copy cannot be emptied sooner); a pass that collects them, or a gauge that counts them, belongs here. And a refusal an operator can tell from an ordinary unread chain when the entry from before the arming is held because as many copies were lost after the arming as a majority has: that hold has no exit but the command that accepts the loss. And a group the armed lease state leaves without a holder, between a holder's loss and the next placement: every node answers that it is another's, so a scan of the sessions reports a complete view without that group's sessions; the hub's unit for a held group has to cover it. And what the armed sweep waits for without a metric: the groups whose set the lease state cannot name in full (a warning once an arming, and a line at every sweep), and the groups a holder has not healed because its carry is pending; and a holder the lease state cannot name, whose group's sessions the owner by gossip accepts and its store refuses to keep, which belongs beside the misnamed-id warning as an alert. And the copies a factor shrink left to collect when the state armed: the collection is dropped at the arming and is not taken up at a disarming. And the copies a node empties: how many requests its task has been through (Admission::purges_done) and which groups wait (purges_waiting) are kept and shown nowhere; a purge that cannot write is tried again every five seconds and only logs. From T8: the hub's unit counts every held group, one whose holder gossip has buried (Placement::holder_buried) and one with more unread sessions than the quarantine takes, and it lands before T11; gauges for carry_status with the reason a group waits, for the gate's refusals by kind (Admission::refused_by_gate), for the marks that removals under an unsealed chain leave, which nothing sweeps after the seal, and for the copies outside custody, which stay while their fence stands at the group's present epoch (choice 12); a carry that is refused on sixteen keys begins none behind them and takes them in the same order at every try, so that wait has to be visible too; the command that accepts a loss is also the only exit for a first stamp's wait and for an entry whose member is gone, and it has to leave the holder reading a copy that vouches, not drop the entry and with it the holder's own intact copy; the metric help and the runbook texts that read the health's smallest set as the write floor refusing, and the help of mqttd_decommission_pending and the drain's start log, which speak of hand-offs alone; the health's two numbers, which can come from two groups, and the caught-up gauge, which reads near zero after an arming until each group's first seal; and the hub's reap of retained clears, which still goes by the lease group's roster. From T9: the planner takes the set of leaving nodes as an input that a broker leaves empty (NodeParts::leaving); the drain has to fill it, or an armed drain never ends. The planner's board (planner::run::Board) holds what the gauges need: each held group with its reason, the mode, the reads under way. And the hub's half of 'no PUBACK on the side that cannot serve' is here (choice 7): the store's half, that an append on that side is refused while the cut stands, is shown by the harness."
  - id: 0094-T11
    title: "D7: the gate: the protocol version, the setting, arm and disarm with the snapshot and purge it needs, and the two-binary roll test (roll up, arm, write, disarm, roll back under load); the corrections to GLOSSARY and ADR 0006, 0043, 0073 and 0080"
    status: planned
    issue: 1030
    notes: "Size M. Little code, but it carries the rollback story. This is the task that changes behaviour in production. It also turns on T5's rules (build_durable_node_with's guard_copies) and has to say when: a node without lease state cannot know whether the cluster is armed, so its barrier has to go by the setting, yet the barrier's point is sound only under a lease leader of this release. And it decides whether that point has to be one a quorum confirmed, which needs a request to the lease leader under the new protocol version. From T6: no new request before the gate is open, and LeaseMap::refusal before the first arming, since a refused one is already in the log; arming only on settled views, so that the set named for the time before is the one the holder counts over; before a disarming the planner stops and every set is brought to what the unarmed rule forms; after it a new snapshot on every node and a purge through the disarming entry, and only then a rollback is safe (LeaseStore::older_release_blockers); the armed golden bytes are frozen here. From T8: a disarming finds copies that nothing names still in place, and members without a stamp where such a copy kept them hollow before the group's first seal; after it every node's key list counts again, so a key removed since, still listed by such a copy, keeps a member that needs a new stamp from getting it. The disarming's purge has to take those copies, or say that it does not. And a member that was dropped and named again while the entry from before the arming stood holds a stamp for a set it was not in throughout: a disarming must not let that stamp vouch for what was written meanwhile. And guarding a node's copies counts the copy's rows in one pass over every key, on the thread that starts the node and under the copy's lock: on a large store that belongs on a blocking thread before the gate turns the guard on. From the reviews of the removal's mark: the Local durability tier commits an offset on the holder's copy alone, and a mark or a truncation at it hides a later holder's quorum write there; the gate has to say whether the Local tier is refused under agreed sets. A holder restarted at its epoch numbers a key's attempts from what it reads, and a follower it did not read can hold a higher one. From T8's end: PROTO_MAX goes to 17 and the four frames are frozen; every node is guarded and its store filled before the arming; the cluster arms only when every member of every set the Arm names holds a caught-up stamp that covers that set and no hollow key, held against the Arm's sets and not gossip's, the stamps read over the new frames; no arming while a node still has copies of a factor change to collect; a node that has not applied a disarming refuses the appends of an epoch it does not know or whose agreed set does not name it, which at factor 2 pauses those groups that long; whether a disarming mints an epoch for every lease, which would let the guard of choice 12 go; the lift point now also decides what a copy vouches for, since the fill takes the copy's start from the lease state there; on a guarded cluster that is not armed a follower behind on the lease log refuses a new holder's first appends (choice 10); ReplicaReadFrom lacks the version check for every page that the new reads have; before anything arms, the refill of members of the present set that missed a carry or were named again, a step no other task holds; and content acknowledged at the Local tier on an old holder alone is not covered by the carry's record. A checklist for the arming, from limits the ADR states in prose: (1) a hard gate, T10's work first: while a group is held, or its holder is buried and the leader cannot move it, a publish that matches no session the node knows is acknowledged and stored nowhere once the hub's quarantine has run out (D6); (2) a lazy truncation that only the holder's own copy took, and then lost, is served again; (3) a store that lost its rows and opens on its old commit can vouch for epochs it holds nothing of, which this task decides; (4) the planner's forced set change is built (T9): on an armed state the assigner moves nothing, so without it a group whose holder is lost stays unserved; (5) an armed state whose members cannot record the replication factor assigns nothing and says so once in the log: the arming has to refuse a cluster with such a member. From T9: arm_request, disarm_request and Mode::Still are built and called by tests only; the gate builds the trigger, the checks over the wire, the proposing and the way back. The assigner has to stand still while an arming is on its way: an AssignMany in between mints, the arming names the epoch counter, and it then stays in the log as an entry that does nothing. disarm_request has to be given the sets led by the ring's owner, not by whoever holds the group, or it cannot see a group under another holder, and the assigner moves that group right after the disarming. A disarming that commits can still do nothing, so the gate reads the state afterwards. And three points on stamps after a disarming, found by reading while the harness case was drawn and not run (ADR 0094, D7, open for T11): a node behind on the lease log that applies a drop, a renaming, their seals and the disarming in one go keeps its old rows and its stamp; at factor 2 such a stamp can leave an acknowledged append on one copy; and after a disarming a stamp passes to a changed set without the answer of a member that is gone. A disarming has to wait until every member has applied the lease log up to it, or clear the stamps it cannot trust."
---

# Delivery 0094 — Agreed replica sets

**ADR:** [docs/adr/0094-agreed-replica-sets.md](../adr/0094-agreed-replica-sets.md)

The plan, progress, and changelog for ADR 0094, the fix for issue 1030: both sides of a
partition acknowledge appends to one log. Task status lives in the frontmatter above; the
table below is generated from it.

## Plan

T1 is done: the defect is shown by three failing tests, and the design is written down.

T2 to T4 are defects found while reading for the design. Each stands alone, changes no
format and needs its own failing test first. They are wanted whatever is decided about
the rest, and none of them turns a partition test green.

T5 to T11 are the fix, in dependency order. T7 is where the three partition tests pass,
at the store, with the test handing out what the lease group would commit. Nothing
changes in production before T11, which arms a cluster.

The record is Proposed. Its four decisions are taken. Everything here is released in
1.4.0, T2 to T4 first (2026-12-27). And on 2026-12-28: it is off by default at first
and an operator turns it on; a group without copies is refused until an operator
accepts the loss, with no timer; and the holder's own disk is in every
acknowledgement. The default factor stays 2, where that last rule changes nothing.

The first partition tests gave every replica the write from before the cut (`level`). A
copy on the far side that lacks the last write before the cut, which a real cluster can
produce, has its test since T7: the taker's own copy lacks the last record, and it is
read from the other member.

## Status

<!-- status-table:0094 -->
| Task | Status | Issue | When | Evidence / notes |
|------|--------|-------|------|------------------|
| 0094-T1 | ✅ done | — | 2026-12-27 | "Issue #1030. crates/mqtt-cluster/src/cluster_store/tests/partition.rs: five nodes with the real store each, cut two against three. All three tests fail on main and are ignored as known defects: at factor 3 both sides acknowledge offset 2; at factor 2 the side without a copy acknowledges offset 1 after the roster shrank; after the heal the log holds offset 1 only. The design was written three times independently (agreed sets in the lease state; sets recorded with requests 1.3.0 can decode; no agreed sets, read all but one), each attacked by a reviewer looking for a schedule that breaks it; ADR 0094 is the first, with the repairs its attack found. By reading throughout: no part of the design is built or run." |
| 0094-T2 | ✅ done | — | 2026-12-27 | "Issue #1030. cluster_log.rs: a batch on a shard writer decides with the state locked, writes with it released and applies with it locked again; the fence a factor change raised in between was assigned back to the batch's epoch, in memory and on disk (the test read 5 where 9 was raised). ReplicaState::raise_fences_on takes the state's gate alone, a batch holds it shared from decision to apply, and a batch's fences are taken only where higher (ReplicaState::raise). The driver raises through raise_fences_on. Tests: a_fence_raised_while_a_batch_is_written_does_not_fall (memory and after a reopen) and a_batch_cannot_lower_a_fence; each fails with its half of the fix taken out. The review of the change found a second write from outside the writers: the collection's delete of a copy the node no longer has to hold (replica_change.rs collect_round). It now waits at the same gate (ReplicaState::alone); before, a delete between a batch's decision and its apply left the batch's entry in the deleted copy, and its fence row could land below the batch's. Test: a_copy_deleted_while_a_batch_is_written_stays_deleted_or_whole. The compare when a fence row is written, which the record names, is not built: with every outside write at the gate nothing writes a lower row after a higher one, and the rows a batch writes are already only those above what the state takes the disk to hold." |
| 0094-T3 | ✅ done | — | 2026-12-27 | "Issue #1030. cluster_log.rs: a takeover re-tagged a key's entries on its own copy from the lowest offset up, then sent them all at once. An owner that died after one of three left [1 at the new epoch, 2 and 3 at the old], and the next merge cut 2 and 3 as a tail from a lower epoch: the test read one record where three were acknowledged. recommit_retagged now goes from the top down: the owner's own copy one entry after the other, and one task for each follower that starts the deliveries in that order, so that the follower is sent and applies them in it. Whatever a re-commit that stopped has re-tagged is then the top of each copy, and tags rise along the offsets. The merge rule is unchanged, so a node of an older release that merges reads such a copy correctly too. Tests: a_takeover_that_stops_half_way_costs_nothing_acknowledged (the owner's writer stops after one and after two of its own writes; fails when the owner's copy goes from the lowest up) and a_takeover_that_stops_in_its_fan_out_costs_nothing_acknowledged (the transport stops after five deliveries; fails when the followers are sent from the lowest up). a_takeover_whose_own_copy_refuses_a_write_leaves_no_new_tag_below_it: the owner's copy stops at the first write it refuses. durable_sim.rs: acked_durability_holds_when_takeovers_stop_half_way, seeded schedules of six owner generations in which a new owner may die in its re-commit, each replica having taken a seeded number of the top entries; with the entries taken from the lowest up instead, seed 0 loses three acknowledged offsets. concurrent_first_touches_recover_a_key_once now asserts the recovery turn itself, since a copy read midway merges whole. Where T5's rules are on (ClusterLog::with_top_alone, from the builder's guard_copies), a follower is sent the top entry by itself first and nothing below it unless it took that one (a_follower_that_refuses_the_top_of_a_recommit_is_sent_nothing_below_it): a copy that refuses and takes writes a moment later, as a store whose barrier lifts does, kept the top at its old tag and took the entries below at the new ones. It costs one more round trip to each follower for each re-commit, so it comes on with those rules. A first version sent the top entry alone, then the rest, and changed the merge rule to keep what lies below a later high tag. Its reviews found three faults: the top written above a hole on a copy that lacks an adopted entry, where a later merge never reached its tag or the key was refused for ever; a given-up attempt of the same epoch served below a later one; and unacknowledged entries of two owners served side by side. Going top down needs no change to the rule and has none of them. One round to the replicas, as before." |
| 0094-T4 | ✅ done | — | 2026-12-27 | "Issue #1030. A group's log is replaced when its replica set changes under the same lease. A caller that still held the old one was given the next offset by it, which the new one gave out too, under an equal tag; an append under way on the old one was acknowledged after the new one had recovered without it. Both tests read Ok(2) from the replaced log. cluster_log.rs: ClusterLog::close, called by the store when it replaces a group's log, after which submit_open hands the record back and the store submits on the group's present log (GroupRoutedLog::submit). Before the new log recovers a key, each log it replaced settles the key (ClusterLog::settle): it waits until nothing is under way for it, two seconds at most, and then lets nothing staged for it commit. The new log's seqs start above the old one's (with_seq_base), because a write of the old log can still reach a copy afterwards. A removal that was under way on a replaced log is made again on the present one. A log that replaces another also re-tags a key's entries above the other's seqs, and a re-commit notes its seqs before it sends them (a_log_that_replaces_another_retags_above_its_recommit): both number a key at the same epoch, and counted from 1 on both a delivery of the old log's still on its way would land under an equal tag. An append whose wait is dropped fails as one without a quorum does (an_append_whose_wait_is_dropped_is_no_longer_under_way): counted as under way for good, it kept a replaced log alive and made every first touch of its key wait out the two seconds. No caller in the broker drops one except at shutdown; the next append to the key no longer waits behind such an offset either. A wait knows which life of its key it belongs to: a key removed while an append was under way and created again by the next one is left alone by the first one's guard, and by the first one's wait, which used to commit into it (a_dropped_wait_leaves_the_next_life_of_its_key_alone, a_wait_that_outlived_its_key_does_not_commit_into_its_next_life). Tests in cluster_store/tests/rebuild.rs, with the owner's writer and the followers holding writes back: a_replaced_log_takes_no_append, an_append_still_under_way_when_the_new_log_reads_is_not_acknowledged, an_append_under_way_is_waited_for_and_kept and a_removal_under_way_on_a_replaced_log_is_made_on_the_new_one; each part taken out (the refusal at submit, the wait, the seal, the seq base, the second removal) fails one of them. A first version refused every append under way when the log was replaced. Its review found that an append nobody sends again (a Will, a retained message sent on subscribe) was then lost, and that a publisher's resend of one the copies had kept was delivered twice. Whoever holds a pending append has to drive it, as the hub's session lanes do: the new log waits for it." |
| 0094-T5 | ✅ done | — | 2026-12-27 | "Issue #1030. Built and tested, and off: the broker passes false for it (build_durable_node_with's guard_copies) until T11. durable_plane.rs: Admission is asked by the shard writers for every replicated write, a follower's and the node's own, before the write reaches the copy; DurablePlane::guard_replica_writes arms it, inside the node's builder, before the driver runs and before a link exists. The floor is the epoch the node's own lease store has for the group. That is the epoch the lease was last minted at, not the start of the tenure, which the state does not hold before T6: it refuses a deposed owner, and a rightful one only until that owner has applied a re-mint of its own lease (a factor change, or two leaders proposing one assignment). The barrier is up unless the replica store was filled before and has kept its rows (ReplicaState::filled: a fence row for a group number no group has, which only the fill writes, and a fence for every group; the fences alone prove nothing, since a factor change's fence raise writes those too, and the mark alone does not either, since it lies in one of the store's files and the store can open without another). A task lifts it once the node has applied up to the first commit this process heard that was made under the leader it follows (openraft's cluster_committed, which is never restored from disk; on a leader it is its own first commit of the term), starting over if the node follows another leader by then; before lifting it gives every group without a fence one at its lease's epoch and leaves the mark (ReplicaState::fill_fences, through ReplicaState::alone). The driver's fence raise for a factor change waits for the lift, and so does the catch-up sweep, which the lift arms afresh. A barred node is not ready (lease_group_ready) and says so once in its log. Tests, each failing with its rule taken out: a_copy_refuses_a_write_below_its_nodes_lease_epoch_for_the_group and a_store_without_its_fences_takes_nothing_until_its_lease_state_is_current, on two planes over a real lease group; a_restarted_node_that_hears_no_leader_stays_barred (the applied index a lease store comes back with lifts nothing); a_restarted_follower_opens_with_its_fences_at_the_leases_epochs; a_fence_raise_does_not_open_a_store_that_came_up_without_its_fences; a_node_behind_its_barrier_is_not_ready; a_factor_changes_fence_raise_waits_for_the_barrier and a_guarded_node_opens_by_itself_and_is_not_barred_after_a_restart (durable_node.rs); a_filled_store_holds_a_fence_for_every_group_and_keeps_them (both store backends, rows at 0 among them, and a fence raise that is not a fill); a_store_that_lost_a_file_is_not_a_filled_store; admission_is_off_until_armed_then_bars_and_then_floors. durable_sim.rs: a_replica_that_lost_its_store_goes_below_nothing_it_acknowledged, seeded schedules in which a replica loses its store in the middle of a generation while ops of deposed owners are on their way to it; without the barrier seed 77 reports epoch-fencing. That schedule cannot show the floor: once the fences are filled they refuse what its catalog counts. Not shown by a failing test: that the commit heard must be of the followed leader's term, that the lift waits for the apply and starts over under another leader, and that the sweep asks no owner behind the barrier. Found by a review round of four readers, each finding traced a second time, and fixed before this was pushed: the fence raise that made a lost store look whole, a barrier lifting inside a re-commit burst (0094-T3 sends the top entry alone first where these rules are on), the sweep's budget spent behind the barrier, the fill's epoch untested. Not built, and written under the ADR's limits: a point confirmed by a quorum (it needs a request to the leader), and a lease leader of an older release. Refusals are counted (Admission::refused) and logged; the metrics, and the barred state on /statusz, are T10's." |
| 0094-T6 | ✅ done | — | 2026-12-27 | "Issue #1030. Dormant: nothing proposes any of it, and a lease state that is not armed is byte for byte what 1.3.0 wrote (the_lease_table_and_every_request_keep_the_1_3_bytes, unchanged and passing). lease_raft/agreed.rs: an armed LeaseMap holds, for every leased group, its set (holder first), the epoch its holder's tenure began at and its chain of unsealed (epoch, set) entries, and the names of the nodes those mention. Four requests, appended as variants 5 to 8: Arm { at, names, sets } gives every leased group its set in one entry, applies only to the epoch counter it names, mints every lease again under its holder and chains the lease it replaces, marked as from before the arming (Counted::Legacy), with the tenure left at the epoch the lease had; Place { names, changes } changes sets, each change against the epoch it names, minting one epoch and chaining what it replaces, the tenure moving only with the holder, every member of a new set carried with its name, and a group moved once in one request; Seal { seals } removes a group's entries below the epoch it names and none at or above it, so a seal that lost the race with a set change keeps that change's entry; Disarm { at } applies only with every chain empty, no factor change open, a lease in the table and the counter it names, and leaves the bytes of a state that was never armed. Armed, the older requests do nothing, except SetReplicas while no group has a lease. Limits, each a pinned literal: 256 groups, 7 members, 16 chain entries from changes that keep the holder and 32 in all, 1024 names of at most 255 bytes. Armed bytes: ten 0xFF, a format byte, then the table, the record (written whether set or not) and the sets; the decoder takes the armed path on the marker alone and never falls through. A copy of 1.3.0's decoder fails with a bad varint on every armed state and every cut of one, and reads the state after a disarming (a_release_without_agreed_sets_fails_on_an_armed_state_and_reads_the_others). LeaseMap::refusal says why a request would change nothing; the read side is one view of one state (LeaseStore::lease_view), tenure_start, a three-valued copy_wanted, the names, and LeaseStore::older_release_blockers (an armed state, a stored snapshot of one, log entries of the new requests, refused ones too). T5's floor now reads tenure_start: the same number while not armed, and on an armed state a holder's write from before its own set change is taken (a_copy_takes_a_write_from_the_start_of_the_tenure_and_none_below_it; fails with the floor at the lease's epoch). invariants.rs: check_agreed (one state) and check_lease_step (one applied request), and LeaseLog::observe_step, which feeds the mint history from what a request changed; every rule of both checkers has its own fault text, is broken by hand once, and the test asserts that text. durable_sim.rs: agreed_sets_keep_their_rules_across_seeded_schedules, 1000 seeded schedules of every request, fitting, late, twice and malformed, checked after each apply against both checkers, the mint history, a decision made in the test from the rules as written on whether each set change should have applied, an independent count of each group's unsealed epochs, a second replica, a replica rebuilt from the state's bytes part of the way, and a copy's floor. Each of 47 rules in apply, the decoder and the read side, and each of the 49 rules of the two checkers, was taken out or changed once, and a test fails for each. A review round of five readers, each finding traced a second time, found before this was pushed: one request could move a group twice and leave an epoch on its chain that no node ever held (a group now moves once in a request); a member the state named already entered a set without its name, so a node whose id collides with a named one could (every member now comes with its name); the checker tests asserted only that some fault was reported, so most rules could be deleted unseen; the sweeps' refusal rule compared apply with itself for a set change (the test now decides for itself); a request's names were searched once for each member (indexed once now); and several comments said more than the code does about the tenure's start at an arming. Golden bytes for the armed state and for the four requests are this release's own and are frozen when 1.4.0 is. Not in this task: anything that proposes a request, the guards outside the state machine (listed under T7, T9 and T10), the read rule for a chain entry, and the request that accepts a loss." |
| 0094-T7 | ✅ done | — | 2026-12-28 | "Issue #1030. Off in the broker: the switch rides on the copy rules of T5, which the broker passes false for, and nothing arms a lease state. The store takes a group's lease as a grant, the set and chain by node name with each name checked against its id (cluster_store/grant.rs), and builds the group's log over the set the lease state names; a log is keyed on whether the state is armed as well as on the epoch. A key's first touch at a new epoch is a takeover (cluster_store/takeover.rs, the rule in cluster_store/agreed.rs): the replaced logs get their wait; this node's own copy is fenced through its writer before any frame at the epoch leaves the node, and what its fence was before is read only from a copy that has its fences from the lease state; the members of the earlier sets are fenced and each is read only after it answered; one witness per earlier epoch is merged and no other copy; the truncation mark is re-committed, then the entries, numbered above every tag read; a key whose earlier epochs cannot be read is refused with its reason and nothing written for it. A log over an agreed set counts a write only with its holder's own copy and sends no follower a write that copy did not take (ClusterLog::with_holder_copy), for every write it counts. The round holds no lock while an answer is out, ends a wait when its outcome is decided, and asks a silent member once a second and not once a key. A removal and a retirement reach the members of earlier sets; the hub is told the tenure's start; the grant is made once for a version of the lease state. Tests: the three partition tests run and pass with their assertions unchanged, with two controls; cluster_store/tests/agreed.rs holds the takeover's rules one by one; an unarmed store sends frame for frame what the store sent before this task, against a recording from the commit before it; and cluster_store/tests/schedules.rs runs 400 seeded schedules over five real stores, with lease moves to sets no planner would propose, cuts, links that stall after a few frames, restarts and one lost store, and checks that no offset is acknowledged twice and that the holder at the present epoch never serves without everything that was acknowledged. Taking a rule out fails a test: more than 70 such changes were tried over the task, each named in its commit. Five fail nothing, with their reasons there: the four places where the write rule counts, which cannot be reached while a write the holder's copy refused is not sent, and a guard against reading a member twice. Two more fail no seeded schedule, whose steps run one after the other, and fail a unit test: the fence on the holder's own copy, and reading a member only after its fence was answered. A review by five readers, each finding checked by a second, came before the first commit of the takeover; two defects it found are fixed in it. Not built here, and named for later tasks: what vouches for a copy is a stand-in (a peer's verdict is tied to its own gossip set, the own copy counts on any stamp), and placement still decides ownership first, so a holder the lease state names and gossip does not answers NotOwner (T8); a mark for a removal that an earlier member missed (T8); a retirement waits for a dead member of an earlier set until the seal, which T8's carry and seal end; a member that refuses the fence at once is asked again by every touch, with no pause as for one that is slow, and one interleaving of two keys' touches has no test, the first waiting for the other's renewed fence and then counting the read it already holds (both T8, with what vouches); the leader's side, the hold and the seal (T8, T9); the design's model with checker functions was not built, the seeded schedules run the real stores in its place." |
| 0094-T8 | ✅ done | — | 2026-12-29 | "Issue #1030. Off in the broker: every production call site passes guard_copies false and nothing arms a lease state; the unarmed paths were shown unchanged step by step, by frame recordings, golden bytes and the multi-node and real-broker suites. What vouches for a copy is its facts: a store that has its fences, and a start per group that the fill and every emptying raise. The takeover judges every copy by them, its own too, entry by entry, over frames of protocol 17 that carry the facts; the entry from before the arming is read from a vouching majority, or from every member with one that vouches. Placement holds a copy of the agreed sets beside the set gossip forms: armed, the store asks the lease state first, the sweep stamps toward the lease state's sets, and health, the gauges and the drain read them. A copy takes a write by what its node's lease state says of the node (the writer's gate) and is emptied by one task, where nothing names it and its fence is below the group's present epoch or where it is named only above its fence, never while the entry from before the arming stands. A removal under an unsealed chain keeps a mark at the key's committed top. A holder lists a group after its fence, takes every key over, writes a record that names its epoch, and refills its own copy where that was lost; a task the driver owns carries the groups its node holds; read_carried and seals_for give the one seal a record allows. Tests: the rules one by one (cluster_store/tests/agreed.rs, custody.rs, cluster_log.rs, lease_raft/agreed.rs); two seeded worlds over five real stores, schedules.rs and carried.rs, the second with several keys, acknowledgements, removals, gated writes, emptied copies, late frames, a lost store and seeds that begin before the arming: 5,000 seeds, each served and written at the end; and every rule of the design taken out once: 45 mutations, the second world failing a seed for 25, the first for 7, the named unit tests for 40, none failing nothing. Each step was reviewed by independent readers, every finding tried by a second. Not built here: the seal's proposal with the rest of the leader's side, and the cases that need a real lease group, a disarming at the end of a schedule among them (T9); the gauges, the hub's unit for a held group and the command that accepts a loss (T10); the gate, and the refill of members of the present set (T11). Found for the planner by the second world: a node with rows from before the arming must not be named alone before a group's first seal, and a chain has to be sealed before it reaches its limit. Known gaps of the tests: what the second seeded world cannot show is listed in its module doc, and twenty of the 45 rules are held by unit tests alone (changelog, 2026-12-29)." |
| 0094-T9 | ✅ done | — | 2026-12-31 | "Issue #1030. Off in the broker: the planner's task starts only where copies are guarded, which no broker does, and nothing arms a lease state. The rule is a pure function (planner::rule::plan) with its own tests and a seeded world; the task that calls it, the reads it leans on and the arm and disarm requests are built and called by tests only. Shown on real nodes by the harness crates/mqtt-cluster/src/durable_node/cut.rs: twenty-eight tests, among them the two sides of a cut at factor 3 and 2, a dead holder, a carry and its seal across a cut, a node that lost its disk, a leader that dies between a set change and its seal, a lost lead, a missing quorum of the lease group, an absent member, a node behind on the lease log, a member that lost its stores, a holder that stops, a leaving node, a far-behind node, clients that write while a group is carried, an arming that the old holder does not hear of, and a disarming that one node does not hear of at factor 3 and 2. Each case was run with the rules it leans on taken out one at a time; what each catches and what it does not is in the changelog below. ADR 0094 has the rule as built, what it costs, and what the last two cases show and do not draw." |
| 0094-T10 | ⬜ planned | [#1030](https://github.com/mbilling/fss-mqtt-broker/issues/1030) | — | "Size M. T11 must not ship without the gauges. With them: the refusals T5 counts (below the floor, behind the barrier) as metrics, and whether the node is behind its barrier on /statusz. Also a gauge for the keys a catch-up sweep finds held as a truncation mark below a member's entries, which today is a debug line: a member's entry above the mark that was never committed keeps a group unstamped until the key is written again. And what makes two waits visible that T8's choices 2 and 11 add: a follower that refuses a new epoch's writes because it is behind on the lease log, which pauses a factor 2 group, and a first stamp that waits for a member its group names, which has no timer. The request that accepts a loss is appended to the lease requests and removes named members or entries; a seal is not that. The factor change on agreed sets is format work, has to say what a disarming in mid-change does, and has to land before T11 arms anything; the factor-change driver already holds a proposed change while armed (T8). A gauge for chain length that warns long before 16. And a gauge for GroupRoutedLog::removals_not_sent, the removals a member of an earlier set was not sent because it had its share on their way: until the group is sealed such a key can come back from that member where its removal's mark reached no write quorum or the key had nothing committed. And the rows a hole in a chain leaves: a key removed while a node was not named, whose removal did not reach that node, stays there as rows nothing reads after the seal (custody.rs says why the copy cannot be emptied sooner); a pass that collects them, or a gauge that counts them, belongs here. And a refusal an operator can tell from an ordinary unread chain when the entry from before the arming is held because as many copies were lost after the arming as a majority has: that hold has no exit but the command that accepts the loss. And a group the armed lease state leaves without a holder, between a holder's loss and the next placement: every node answers that it is another's, so a scan of the sessions reports a complete view without that group's sessions; the hub's unit for a held group has to cover it. And what the armed sweep waits for without a metric: the groups whose set the lease state cannot name in full (a warning once an arming, and a line at every sweep), and the groups a holder has not healed because its carry is pending; and a holder the lease state cannot name, whose group's sessions the owner by gossip accepts and its store refuses to keep, which belongs beside the misnamed-id warning as an alert. And the copies a factor shrink left to collect when the state armed: the collection is dropped at the arming and is not taken up at a disarming. And the copies a node empties: how many requests its task has been through (Admission::purges_done) and which groups wait (purges_waiting) are kept and shown nowhere; a purge that cannot write is tried again every five seconds and only logs. From T8: the hub's unit counts every held group, one whose holder gossip has buried (Placement::holder_buried) and one with more unread sessions than the quarantine takes, and it lands before T11; gauges for carry_status with the reason a group waits, for the gate's refusals by kind (Admission::refused_by_gate), for the marks that removals under an unsealed chain leave, which nothing sweeps after the seal, and for the copies outside custody, which stay while their fence stands at the group's present epoch (choice 12); a carry that is refused on sixteen keys begins none behind them and takes them in the same order at every try, so that wait has to be visible too; the command that accepts a loss is also the only exit for a first stamp's wait and for an entry whose member is gone, and it has to leave the holder reading a copy that vouches, not drop the entry and with it the holder's own intact copy; the metric help and the runbook texts that read the health's smallest set as the write floor refusing, and the help of mqttd_decommission_pending and the drain's start log, which speak of hand-offs alone; the health's two numbers, which can come from two groups, and the caught-up gauge, which reads near zero after an arming until each group's first seal; and the hub's reap of retained clears, which still goes by the lease group's roster. From T9: the planner takes the set of leaving nodes as an input that a broker leaves empty (NodeParts::leaving); the drain has to fill it, or an armed drain never ends. The planner's board (planner::run::Board) holds what the gauges need: each held group with its reason, the mode, the reads under way. And the hub's half of 'no PUBACK on the side that cannot serve' is here (choice 7): the store's half, that an append on that side is refused while the cut stands, is shown by the harness." |
| 0094-T11 | ⬜ planned | [#1030](https://github.com/mbilling/fss-mqtt-broker/issues/1030) | — | "Size M. Little code, but it carries the rollback story. This is the task that changes behaviour in production. It also turns on T5's rules (build_durable_node_with's guard_copies) and has to say when: a node without lease state cannot know whether the cluster is armed, so its barrier has to go by the setting, yet the barrier's point is sound only under a lease leader of this release. And it decides whether that point has to be one a quorum confirmed, which needs a request to the lease leader under the new protocol version. From T6: no new request before the gate is open, and LeaseMap::refusal before the first arming, since a refused one is already in the log; arming only on settled views, so that the set named for the time before is the one the holder counts over; before a disarming the planner stops and every set is brought to what the unarmed rule forms; after it a new snapshot on every node and a purge through the disarming entry, and only then a rollback is safe (LeaseStore::older_release_blockers); the armed golden bytes are frozen here. From T8: a disarming finds copies that nothing names still in place, and members without a stamp where such a copy kept them hollow before the group's first seal; after it every node's key list counts again, so a key removed since, still listed by such a copy, keeps a member that needs a new stamp from getting it. The disarming's purge has to take those copies, or say that it does not. And a member that was dropped and named again while the entry from before the arming stood holds a stamp for a set it was not in throughout: a disarming must not let that stamp vouch for what was written meanwhile. And guarding a node's copies counts the copy's rows in one pass over every key, on the thread that starts the node and under the copy's lock: on a large store that belongs on a blocking thread before the gate turns the guard on. From the reviews of the removal's mark: the Local durability tier commits an offset on the holder's copy alone, and a mark or a truncation at it hides a later holder's quorum write there; the gate has to say whether the Local tier is refused under agreed sets. A holder restarted at its epoch numbers a key's attempts from what it reads, and a follower it did not read can hold a higher one. From T8's end: PROTO_MAX goes to 17 and the four frames are frozen; every node is guarded and its store filled before the arming; the cluster arms only when every member of every set the Arm names holds a caught-up stamp that covers that set and no hollow key, held against the Arm's sets and not gossip's, the stamps read over the new frames; no arming while a node still has copies of a factor change to collect; a node that has not applied a disarming refuses the appends of an epoch it does not know or whose agreed set does not name it, which at factor 2 pauses those groups that long; whether a disarming mints an epoch for every lease, which would let the guard of choice 12 go; the lift point now also decides what a copy vouches for, since the fill takes the copy's start from the lease state there; on a guarded cluster that is not armed a follower behind on the lease log refuses a new holder's first appends (choice 10); ReplicaReadFrom lacks the version check for every page that the new reads have; before anything arms, the refill of members of the present set that missed a carry or were named again, a step no other task holds; and content acknowledged at the Local tier on an old holder alone is not covered by the carry's record. A checklist for the arming, from limits the ADR states in prose: (1) a hard gate, T10's work first: while a group is held, or its holder is buried and the leader cannot move it, a publish that matches no session the node knows is acknowledged and stored nowhere once the hub's quarantine has run out (D6); (2) a lazy truncation that only the holder's own copy took, and then lost, is served again; (3) a store that lost its rows and opens on its old commit can vouch for epochs it holds nothing of, which this task decides; (4) the planner's forced set change is built (T9): on an armed state the assigner moves nothing, so without it a group whose holder is lost stays unserved; (5) an armed state whose members cannot record the replication factor assigns nothing and says so once in the log: the arming has to refuse a cluster with such a member. From T9: arm_request, disarm_request and Mode::Still are built and called by tests only; the gate builds the trigger, the checks over the wire, the proposing and the way back. The assigner has to stand still while an arming is on its way: an AssignMany in between mints, the arming names the epoch counter, and it then stays in the log as an entry that does nothing. disarm_request has to be given the sets led by the ring's owner, not by whoever holds the group, or it cannot see a group under another holder, and the assigner moves that group right after the disarming. A disarming that commits can still do nothing, so the gate reads the state afterwards. And three points on stamps after a disarming, found by reading while the harness case was drawn and not run (ADR 0094, D7, open for T11): a node behind on the lease log that applies a drop, a renaming, their seals and the disarming in one go keeps its old rows and its stamp; at factor 2 such a stamp can leave an acknowledged append on one copy; and after a disarming a stamp passes to a changed set without the answer of a member that is gone. A disarming has to wait until every member has applied the lease log up to it, or clear the stamps it cannot trust." |
<!-- /status-table:0094 -->

## Progress

2026-12-27. The three tests fail on main as intended. Each also pins what the fix must do:
the cut-off holder, which has its write quorum, is acknowledged, and the other side is
refused with `NoQuorum`.

- factor 3: "the side that took over answered Ok(2) where it has to refuse with NoQuorum;
  the cut-off holder was acknowledged at Ok(2)";
- factor 2: "the side that holds no copy of the log answered Ok(1); offset 1 was
  acknowledged before the cut, and the group has to wait for a copy";
- after the heal: the log holds `[(1, "before")]` where `[(1, "before"), (2, "cut-off
  side")]` was acknowledged.

No tier runs them while they are ignored, so that they still fail, and for these reasons,
is checked by hand until T7 removes the ignores.

2026-12-28. T7 removed the ignores. The three tests run in every tier and pass, with
their assertions unchanged, over a lease state that holds agreed sets: the harness hands
each node what the lease group would have committed, and the store refuses the side
that cannot read the old set, with the reason `chain-unread`. In the broker the lease
state is not armed, and there the defect stands until T11.

2026-12-28. T8's design is written and was attacked from four sides: 23 points held up,
six of them fatal to the design as it stood (what vouches before a group's first seal,
the removal mark, the gate in the shard writer, a disarming). It is being repaired and
attacked again before more of it is built. Nine of its choices are the maintainer's and
are not taken. Built so far, both independent of those choices and both dormant: the
listing of a group's keys on a copy, and the pause of a member that refuses the fence.

## Changelog

- **2026-12-27** — The defect shown as three known-defect tests; ADR 0094 written as
  Proposed from three independent designs and their reviews; the tasks listed under
  #1030.
- **2026-12-27** — O1 decided by the maintainer: every fix is released in 1.4.0, the
  three small ones (T2 to T4) first.
- **2026-12-27** — T2 done: a fence raised while a batch is written no longer falls.
- **2026-12-27** — T3 done: a takeover that stops half way no longer costs acknowledged
  entries.
- **2026-12-27** — T4 done: a group's replaced log gives out no offset and reports no
  commit.
- **2026-12-27** — T3 and T4 built a second time after their reviews: the re-commit goes
  from the top down and the merge rule is as it was; a replaced log's appends under way
  are waited for before they are refused.
- **2026-12-27** — T5 done: a copy refuses writes below the tenure start, and a store
  without fences waits for its lease state. T6 done: the lease state can hold each
  group's set, chain and tenure start, and the nodes' names.
- **2026-12-28** — The other three decisions taken by the maintainer: off by default,
  no timer on a group without copies, the holder's own disk in every acknowledgement.
- **2026-12-28** — T7, the store: routing over the agreed set, the takeover, and the
  write rule. The three partition tests pass. Dormant: nothing arms a lease state.
- **2026-12-28** — T7 done: the round's waits, removals to earlier sets, the hub's
  epoch, the kept grant, and seeded schedules over five real stores.
- **2026-12-28** — T8 begun, two parts that depend on none of its open choices: a copy
  lists a group's keys, also one that holds only a truncation mark; and a member whose
  link is up and that refuses the fence is left alone for a second, with the test of a
  touch that holds a read while another key's touch fences the member again.
- **2026-12-28** — A defect of the catch-up sweep, in 1.3.0 too, found by the attack on
  T8's design and fixed by itself: a copy that held a truncation mark and no entry was
  stamped caught up while a member held entries above the mark.
- **2026-12-28** — T8, a third part that depends on none of its open choices: a
  witness gives what it took at its entry's epoch or later, and a key's first touch
  with nothing to read goes on above the mark its holder's own copy holds.
- **2026-12-28** — T8's design repaired twice and attacked three times. The last attack
  left one fatal point, which was in code already built and is fixed: a key's first
  touch with nothing to read numbers above this log's own earlier try at the key.
  Twelve other points stand against the design, eleven of them small; they are with the
  steps they belong to. Twelve choices are the maintainer's.
- **2026-12-28** — The maintainer took the recommended option in all twelve of T8's
  choices (ADR 0094, "The choices of task T8").
- **2026-12-28** — T8, the copy's start: one stored epoch a group, decided group by
  group when the store is filled, never lower; what a copy says of itself (filled,
  start, stamp); a deleted key raises its group's start on a filled store. Read by
  1.3.0 as fences of groups it does not have, pinned on both engines.
- **2026-12-28** — T8, the rules: the lease state says at which epochs it names a node,
  and what a copy may take, keep and vouch for is written as functions of that and of
  what the copy is, with a table for every line. No caller yet.
- **2026-12-28** — T8, the read that carries a copy's facts: two frames appended under
  peer protocol 17, which no build offers; the plane answers from the copy alone, under
  one lock; the read frames from before are answered as before on an armed node.
- **2026-12-28** — T8, what vouches: the takeover judges every copy by what it is,
  entry by entry, its own by the same rule as a member's. A stamp alone no longer
  vouches for an agreed epoch: the second way to the defect, a copy that was lost and
  stamped again, is refused in the store, at factor 2 on five real stores too. For the
  entry from before the arming that holds for a store lost after the arming; and that
  entry's stamp is still shrunk by the gossip sweep until the armed sweep is built, so
  a member's death before the first seal leaves it unread (ADR, costs).
- **2026-12-28** — T8, the entry from before the arming is read from a majority that
  vouches, or from every member when all answered and one vouches, every copy's mark
  taken (choice 3). A follower that was hollow at the arming no longer holds a group
  of two for good.
- **2026-12-28** — T8, from the review: a member whose link cannot carry the read with
  a copy's facts is sent nothing, its fence neither (it was fenced at every touch);
  the chain shape the pre-arming bound rests on is asserted.
- **2026-12-28** — T8, a member that refuses the fence at once is asked again after
  half a second, the lease group's heartbeat; one that was slow to say no after a
  second, as before.
- **2026-12-28** — T8, from the review: read from all of its members, the entry from
  before the arming asks that the copies standing from before the arming meet every
  majority (a copy lost after the arming is not one); a member whose link cannot
  carry the read is fenced once and not read; the chain-shape bound fails closed in
  a release build too.
- **2026-12-28** — T8, armed, the store asks the lease state who holds a group before
  it asks placement: the holder serves whatever gossip says, and reports its sessions
  unread when it cannot read its chain, where it reported a complete scan without
  them.
- **2026-12-28** — T8, from the review: a member that was fenced over a link without
  the read is fenced once more when its link carries it, before it is read.
- **2026-12-28** — T8, placement holds a copy of the agreed sets beside the set gossip
  forms, pushed by the driver with the names the lease state holds. Armed, the owner
  it gives is the lease state's holder, buried or not; the sets it gives are still
  gossip's.
- **2026-12-28** — T8, from the review: the sweep, the factor change and the drain
  read the gossip set with the owner gossip gives, as one pair, until they read the
  agreed sets; a targeted catch-up hands a copy only to a member of the agreed set;
  a holder the lease state cannot name is no committed owner.
- **2026-12-28** — T8, armed, the catch-up sweep goes by the set the lease state
  names for a group: a copy is stamped for the set of the entry from before the arming
  while it stands and for the present set after, and gossip burying a member shrinks
  no such stamp. A set that cannot be named in full is held, stamp kept; a first stamp
  waits for the nodes its own group names; a node nothing names holds no stamp back
  once the entry from before the arming is gone; the holder asked is the lease
  state's; a holder waits for its carry. A change of the sets a node is stamped for
  arms one sweep at the usual spacing. The factor change verifies and collects nothing
  while the state is armed, and a proposed factor is held.
- **2026-12-28** — T8, from the review of the armed sweep, before it was pushed: the
  number that arms the sweep takes in the holder and whether the entry from before
  the arming stands (the seal of a group whose set did not change armed nothing); a
  change of the sets after the sweep stood down begins a whole arming; a node the
  present set dropped asks for no re-commit; the one warning names the groups whose
  set cannot be named. Left for the refill that goes with the carry: a member dropped
  and named again keeps its stamp and can lack a key written meanwhile (ADR, costs).
- **2026-12-28** — T8, a copy counts its keys group by group, and a node empties the
  copies its lease state no longer wants (choice 12): a pass every five seconds lists
  them, one task empties a group at a time in sections, stamp first, then the start
  raised to the fence and the keys removed; fence and start stay. A stamp the sweep
  decided on before a purge is not laid after it, and a purge arms a sweep. From the
  review of the armed sweep's push: a group whose present set does not name the node
  is not counted as pending, so the sweep does not use its budget up on it.
- **2026-12-28** — T8, from the review of that push, which went up before a second
  reader saw it: on a group without keys the sweep laid a stamp for a node its set
  names anew and the pass took it, every few seconds for good; a stamp alone now goes
  only where nothing names the node. A purge that could not write no longer arms the
  sweep; a section lists only the keys it removes, and the index it lists by is
  dropped when no group waits; a store that keeps no count pays a branch an op again,
  where the push had it pay a lookup; a node the present set dropped still waits for
  a member's answer when that alone decides its stamp.
- **2026-12-29** — T8, the writer's gate: a guarded node's replica writer puts every
  write to the custody rules before its copy takes it, op by op inside the batch's
  decision, against the fence before the batch. What is refused stores nothing and
  raises no fence; a copy that has to be emptied first is asked for at once. An
  append of an epoch the node's lease state has not minted is refused on any copy
  (choice 10), and a node named anew refuses the first write of that epoch until it
  is emptied (choice 12). One older test is re-cut to write at epochs the node's
  lease state has minted.
- **2026-12-29** — T8, from the review of the writer's gate: the task that empties
  copies no longer pauses as a whole after a purge that could not write, which let one
  group on a failing file hold back every group after it; only that group waits. A
  store that is not filled is not asked to empty anything. Every rule of the gate is
  now reached through the batch apply by a test, two groups with different readings in
  one batch among them. Still to write, from the step's list: the tests that count how
  often the copy is asked for its rows, the one of a node that is behind at a
  disarming, and the ones over a real two-node lease group.
- **2026-12-29** — T8, what the holder says when its own copy is held: the lease
  source says what the state names this node, and a takeover whose own copy did not
  take the fence asks the custody rules why, for the words. A newcomer holder with
  rows before the first seal is refused with `own-copy-held`; a copy that is being
  emptied first says so. The seeded five-node harness still applies its followers'
  writes without the gate; that goes with the second seeded world.
- **2026-12-29** — T8, a removal under a chain that is not sealed keeps a mark
  (choice 7): the holder truncates the key up to the highest offset it ever reached,
  keeps that as the key's start, and gives the key no offset before a write quorum
  holds the mark. Where the design's text and the code differed, the code was
  followed and the difference is named here. A key that never reached an offset is
  removed as before, where the design sent nothing: a follower can hold what the
  log never read. Whether the chain is sealed is read from the lease the log was
  found under, not from the list of earlier members, which is empty also when every
  earlier member is in the present set. The removal wakes the waits of the life that
  ended. Two existing tests were re-cut: a member of the present set is sent the
  mark, not the removal. Not built from the design's list: the reader other than the
  holder in the factor 2 test, which asserts on the follower's copy instead.
- **2026-12-29** — T8, from the review of the removal's mark (three readers, each
  with a second reader; no build or test run by them). The mark as first built stood
  at the highest offset the key reached, a failed attempt's included, as choice 7 and
  the design say. On the holder's copy alone, before a write quorum had it, that mark
  hid what the next holder acknowledged at those offsets when the old holder's copy
  was read again: an acknowledged write lost, which the removal from before did not
  lose. The mark is now the key's committed top, the next life is numbered above
  that, and an attempt above it is left for the next life to write over. Also from
  the review: a key the log has let go keeps a mark at every later removal by that
  log, so that a truncation still on its way cannot land above a key begun again at
  1; the removal to earlier members goes by the lease the mark was chosen by, where
  a lease read again could name a member that was just sent the mark; a log replaced
  while it counts a mark hands the record to the present log; the plain removal
  wakes the waits of the key it removes. Not closed, and now named in the ADR: an
  attempt that was never acknowledged, above the mark, can be read back where no next
  life wrote over it; and under a sealed chain a member that misses a removal still
  hides what the key is acknowledged next below its old mark, as before.
- **2026-12-29** — T8, from the second review of the removal's mark (two readers, each
  with a second reader, read only). The reworked removal held on its main path: the
  next life's tags rise on one log, across a log replaced at its epoch, and across a
  restart for a key that keeps a mark. One fault found, older than this work and on a
  cluster that is not armed too: a removal that leaves nothing of a key also forgot
  its count of attempts, the next life began at attempt 1 again, and a follower that
  still held an attempt of the removed life at a higher number answered that it had
  the next life's first record and stored nothing. A key the log holds nothing of now
  starts above every attempt number the log has given out. Three more points are
  recorded and not built: the Local tier's committed top is on one copy (T11 decides
  whether the tier is refused under agreed sets); a retained topic's start above its
  floor that reached no quorum leaves a lone mark; a restarted holder numbers from
  what it reads.
- **2026-12-29** — T8, the group listing on the wire: frames 38 and 39 behind
  protocol 17 (a request with a group and a cursor; a page of keys with the copy's
  facts), `ReplicaTransport::list_group`, the plane's two arms, and the peer
  transport's paging: each page asked after the cursor the one before gave, the link's
  version looked at for every page, the facts taken at their least, the whole listing
  given up on a page that does not come or a cursor that does not move. A group
  number off the wire that is no group's lists nothing; the design did not say. Not
  built from the design's list: the arms for the frame in the store's test
  harnesses, which come with the carry that asks for a listing, so that they are
  exercised when they land.
- **2026-12-29** — T8, from the review of the numbering fix and of the group listing
  (two readers, each with a second reader, read only). The numbering fix as first
  built, every first write above the log's highest attempt number, made another case
  wider than it had been: a holder that restarts at its epoch numbers from 1 again,
  and every copy that had missed a removal then held a higher tag than the next
  life's records, where before only a key with a failed attempt did. Taken back. The
  count of a key's attempts now outlives its removal only where the key had an
  attempt beyond what was committed, and every other key is numbered as it always
  was. On the listing: no fault in the frames, the paging or the tests; a listing
  builds the copy's key index and nothing drops it until a purge pass does, which
  the comment and the ADR had wrong. When the index goes after listings is the
  carry's to settle: a drop at each listing's end would build it again for every
  group a member is asked for.
- **2026-12-29** — T8, the carry (step 16 of the design), in the store and called by
  nothing yet. In five commits: the test harnesses answer a group listing; a refusal
  keeps the name of its rule inside the store, and the record's key and format; the
  listing after the fence, each member's counted by the rule a key's takeover reads an
  entry by; the shortcut for a holder whose own copy holds the record; and
  `carry_group` with its status. The plan was written from a map of the code and
  attacked by two readers before anything was built; twelve findings, each answered
  in the plan. Where the build leaves the design's text: the shortcut has three
  conditions the design did not name (the copy vouches, the key runs from its mark,
  a holder that came back holds something of the key); a listing that does not count
  still adds its keys; the record is written with the write floor on; the own copy is
  listed a second time before the record; the lease state is asked again before the
  record. Not built, and named in the ADR: the refill of members of the present set
  that missed a carry or were named again (pending points 11 and 13), which becomes a
  step of its own before T11; content acknowledged at the `Local` tier on the old
  holder alone (17, T11 decides); the sweep of mark-only keys after the seal (18).
  Left for the next steps: reading the record and the seal (17), the task that calls
  the carry, its back-off, the idle key index and the listing's cost on the async
  worker (18).
- **2026-12-29** — T8, from the review of the carry (four readers, each finding
  checked by a second, read only; no fault that loses or hides an acknowledged
  write was found, and the record's promise held against every schedule tried).
  Fixed: after a carry on a store that had been lost, the next call answered "filled
  again", as if no record had been written, and a record that fell short looked
  finished; a carry that took every key over and could not write its record listed
  the earlier sets again at every call, and waited for good once their members were
  gone; two carries of one group could run at once and write two records; the kept
  answers could name a group this node no longer holds, and one was kept for a store
  that carries nothing. Tests added for each, and for what had none: a listing that
  does not count adding its keys, a mark counting as something held, a touch under a
  replaced entry, a refusal in the second pass, a carry dropped half way. Texts
  corrected where they said more than the code does: the third condition of the
  shortcut narrows the restart gap and does not close it; a hole in a key can come
  from appends handed in together when one batch could not be stored; a change under
  the same holder asks nobody only where nothing older is unsealed. Not built: a
  schedule with clients appending and removing while a carry runs.
- **2026-12-29** — T8, the record read and the seal it allows (step 17 of the
  design): `LeaseMap::seal_for`, and in the store `read_carried` over the present set
  and the chain's sets with `seals_for`. No caller in the broker; T9's planner calls
  both. The seeded schedules now seal only by what a carry's record allows (see the
  next entry for what that sweep does and does not show). The lease-state simulation
  checks, for every seal it draws,
  that `seal_for` answers exactly where the seal would change the state. Where the
  build leaves the design's list: the test over a real link applies the seal to a
  lease state in the test and not through a lease group of two nodes; the case of a
  newcomer with rows as the present holder is not built. On the six seeds the
  schedules name as each catching one removed rule: with each rule taken out as
  reconstructed here, five are caught by one of the six, and one (a write the
  holder's own copy refused goes to the followers) by no seed up to 2,500, before
  this change and after it alike. So either the seeds had moved already or the
  reconstruction differs; step 20 takes each rule out again and finds them anew.
  From the review bot: the seal is tied to the epoch the record names, never to the
  group's present one; the reason of a waiting carry stays a label, as the gauges
  will show it.
- **2026-12-29** — T8, from the review of the record read and the seal (two readers,
  each finding checked by a second, read only). No seal was found that is unsafe to
  apply, whatever the lease state did between the carry, the read and the seal. Fixed:
  a member that gave no answer over a link that carries a copy's facts was asked a
  second time for the record alone, so a slow member cost two timeouts and came back
  looking like one on an old link; it is asked once. The seeded schedules said more
  than they showed: every seal came from the holder's own copy, at the present epoch,
  in the step of the carry. Now another node reads the records over its own links,
  and what that allows is sealed one step later, after whatever that step did to the
  group: 2,500 seeds, 2,958 seals, 165 of them at an epoch the group had left by then,
  nothing acknowledged missing. Still not shown by the sweep, and said so in its
  comment: its world has one key, which the holder has just served, so the carry
  there takes no client key over; the second seeded world (step 20) is where several
  keys belong. Texts corrected: a carry whose record reached no quorum can still be
  followed by a seal; a member the lease state has no name for is asked nothing and
  is not among the copies reported.
- **2026-12-29** — T8, the task that carries (step 18 of the design, first part: in
  the store, not started by the driver yet). The plan was written from a map of the
  driver, the sweep's hook and the test harnesses (three readers) and attacked by
  two more before anything was built: seventeen findings, one a blocker for the
  driver wiring that comes next. Where the build leaves the design: the task and the
  pending answer read the lease state through one new method of the store's lease
  source (what this node holds of a group: its lease version, its epoch, whether
  earlier sets are left), since the store holds no lease store and the test rig's
  source is none; the answers are kept with the lease version read before the
  carry, by `carry_group` for every caller; a carry is pending until its first
  answer at a version, a refusal too, where the design kept it pending until
  carried (the attack showed a group refused for good holding the sweep's heal for
  good); the task keeps its carries across its looks, so a group that waits holds no
  other; the task says that it runs through a guard that takes the word back when it
  ends. The copy's key index gets a mark of its last use and the driver a check
  every sixty ticks. From the review bot's notes on the commit before: the record
  read asks sixty-four copies at a time; the seeded schedules apply the last owed
  seal before their last read. On the sixth rule seed: the rule no seed catches as
  reconstructed, "a write the holder's own copy refused goes to the followers", is
  held by unit tests of the log
  (`a_write_the_holders_copy_did_not_take_is_not_counted_and_goes_to_nobody` and
  four more fail with it taken out); the seed list now says so, and finding a seed
  for it stays with step 20. Not built: a rotating start for the carry's keys.
- **2026-12-29** — T8, the driver owns the task that carries (step 18, second part).
  The node builder's body moves into a function that returns the node's parts, so
  that tests on the real driver reach the store, the lease state and the copies;
  the public builder keeps its signature and what it returns. The driver gets the
  task where the copies are guarded and keeps it in a set of its own. Three tests
  on a real node: no task without guarded copies; a node that founds its cluster,
  arms, carries, is sealed by what its record allows and has nothing left to carry;
  stopping the driver stops the task, and the node starts again over its data
  directory. Not built from the design's list: the test in which a Place that names
  an absent member stalls the carry while the placement push still lands each tick;
  that the task is not on the driver's loop is how it is built, and the other tests
  show that it runs and stops.
- **2026-12-29** — T8, from the review of the task that carries (three readers, each
  finding checked by a second, read only; no fault found that loses anything, and
  none for a broker that does not use agreed sets). Fixed: of the groups whose wait
  was over the task took the lowest numbers first, so enough groups refused for
  good would have kept a higher one from ever being tried again; the one ready
  longest now goes first, after the groups never tried. A place that came free
  stood empty until the task's next look; it is filled when the answer comes. The
  record read, asked sixty-four at a time, waited one timeout for every sixty-four
  groups of a member that does not answer; such a member is asked for nothing more
  in that read. Texts that said too much: a waiting group holds one of four places,
  not none; the passages on the sweep standing back, and on the carry being called
  by nothing. Tests added for what had none: the task's own bookkeeping (room,
  under way, a refusal booked), the order among waiting groups, a carry still
  pending while it runs, the thirty-second cap, a seal ending a wait. The multi-node
  and real-broker suites passed on the commit before (57c88c8).
- **2026-12-29** — T8, health, the plane's gauges and the drain read agreed sets
  (step 19 of the design; choices 8 and 12). A map of the code first: none of the
  five readers had an armed branch, and the hand-off filter with its test was built
  already in an earlier step, so it was not built again (its test gains the check
  that the target's fence stays where it was). Built: replication health counts the
  living named members of an agreed set; the caught-up summary and the stamps
  outside custody read the set the lease state gives for a stamp; copies outside
  custody and "caught up" get their armed rules; the drain's round, armed, counts
  the groups that may still name the node and sends nothing. Where the build leaves
  the design's sentence: the drain also waits for a set with a member that has no
  usable name; a node alone in its cluster is still done at once. Left as it is, for
  the operations task (T10): the metric help and the runbook texts that read the
  health's smallest set as "the write floor refuses", which is no longer exact under
  agreed sets and is still true of every broker today; the copies outside custody
  have no metric of their own. From the review bot's notes on the commit before: the
  task looks at no group when every place is taken; the record read's doc says what
  one answer that fails to come costs the rest of the read.
- **2026-12-29** — T8, the review of step 19 (two readers, each finding tried by a
  second; twelve findings, none an acknowledged write lost, none reachable on a
  broker that is not armed). Fixed: a member without a usable name in a set of the
  chain was counted nowhere, so the drain could finish and the copy read as outside
  custody while such a set could still name the node (the view now counts them; the
  drain and the gauge read the count); a drain begun in the tick before the driver
  first pushes the sets took an armed state for unarmed (it now asks the lease state
  itself, and counts every group until the sets are there); the health read as
  recovered once the roster had dropped a dead member of an agreed set, which does
  not shrink (a short set is held to its own size); "caught up" was true for a copy
  with a gap, on a node no set names, and while an earlier set was unsealed (it now
  needs the present set to name the node, no unsealed set, and no gap); the copies
  outside custody reported a copy on a member without a usable name. Tests: the armed
  "caught up" test passed with a rule that went by the stamp, and now does not; the
  stamp gauges while the entry from before the arming stands; a group without an
  agreed set in an armed state, on a ring where gossip's set excludes the node.
  Texts: the under-replication warning, the drain's docs and log line. Left for the
  operations task (T10), beside the health texts: the help of
  `mqttd_decommission_pending` and the drain's start log, which still speak of
  hand-offs alone.
  From the pull request's review of the same commit: an armed drain returned its
  count before it looked at any key, so a key of a group the lease state holds no
  set for was neither counted nor handed off. An Arm gives every leased group a set,
  so such a group has no lease in the state, and data in it needs a lease state that
  was lost and founded again; the drain is where that is not left to chance, and it
  now verifies such a key as an unarmed drain does. For T9, from the same review: an
  armed drain waits for every group whose entry from before the arming stands,
  whoever that entry names, and for the sets to move off the node. The planner has
  to seal what was carried and move the sets of a draining node, or a drain never
  finishes.
- **2026-12-29** — T8, a second seeded world (step 20 of the design, its first two
  parts; `cluster_store/tests/carried.rs`). A map of the code first (three readers:
  what the world has to call, where each of the 39 rules lives with a mutation that
  takes it out, and how each check can be made). The world: the five real stores of
  the first one, three client keys of one group (a queue acknowledged in part, a
  queue that is drained, a session key removed and written again) and the carry's
  record. Steps beside the first world's: an append left half way; a counted and a
  lazy acknowledgement; a removal, only under an unsealed chain; a carry and the
  read of its record as steps of their own, the reader drawn; a node's links keeping
  their frames and handing them over late as one batch; an append that reaches a
  node the lease state does not name. In two seeds of three every write passes the
  gate a broker's writer puts it to, the holder's own too, and copies are emptied by
  a step; in the third the copies go by their fence alone, as in the first world.
  Checks: no offset acknowledged twice across a key's lives; an acknowledged offset
  above the acknowledging node's own mark; the present holder serves every record
  acknowledged and not let go and none a counted truncation let go; a node that
  answers "carried" holds every such record itself; a seal that takes effect finds
  them on the copy of the node that held the group at that epoch, tagged there or
  later; no copy is emptied that the lease state names at an epoch it stood for.
  2,500 seeds pass both worlds. Tried against the first part of the world alone,
  with 23 rules taken out one at a time: ten fail a seed (five of the first world's
  six among them). The full pass over all rules, on the finished world and with the
  named unit tests, is the next part. Not in the world, and why: a removal under a
  sealed chain (a limit the decision record names); a rule that needs a write to
  land in the middle of a carry (the steps run one after the other); the real
  catch-up sweep (private to the node's driver).
- **2026-12-29** — T8, the second world: seeds that begin before the arming (the
  third part). One seed in five starts with a group that ran by the earlier rules:
  one to three records of each key on a majority of its set, the third copy whole,
  short of each key's last record, or with a hole; the copies stamped all, or one
  alone; where one alone is stamped, a lazy truncation it missed, and a drained
  queue it never held; and one node outside the set with rows nobody collected.
  The group is then armed over that set. Both expected holds of the design show.
  A node with rows from before that the entry from before the arming does not name
  takes nothing and is not emptied while that entry stands: checked after every
  step, its copy is as it was at the arming. And where such a node is needed, the
  group is held: half of the gated seeds of this kind ended held, the holder
  refusing by its own copy, or its re-commit short, or the chain unread.
  **For the planner (T9), found here:** a set in which that node is the only member
  can never be read before the group's first seal, by it or by anybody after it,
  and with nothing carried yet nothing can seal: the group is held for good. The
  design names "another move" as the exit, and it is one only where the held node
  is not needed to read a set. The world does not draw that set, and at the end it
  takes the exit the design names: the lease group gives the group back to the set
  from before the arming, whose holder reads the entry by the copies' stamps,
  carries, and a seal ends the hold. No store is lost while the entry stands.
  2,500 seeds pass with every key served at the end; the hold is counted (rows
  held until the seal, 1.8 a seed; exits, one seed in 27).
- **2026-12-29** — T8, the second world's model after its review (two readers, each
  finding tried by a second; 21 findings, none a fault of the product, most of them
  places where the world let too much pass). Tightened: a truncation or a removal
  lets go what the acting node's log holds and no more, and nothing where the node
  cannot take the key over (the world had widened "maybe let go" from its own
  knowledge, which took most records out of every check); the answer "nothing to
  carry" is held to the same as "carried"; a seal is held to a write quorum of its
  epoch's set and not to the holder's copy alone; a node that carried holds every
  counted mark; an acknowledged offset that is served carries the acknowledged
  record wherever it lies; an attempt counts where it left something; a store that
  was lost is asked again once its copy stands; a floor is held only where a sweep
  expects a count well above it. 2,500 seeds pass; 55% more records are held to
  the serve check, 37% more to the seal check. The first world's file is as it was
  again (a visibility that was no longer used). The harness's distance from a
  broker (one writer per node, the product's own lease source, a lost store behind
  its barrier, the link timeout) is the next part.
- **2026-12-29** — T8, the second world nearer to a broker (the review's other half,
  and the pull request's notes on the file). Each node now reads its own copy of the
  lease state through the product's own lease source, kept grant and all, and
  applies the lease group's requests as far as the schedule lets it; the stand-in
  source is gone. Where writes are gated, one writer per node decides what is queued
  for its copy as one batch, the holder's own writes and its peers' together, and a
  late hand-over lands in that queue; a writer dies with its process, and what was
  queued or kept for the node goes with it. A store that was lost has no fences and
  takes nothing until its node's lease state is current. A link waits for an answer
  as long as a broker's (five seconds: the 200 ms the first world uses never reached
  the path that leaves a slow member alone). Sets of one acknowledge appends in the
  seeds that place them (a floor of one, the operator's opt-out). A task of the
  world that panics fails the run. Every seed now has to end served, and its holder
  has to take a write to every key and serve it: 5,000 seeds do. The pass that
  finds unwanted copies is held to agree with the purge. A floor is asserted only
  where the sweep expects a count well above it.
  **For the planner (T9), found here:** the lease state takes a set change under
  the same holder only while the chain holds fewer than sixteen sets, and none at
  thirty-two. A group that moves that often with nothing sealed can then only be
  given to another holder, and at thirty-two not moved at all; one seed in 5,000
  reached the first limit while held. The planner has to seal before it moves on.
  Not in the world, said in its module doc: work that overlaps (the steps run one
  after the other); the gap between a write's decision and its commit on disk; the
  catch-up sweep; and a disarming at the end. The last is the part of the design's
  step that is not built: it needs the earlier rules' recovery, the stamps a sweep
  lays and the sets brought to what gossip forms, which is the planner's procedure
  (D7) and is better tested with it.
- **2026-12-29** — T8, the second world after a second review (one reader on what
  had changed since the first, each finding tried by a second; nine findings, none a
  fault of the product). One was a way a correct product could have failed the
  world: a key with nothing committed is removed without a mark, under a chain too,
  and a follower can then hold an attempt at a higher number than a restarted
  holder gives out, which is a limit the decision record names. No sweep had met
  it; the world no longer removes a key its node's log holds nothing of. The exit
  from the hold of a node with rows from before the arming was taken for any
  refusal while that entry stood: it is now taken only where that node holds the
  group or is the other one of a pair, and every other refusal at the end fails the
  seed. None does. In half of the seeds that begin before the arming the copies now
  stand from the lease's epoch, as stores that were opened with these rules on over
  rows from before; every node has the lease from before the arming applied. Counts
  that said more than they showed are narrowed (a carry with nothing to do counts
  at the present holder; an emptied copy held rows; a stamp cleared alone is
  counted apart). The tasks of the world are looked at after the heal too. The
  module doc says what is checked, what the seeds from before the arming are, and
  what the schedules keep out and why. Named there and for the planner's harness
  (T9): no node runs by the earlier rules in this world, so a holder from before
  the arming that goes on acknowledging while the arming is on its way to it is not
  drawn. 5,000 seeds pass.
- **2026-12-29** — T8 done: each rule taken out once, and the suites (the last part of
  step 20). 45 rules: the 39 of the design, an item that held two rules counted as
  two, and the first seeded world's six. For each, a mutation that takes the rule
  out and nothing else; then the second world (500 seeds, and for the 20 it did not
  fail, 1,000 seeds on its last version), the first world, and the unit tests that
  the design or an earlier check names for it. The second world fails a seed for 25,
  the first for 7, the unit tests for 40; none fails nothing.
  A seed of the second world fails without: a mark in a listing, of the node's own
  copy or of a member's page; the read rule for the listing; the record read by what
  it names and not by its tag; the start at the fill; the stamp cleared at an
  emptying; every answer merged where all members are read; an append or another
  write ahead of the node's lease state refused, armed and not, and an append ahead
  onto an empty copy; an append only at an epoch whose set names the node; the hold
  of a newcomer until the first seal; the emptying of a copy named above its fence,
  at the gate and in the pass; the count the gate reads; no emptying while the entry
  from before the arming stands; the mark of a removal, and that it is never above
  what was committed; "carried" only where the holder's own copy vouches; the store
  asking the lease state before placement; and five of the first world's six.
  Only unit tests fail without the other twenty. For eleven the reason is known. The
  listing after the fence needs a write to land between the two, and the world's
  steps run one after the other. The epoch the record's writer names is covered by
  the reader's rule until a later holder takes the record over; it had no unit test,
  and has one now. The two checks of `seal_for` are made again by the lease state's
  own seal. The fill's rule for a store that lost one file needs more than one file.
  The start a purge raises is covered by the rule for when a copy goes. The start a
  collection raises and the stamp it clears belong to the factor change, which
  stands down while armed. The start below the first agreed epoch for the entry
  from before the arming needs a store lost while that entry stands, which the
  schedules keep out. The set accessors left to gossip are not read by an armed
  store. And the first world's sixth, a write the holder's own copy refused sent on
  to its followers, does harm only through the restart the schedules keep out.
  For the other nine no seed in 1,000 reached a state where the rule alone decides:
  one verdict per entry and not per peer; the marks of copies that do not vouch
  where all members are read; a second write of a lower epoch in one batch; the
  refusal below the first naming epoch; the guard on a copy nothing names (choice
  12); the tag rule; the holder's own mark at a first touch; the count of a
  removal's mark before the key's next life; what a first touch leaves out under a
  record.
  The multi-node and real-broker suites pass on the last commit of the task that
  touches code (13 groups; the roll from 1.3.0; retained return, 4; stress, 18), and
  both seeded worlds at 2,500 and 5,000 seeds.
  Not built of step 20, as the entry on the harness says: a disarming at the end of
  a schedule. It goes to the planner's harness (T9) with the other cases that need
  a real lease group.
- **2026-12-29** — T9 begun: the map, a design and its attack, and the first step.
  A map of the leader's side as it stands, of what the records ask of the planner
  (24 rules, the kinds of change, what is T10's and T11's) and of the test
  harnesses. A design for the task was written from it and attacked by two readers:
  25 findings, three of them blockers for the plan as drafted, and no schedule in
  which the planner as designed loses an acknowledged write or lets two sides
  acknowledge: every harm found is a hold, a wait, or a test that could not fail.
  Eight choices are the maintainer's and are put to them with a recommendation
  each: what says an old set can be read; how a group whose follower lost its
  store gets a new epoch; whether a buried node that a set still names stays in
  the lease group; whether a voluntary move brings a node in as a follower first;
  what of the drain is this task's; the planner's numbers; what of the arming and
  of the missing PUBACK is built now; and one that is about today's broker: the
  driver waits without a bound for a node it adds to the lease group to catch up
  (`apply_action`, inline in the driver's tick, before the assigner), so one node
  that is linked and does not catch up stops every lease move in the cluster.
  Built, since it waits for none of the choices: the assigner stands down on a
  lease state that holds agreed sets. It still founds the factor of a state armed
  before its first lease, proposes no assignment there, which such a state would
  refuse at every tick as one more entry in the log, and does not say in the log
  that it founded without a factor. Three tests on a real one-node lease group;
  with the guard out, or with the founding skipped on an armed state, they fail.
  One condition has no test that can fail: it keeps a false line out of the log.
  Not armed, both edits are conditions that are false, and the assigner's earlier
  tests pass as they were.
- **2026-12-29** — The second world after the reviews of its last pushes (tests and
  records; no code of the broker).
  What the review of the task's last record asked. The rule "the count of a
  removal's mark before the key's next life" is among the nine no seed reached, and
  the world has since stopped drawing removals of a key its node serves nothing of.
  The two are not connected: that rule's pass ran on the version before the change
  (3ba9111, 500 seeds) and no seed failed there either. What is no longer drawn is
  a removal that changes nothing: only the session's key is removed here and it is
  never truncated, so a node serves nothing of it where nothing was committed in
  its present life, never written or removed already. The unit test the record
  says the writer's-epoch rule has now is
  `the_record_names_the_epoch_of_the_log_that_wrote_it`; it now also reads the
  other member of the old log's set, which holds the record, and the member only
  the new set names, which does not. Since 4125f9e a seed that begins before the
  arming draws once more at its start, so for those seeds (one in five) a seed
  number from an earlier sweep report is no longer the same schedule.
  In the world. The three writes after every heal, and the reads around them, are
  counted apart, so that the floors speak of the schedules; the floors are set
  again from 5,000 seeds, about half of what they count. A record held to a seal is
  counted as shown only where the copies still asked make a write quorum by
  themselves, and apart where the check leans on a copy that was lost since (369 of
  14,210 at 5,000 seeds): what a lost copy held cannot be asked. A task that
  answers a link's late write is in the world's set of tasks or holds a tripwire,
  so a panic in one fails the run. The exit from the hold reads the holder from the
  lease and is counted only where it sealed the entry from before the arming off.
  A sweep that begins past its end says so. The module doc says that a write a link
  queued for a node's writer may be decided inside a later step, and why a lost
  store keeps its node's lease state.
  In the scripts. The table of settling delays counted a helper's callers by name
  alone, so a helper method called `get` was counted at every `.get(` of the test
  tree and its count moved with files that never call it. A method is now counted
  where it is written as a method call in its own file, or in every file where its
  own never calls it, as for one in a shared module; a free function wherever a
  call is not a method call. That is the nearest a scan without types gets.
  Checked: the second world passes 5,000 seeds, each ending served and written.
- **2026-12-29** — Fixes on the way to T9: a member the lease log has not reached
  (the eighth choice put to the maintainer, built on its recommendation).
  The review of T9's design found that the driver waits without a bound for a member
  it takes into the lease group. A first fix was written and reviewed by three
  readers before it was pushed, each finding tried by a second (14 findings, all
  confirmed). The review showed the first fix to be too narrow and one of its claims
  to be false, and it was reworked; what follows is the reworked one.
  What was wrong, by release. 1.3.0 (openraft 0.9): the library's wait let a member
  pass that had acknowledged nothing, as long as the lease log held fewer entries than
  the lag threshold of 5,000 (read in the source of 0.9.25: a member without an
  acknowledgement is taken to lag by the whole log), so a node admitted with its link
  up (ADR 0028)
  that hung or died just then was made a voter at once, and given its share of the
  leases in the same pass. It could not know of them, and refused those groups while
  every other node routed to it. Growing from one voter to two, the change needed
  that node's acknowledgement, and the lease group committed nothing until it came.
  On the way to 1.4.0 (openraft 0.10, in no release): the library's wait asks for an
  acknowledgement and has no timeout, so the same node held the driver's tick, and
  with it every lease move; and the library no longer ends a request itself, so one
  sent on a link that the hub then replaced, or to a node that hung with its link up,
  stayed out for good, and that leader sent the node nothing more.
  What changes. (1) `apply_action` adds a member without the library's wait and
  waits up to `LEARNER_WAIT` (2 s) for it, less where it stops leading. (2) The
  view of the lease group holds the nodes this leader's replication has reached
  (`RaftView::caught_up`): itself, and each whose acknowledgement covers the present
  membership and is within the configured lag. A member of the group that is not
  among them fills no vacancy: the seat goes to the next candidate or stays empty,
  and a dead voter is dropped all the same. A voter keeps its seat whatever it has
  acknowledged. The executor refuses a promotion the same way, for the member added
  in that very pass. (3) The assigner gives a group only to a node the leader has
  reached; the group stays with its holder until then. (4) An append and a vote
  request of the lease group end at the deadline the library hands the transport,
  which is the one openraft 0.9 kept (the heartbeat interval for an append); a
  reply that comes later finds no request.
  Tests. `a_member_that_does_not_answer_does_not_hold_the_reconcile`, two nodes
  over the wire: the reconcile returns, the node is a learner and no voter, the next
  decision has nothing to do, the leader commits; then the node's link is replaced
  as the hub does it, with nothing failing the old one, and a later tick makes the
  node a voter. Against the code before it runs out of its 20 s.
  `a_request_that_gets_no_reply_ends_at_its_deadline`, which never ended before.
  The decision: `a_learner_that_has_not_caught_up_fills_no_vacancy`,
  `a_dead_voter_is_dropped_though_the_only_spare_is_silent`,
  `a_voter_that_is_behind_keeps_its_seat`, and the rule itself,
  `caught_up_is_an_acknowledgement_of_the_present_membership_within_the_lag`. The
  assigner: `a_node_the_lease_log_has_not_reached_gets_no_lease`. Thirteen
  mutations, each caught by one of them.
  Not shown, and said so: no test runs the driver itself with a silent member and a
  holder that fails; that case is for T9's harness. What "reached" means is this
  leader's record: a node that lost its lease log under the same leader keeps its
  old record, and the library does not feed such a node again until the leadership
  moves (it is built without `allow_log_reversion`). Whether a node that lost its
  whole data directory can come back under its old name at all is not known and is
  to be tried in T9's harness. A write to the lease group still waits for its entry
  to commit: a voter change that needs a member that stopped answering after it
  had caught up does not return until it answers or leaves, as before.
- **2026-12-29** — The reviews of the first T9 step and of the second world's last
  push (tests, one script, one log line; no rule of the broker changes).
  The assigner. An armed state that has no factor and whose members cannot record
  one assigns nothing, and nothing said so: it now says it once, at the bound after
  which a state that is not armed is founded without a factor. A test shows that an
  assignment which reaches a state after its arming is an entry that changes
  nothing and no error, so the tick that crosses an arming reports none. Two points
  are added to T11's checklist for the arming: the planner's forced set change has
  to be built, since the assigner moves nothing on an armed state; and the arming
  has to refuse a cluster with a member that cannot record the factor.
  The second world. The reads of the heal are counted apart with the writes after
  it, where before only those after the writes were; the two floors on what is
  served are set again from 5,000 seeds. A task that answers a link's write gets
  its turn before the run's last look for a panic.
  The table of settling delays. A helper method is counted in its own file and in
  the files its module reaches: the directory of a `mod.rs`, and for a module
  shared by a crate's integration tests that whole `tests/` directory. The rule of
  the push before (its own file, else everywhere) gave the same numbers on today's
  tree and would not have followed a caller added in a child module. A receiver
  with a lifetime and a call with a turbofish are read now.
- **2026-12-29** — T9: the store's read rule, asked ahead of a set change (a step
  that waits for none of the eight choices; nothing calls it yet).
  `first_unread(view, next, says)` gives the oldest epoch that the holder of a next
  epoch could not read, by what is known of each member's copy: nothing, that it is
  not there, or the facts its copy gave. The epochs are the group's chain and its
  present epoch, which a set change makes the newest entry (`chain_after`); the
  design of the planner had left the present epoch out at first, and a holder that
  lost its store with its only follower silent would have looked readable. The
  entries are the takeover's own (`required`) and each is judged by its own rule
  (`readable`), with the copies' facts put through the same two vouching rules, so
  nothing is counted in a second way. A member nobody has heard from counts and
  stands; one whose store has no fences does not answer, as it refuses the fence;
  whether a key is free of gaps is a fact of a key and is taken as given. A `None`
  promises nothing: the copies decide when they are fenced and read.
  Eight tests, one of them over every part of every set of one to five members for
  both kinds of entry. Nine mutations, each caught.
- **2026-12-29** — The reviews of the two fixes and of the review answers (a rule
  of the broker changes: which node may be given a lease).
  The review of the fix for a member the lease log has not reached showed that it
  cost a tick of failover. The assigner held a lease back from every node whose
  acknowledgement did not cover the present membership; it runs in the same tick
  as the change of voters, when the voters have acknowledged the new membership
  and most learners have not yet. Most members are learners (ADR 0021), so most
  groups of a failed node waited a second for their new holders. A lease now asks
  less than a seat: the node follows the leader's log, which is an acknowledgement
  of some entry within the configured lag (`RaftView::fed`). A node that has
  acknowledged nothing still gets none. A seat is still given only to a node whose
  acknowledgement covers the present membership (`RaftView::caught_up`), and the
  executor's wait of up to two seconds now covers the members it is about to
  promote beside those it added, since the entry that adds a member is new to them
  as well.
  The review's second point is not closed and is said here: a learner that has not
  acknowledged a membership entry written a tick or more before is passed over when
  a seat is filled, and since voters keep their seats the choice stays when it
  catches up. The spread over failure domains can be worse for it. The other way,
  waiting for such a learner, is what the fix's own review showed to hold every
  healthy promotion back behind one silent member.
  Tests. `a_learner_behind_on_the_membership_follows_the_log_and_has_not_caught_up`
  builds a leader's metrics by hand: a node behind on the membership is given
  leases and is not promoted, one that acknowledged nothing or is beyond the lag
  gets neither. The two-node test now also runs the assigner: the learner that
  answers nothing gets no lease while the leader's groups are assigned, and gets
  its share once it follows. Nineteen mutations over the two fixes and this
  follow-up: eighteen caught, and one survives, the wait for a member about to be
  promoted, which no test holds.
  This follow-up was itself reviewed by two readers before it was pushed (ten
  findings, all minor, each confirmed by a second reader). Taken from it: what the
  assigner may assign is a function of its own (`assignable`), tested with a view
  in which a learner follows the log and has not caught up; a pass that holds
  leases back says so at info when the number changes, where it said it at debug
  in the words of the other rule; the comment on a late reply said the library
  tries again at its next heartbeat, and it sends again at once and backs off only
  after more than ten failures in a row; the readiness check's comment said a
  joiner that has caught up has its leases, and it has minted leases in its state
  that need not be its own yet; the two-node test's last steps could not fail or
  failed if the leadership moved. Said here and not changed: `fed` is a record of
  past acknowledgements, so a node that acknowledged and then went silent is given
  leases until the log has grown past the lag, as every member was before; a first
  assignment on a fresh cluster can now come in more than one entry, a node's
  groups following when it follows the log; and no test holds the wait for a
  member about to be promoted: in both tests that run the executor the member
  promoted is the one that was added.
  One failure on the way, twice, and its cause is not found.
  `a_replica_serves_the_session_after_the_owner_dies` failed on the first run of
  the multi-node suites over this follow-up, and once in CI on 5f8fbab, which
  holds the fix of abec493 and not this follow-up: the survivors never took the
  session over in two minutes. Neither run kept enough to say why. It did not
  fail in about 160 further runs of the test or its binary here: alone, in three
  streams at once, under load, and pinned to one and to two cores. CI was green
  on abec493 and on 8141b0d with the same code. What is known: the session's
  owner in that test is always the founder, which leads the lease group, so
  every run of it is a failover of the lease leader; and in a run that passes
  the survivors elect a leader about four seconds after the stop and move the
  group in that leader's first pass.
  Two holes in the test were found while looking, and closed. Neither is shown
  to be what happened. The test waits until every node counts three lease
  voters before it stops the owner, and `voter_count` gave the union of the old
  and the new voters during a change: a group growing from one voter to three
  read three while it still could not lose the first one. It gives the smaller
  set now, which is also what the alert on fewer than three voters means. (In
  the runs looked at the group had settled long before that wait.) And the
  test's stop of a node aborted the node's tasks and left its member of the
  lease group running, with the link tasks that serve it: a stopped leader went
  on believing it led. Until a request of the lease group had a deadline
  (b1a3574), the request such a node had out when its links dropped never ended,
  which kept it silent; with the deadline its requests end and go out again over
  any link that is left. No run was seen in which a link was left. The stress
  suite's nodes already stop their member of the lease group when they are
  killed, and these do now.
  So that a next failure says more: the test's message gives what the new owner
  answered and what each node's member of the lease group says of itself, and
  the suites' script keeps the full output.
  The table of settling delays. A helper that is a method of a trait
  implementation is named with its trait beside its count: where the trait is the
  broker's, the code under test calls it in every test that mounts the type. A
  method that neither its own file nor the files its module reaches call is
  counted in every file, so the count errs high and not to nothing. A nested
  turbofish is read, and a `where` clause is cut off before the trait is looked
  for.
- **2026-12-29** — T9: what the planner looks at, and who may be named (a step
  that waits for none of the eight choices; nothing calls it yet).
  A new module, `planner`, holds the pure rules that the choices do not touch.
  `live_nodes` gives the nodes the leader may use at all: a node is left out when
  its name is one the state does not take, when the state holds its id under
  another name, or when another member has the same id, and then both are.
  `nameable` says whether a node may newly enter a set: the leader may use it, it
  follows the lease log (`RaftView::fed`), its store is known to have its fences,
  it is not leaving, and while the group's chain holds the entry from before the
  arming it is a member of that entry's set, which is the rule the second seeded
  world found: a node outside it can hold rows nothing has emptied and would
  refuse every write until the first seal. `names_for` gives the names a request
  has to carry and leaves out a change with a member that has no name of its
  id's. `standing` and `says` give what is known of a copy, the second in the
  form the store's read rule takes. Placement gives the ring's order for a group,
  owner first, of which the ring's set at any width is the beginning.
  Thirteen tests, and eighteen mutations each caught: every condition of
  `nameable` and of `live_nodes` taken out by itself among them.
- **2026-12-29** — A fix found by looking for the failed test's cause: a change of
  voters cut between its two entries is completed. And what that search showed.
  The search. Three readers looked for a schedule in which the failover test stalls
  for two minutes, each from one side (the stopped node, the survivors' driver, the
  data path), and a second reader tried to break each schedule. What stands:
  one schedule is possible in the code, and none other was found from a settled
  group. The growth from one voter to three is two entries, and the second is
  written by the task that asked for the change, which is the leader's driver. The
  test's stop aborts that driver. Stopped between the two entries, the founder
  leaves a group that decides by a majority of {the founder} and of all three, and
  the survivors can elect nobody. The voter count read three in exactly that
  moment, which is what the test waits for before it stops the node. So the
  change to the voter count in 9d1f822 closes the way the test gets there; the
  entry above called it unlikely, on runs in which the group had settled before
  the wait, and that was too quick. Whether the two failures took this way is
  still not shown: it needs the test's write to succeed before the growth and
  the stop to fall into a few milliseconds, and nobody saw it happen. What was
  refuted: a stopped node that goes on leading. It dials both its links, they end
  with its dialer, and nothing reaches it again; the comment in the test and the
  entry above said links could be left, and they cannot.
  The defect. The reconciler waited while a change of voters was in flight (ADR
  0026) and took "in flight" for "between its entries". The library finishes no
  change by itself, in openraft 0.9 as in 0.10, so a group left between by a
  leader that died, lost the lead, or whose write gave up, stayed there under
  every later leader. 1.3.0 has this. The view now holds the voters such a
  change is on its way to, once its first entry has committed
  (`RaftView::unfinished`), and the leader writes the second entry
  (`MembershipAction::Complete`) before it reconciles anything else. While the
  first entry has not committed it waits as before. Not helped by it: the group
  that loses its only old voter between the two entries, which cannot elect.
  Shown by `a_change_of_voters_cut_between_its_two_entries_is_completed` on a
  real lease group: a task asks for three voters over links that answer nothing
  and is aborted after the first entry; the entry commits once one node answers;
  the next reconcile completes the change. With the rule taken out the group
  stays between. Four mutations, each caught.
  With it, from the reviews of 5f8fbab, 9d1f822 and f78027b. The read rule took
  an epoch for the next holder that no result depended on; it is gone. Its doc
  said an epoch it names cannot be read, and a chain whose keys are all carried
  and that is not sealed yet is named too: it says so, and that a copy without
  fences is one that is never read, which is why it counts as silent there and
  as lost in the takeover with no difference. A test over every set of two to
  five members holds the read from every member. The driver's comment said it
  reads the voters as the readiness signal does; during a change it reads every
  voter of either set on purpose, and says so. The test node's stop is bounded,
  and its comment says which links end and which cannot be ended from there. The
  release notes say that the voters gauge and the readiness page count the
  smaller set during a change.
  The fix was reviewed by two readers before it was pushed (four findings, all
  minor, each confirmed by a second). No way was found in which completing a
  change is wrong: the request that completes it goes to the new voters alone in
  one entry in every case, the last set of a group between two is the one the
  change was on its way to in 0.9 as in 0.10, and no other caller can be between
  the two entries while the driver decides. Taken from it: in 1.3.0 every change
  of voters took two entries, and a group left between them also took no node
  in and dropped none, which the release notes now say; a voters gauge that
  stays low on upgraded nodes during a roll shows such a group, and says to go
  on; the test plays a dropped task under a leader that stays and its comment
  no longer says more. Said here and not changed: a leader that finds a change
  half made while most of the new voters do not answer now waits on the write
  each tick, where it passed the group by; nothing could commit there either
  way.
- **2026-12-29** — The eight choices of task T9 are decided: the maintainer took the
  recommended option in each (ADR 0094, "The choices of task T9"). In short: a known
  fact about a copy vetoes a takeover and liveness decides otherwise; a follower that
  lost its store is turned around under the same holder at three members and more,
  swapped for a spare at two where one can be named, and only without a spare does the
  holder change; a buried node that a set still names stays in the lease group, demoted
  from voter; a voluntary move brings a node in as a follower first; the planner takes
  the leaving nodes as an input and T10 supplies the signal; the numbers are constants
  with a test each; this task builds the arm and disarm requests for tests only and
  shows the store's half of the missing PUBACK; and the eighth, the fixes for a member
  the lease log has not reached, was built before the answer and stands.
- **2026-12-29** — The planner's input after its review (tests and one rule of a
  function nothing calls yet).
  Of two members with one id, the one the lease state names was kept: the check for
  a name the state holds otherwise ran first and took the other one out before the
  two were seen together. A set that named the id would have reached both. The
  members are grouped by id first now, and where an id has more than one, none of
  them is used, whichever the state names. A node listed twice is given back once,
  and the nodes given back come in the order of their names. A test with the state
  naming one of the two fails against the code before. Five mutations, each caught.
  Said in the docs now: what a node said of its store stands until it is heard
  again, so whoever keeps the facts forgets a node when its link drops or it
  starts again; the ring's order holds every live member, so a spare is the next
  node in it that may be named, not the next one; and what is known of a copy is
  what the copy said, whoever may use the node now.
- **2026-12-29** — From the review of 4252cf7.
  The reconcile that completes a change of voters waited for its entry without a
  bound, inside the driver's tick: with most of the new voters silent the entry
  cannot commit, and the catch-up sweep behind it stood still, where before the fix
  it went on. It now waits two seconds (`COMPLETE_WAIT`) and comes back. The entry
  is written or it is not. Written, it commits when the voters answer, and until
  then the view says a change is in flight, which it now also does while the last
  committed membership is one between two sets (a written second entry reads as
  settled otherwise, and the next reconcile would propose into it and be refused
  each tick). Not written, because this leader's own lease has run out, the next
  tick finds the change unfinished again; the log line says which of the two it
  was. And the driver proposes no lease in a tick that finds a change in flight:
  the lease group takes such a write while the leader's lease lasts and then holds
  it for the same voters with no bound, so the tick would stand still after all.
  None could commit, so nothing is lost by it. This last line has no test of its
  own; the multi-node harness of T9 gets the case. Test of the wait:
  `completing_a_change_does_not_hold_the_tick_while_the_new_voters_are_silent`, on
  the group of the first test with its one answering voter silenced again. Three
  mutations, each caught. The review's other point stands as it was: a new leader
  that finds the group between two sets is not played by a test, and goes to the
  same harness.
- **2026-12-29** — A test that failed once in CI, on 4252cf7.
  `a_session_that_disconnected_before_a_crash_expires_after_restart`
  (mqttd, from 2026-11-03, nothing of this work in it) failed: "the restarted
  node never reported the recovered session". Its control wrote a deadline two
  seconds after the detach, in whole seconds, and the restarted node had to be seen
  holding the session before it passed, by a gauge that is refreshed once a second
  after the sweep that expires. A restart late in the wall clock's second, or a
  slow one, failed it: with the restart made 2.1 s slower it failed every time with
  that message. A first repair gave the control six seconds; a reader showed that
  this only moved the race, and that the control passed just as well when the
  detach wrote no deadline at all, since a record without one gets its interval
  from the restart. Both lifetimes now run on one clock that the test moves. One
  second passes while the node is down; the restarted node is seen holding the
  session for as long as the test lets it; then the clock goes to the deadline of
  the detach, which is one second before a deadline made anew would pass. Checked
  both ways: with the slow restart it passes, and with the detach's write taken out
  the control fails. The test takes 1.3 s where it took 3.
- **2026-12-29** — T9: the planner's rule (steps 4 to 7 of the design). Nothing in
  a broker calls it.
  `planner::rule::plan` gives, from what a lease leader sees, the one request to
  propose next and the groups it leaves as they are, each with a reason. What the
  rule is stands in ADR 0094, "The planner's rule, as built"; the tests are named
  for the rules, one each and more for the limits.
  It was built from the design and then read by three readers, each finding
  confirmed by a second (twenty-one findings, one of them a blocker). What they
  found, and what was done:
  A holder that could not serve was held for good where its followers had joined
  since the oldest unsealed set, or stood from the epoch before the arming: the
  planner asked them to stand from before the oldest set's own epoch, which the
  store does not ask. Followers are asked for the present epoch now, the read rule
  says whether the older sets can be read, and the set from before the arming is
  bounded as the store bounds it.
  The wait for a store without fences was measured by the group's age, so on a
  group that had stood for an hour there was no wait at all: every group of a
  node whose store came back empty moved at once. The count is the store's own
  now (`Round::unfilled`).
  A change that could not wait and waited all the same, for a seal, for the
  planner standing still or for a node that had just come or gone, left its group
  out of the plan altogether. It is held as due now. And it leaned on every node
  of the chain, so one node of an old set that came and went held a dead holder's
  group back without end; it leans on the present set and the new one.
  A change that could wait handed a group that served to a member that did not
  follow the lease log, which then served no more. It does not now.
  A leaving node stayed for good, and silently, where the wished node could not
  be named. It is reported, and after thirty ticks the nodes that cannot be named
  are passed over.
  Unsealed sets that stood without a carry were only left out of the count. They
  are said now, and a holder that does not follow the lease log hands over.
  A held holder's group went to the first live member of the old set whatever
  its store. It goes to the member a dead holder's group would go to.
  And thirteen rules had no test that failed without them; each has one now.
  76 tests in the rule's module. 76 mutations, each a rule taken out or turned
  round and run against those tests: 74 caught at once, and two after a test and
  one mutation's own text were corrected.
- **2026-12-29** — T9: a seeded world for the planner's rule (step 8 of the
  design). Tests only.
  The world (`planner/world.rs`): 150 seeded schedules of 300 ticks over three to
  seven nodes at factor two or three, eight groups or twenty-four. Nodes die and
  return, stores lose their fences and get them again soon or late, a node
  leaves, the leader changes and knows nothing, a request commits late. The
  world keeps what is so and tells the planner what a leader would have heard,
  a little behind. A carry is modelled by the store's read rule over the true
  copies. Held at every tick: no request the lease state refuses, the lease
  state's invariants, every named set readable from the true copies unless a
  store had changed that the leader had not heard of, every newcomer nameable,
  every seal for a carried epoch, and a dead holder's group moved or held. Held
  at the end, everything healed: every group that can still be read is at the
  ring's wish with an empty chain and vouching copies and nothing more is
  proposed, and a group that only lost stores could have vouched for is held
  for an epoch by name. Floors on every reason, every kind of hold, leader
  changes and late requests. 2,000 seeds were run once.
  Sixteen mutations of the rule were run against the world alone: fourteen
  caught. Two survive, and each leaves the outcome right and worse: the set from
  before the arming held to its own epoch only ranks the heirs otherwise, and a
  takeover without its spare is repaired some ticks later. Both are caught by a
  test of the rule. A third, a newcomer handed a group by the planner's own wish,
  was caught only after the world was given that check.
- **2026-12-30** — T9: the arming and the disarming as requests (step 9 of the
  design). Nothing in a broker calls them.
  `planner::arm::arm_request` makes the request that arms a lease state from
  the sets the unarmed rules form, and is not built where a group has no set,
  where a set does not begin with the holder, where a member does not follow the
  lease log, or where two members share an id. `disarm_request` makes the
  request that puts the state back where that changes no group: the lease
  state checks that every chain is empty, and the builder that every set has
  the members and the holder the unarmed rules form, which the lease state
  cannot know. Five tests.
- **2026-12-30** — T9: a node the lease state names stays in the lease group
  (step 10 of the design; the choices of the task, 3). No broker's behaviour
  changes: a state that is not armed names nobody.
  `keep_named` takes the nodes that a set or an unsealed earlier set names out
  of the driver's removal of departed members. A voter among them is demoted
  as before. The removal comes after the seal that takes away the node's last
  mention. One line in the driver. Four tests of the function; the line itself
  waits for the harness.
- **2026-12-30** — T9: the planner's reads (step 11 of the design). Nothing in a
  broker calls them yet.
  `planner::reads::Schedule` says, tick by tick, what to read: the groups with
  unsealed sets every other tick, every leased group at the start of a
  leadership, once a minute and when a link is gained, and a linked node's
  store until it has said that it has its fences. A node whose link has gone is
  forgotten. `read` runs one read (`read_carried`, and the new `read_filled`
  for a node that no set names), and `Facts::take` takes the answers: one that
  came replaces what was known, one that did not leaves it. Eight tests.
- **2026-12-30** — T9: what the review of steps 9 to 11 found. Three readers,
  each checked by a second, read the arming requests, the kept nodes and the
  reads before any of it was pushed. The points below held up and are taken.
  The driver's step changes nothing on a lease state that is not armed, and
  nothing in a broker calls the rest yet.
  *A named node that lost its lease log was never fed again.* `keep_named`
  keeps a departed node in the lease group, so it comes back as the member the
  leader holds an acknowledgement of, and the library refuses a log shorter than
  what was acknowledged unless it was told to allow it. Before, the node left
  and came back as a new member. The driver's decision is now one function,
  `lease_membership::step`: what the reconciler decides, the named nodes kept,
  and the non-voters the lease state names. For each of those the leader allows
  the log to start over once (`allow_start_over`), at every tick. A voter that
  loses its lease log is as before.
  *The reads missed changes of a link.* The links were compared only when a read
  was due, so a link that went and came during a read was not seen, and one the
  hub replaced without failing the node never was. The transport counts each
  registration of a link (`ReplicaTransport::link`), and `Schedule::observe`
  compares the counts at every tick. A node whose link went, came or was
  replaced is forgotten, and where the link stands every group is read. A node
  no set names is asked for its store with every read of all groups; a spare
  once known to have its fences was never asked again.
  *A store that got its fences was taken for unfilled for up to a minute.* What
  its copies had said stood until the next read of every group.
  `Facts::learn_filled` forgets it when the store turns, and the schedule reads
  every group at once. The seeded world hears unfenced copies as the real read
  gives them.
  *One silent node made every read last as long as its timeout.* A node that
  gave no answer about its store is asked again after ten ticks. The reads are
  counted from the last read and not on even ticks.
  Tests: the step on two real nodes, on an unarmed and an armed state, after
  which the second node comes back with an empty lease store and is fed by the
  same leader (without the permission the leader's lease group stops, in a build
  with debug assertions); the link's count on the real transport; fifteen of the
  schedule and the read; two members with one id in an arming. Mutations: 30,
  all caught. Not shown: the driver's own two calls have no test that fails
  without them. That is the harness's case H4.
- **2026-12-30** — T9: the planner's task, owned by the lease driver (step 12 of
  the design). No broker's behaviour changes: the task runs only where a node's
  copies are guarded, which no broker's are yet, and it does nothing on a lease
  state that is not armed, which nothing arms.
  `planner::run::run_planner` looks once a second. Where the node leads an armed
  state it sees the links, takes the read that came back and begins the one that
  is due, counts for how long things have stood, plans one round and proposes
  what was planned, with a wait of ten seconds. After a seal that committed it
  plans once more in the same tick. The driver builds the task beside the
  carry's and owns both in one set; a task that ends is said by its name. ADR
  0094, "The planner's task, as built", has the rules.
  The review of steps 9 to 12 found these in the task, and all are taken. A read
  that had come back before the lead was lost was handed to the next lead: the
  read now belongs to the lead, and a lead is one term. A leader with a commit
  that was not applied yet forgot everything it had learned: the condition is an
  applied entry of its own term, which stays true for the term. The second round
  of a tick planned with the counts from before the seal and with the first
  round's living nodes against the ring's present order: a group the seal
  changed now stands from the seal, each round looks at the ring once, and no
  second round is planned where the living nodes differ. A hold was said at once
  where a tick had two rounds, a refusal at every tick, and a set change as made
  before it had committed: holds go by ticks, a refusal is said when it begins,
  and the board shows a move after its commit. The board went on showing a
  planner that had ended: it rests however the task ends.
  Tests: eleven pure ones (who plans, the three counts and the second look, what
  is said and when, what a read brings of a node forgotten meanwhile, the records
  of a group); four on a real single node (no task without guarded copies, and
  one that looks and does nothing on a state that is not armed; an armed node
  seals all 256 groups by itself and then rests; the task stops with its driver
  and the board rests; a task that ends is named). Mutations: 30, all caught.
  The wide suites pass with the task wired in.
  Not shown yet, each with the harness case that is to show it: the second round
  after a seal (H2, a takeover, its carry, its seal and the next change); a lead
  that is lost, with its read dropped and the board at rest, and the own-term
  condition on a real change of leader (H6); one read at a time and the wait for
  a request (H7, an absent member); the nodes that are left out, said from the
  loop (H4).
- **2026-12-30** — T9: a link for tests with a switch for each direction and each
  plane (step 14 of the design). Test code only.
  `testlink::join` joins two nodes' durable planes by a link that carries their
  frames as bytes. The lease group's frames are one plane and everything else is
  the copies' plane; for each plane and each direction a switch is open, loses
  what arrives, or keeps it in order until it is opened. `Link::silence` is a
  peer that has stopped answering and has not timed out: both nodes stay
  registered. `Link::cut` is a link that dropped: each node fails the other.
  The receiving end does what the broker's own reader does: an append goes to
  its shard's writer from the reader's loop, an acknowledgement wakes its
  append in place, every other frame gets a task. The helpers the modules had
  wait for each frame to be handled before they read on, which holds a catch-up
  whose acknowledgements come over the same link. The frame reader those four
  modules each had a copy of is now the one in this module.
  Four tests, on two real nodes each: a silenced link stays registered and
  delivers nothing, and a cut link holds nothing of the nodes; kept frames
  arrive in their order, shown by the copy's fence; the lease group is cut
  while the copies answer, and the other way round; a catch-up over a link does
  not wait for itself. Mutations: 16, all caught.
- **2026-12-30** — T9: several real nodes over one lease group, on a paused clock
  (steps 13 and 15 of the design). Test code only.
  The question of step 13 is answered: a lease group of real nodes forms under
  tokio's paused clock. Three nodes and five, fifty times each, formed every
  time, in 25 to 45 milliseconds of real time a run. So the cases run on a
  paused clock, and a case takes as long as its work and not as long as its
  waits. Paused is fast, not repeatable: the lease group draws its election
  times at random.
  `durable_node::cut::Cluster` holds the nodes. Real in it: the lease group, each
  node's lease store, driver, planner, carry, sweep and purge, the group log,
  the copies, the transport, and the encoding of every frame over the test
  link. Stood in: gossip, which the harness writes into each node's ring; the
  hub, in whose place the tests append on the store; the disk. It starts the
  nodes with guarded copies, waits for the voters and the leases, arms the
  state from the ring's sets once every member's copy is stamped, waits for
  every chain to be sealed and the lease log to rest, cuts the links between
  two sides and buries each side on the other.
  Three tests. A lease group forms, with three nodes and with five. Five armed
  nodes at factor 3 settle with nothing done by hand: every holder carries, the
  leader's planner reads the records over the links and seals all 256 groups,
  only the leader plans, and no entry follows over ten ticks. And the limit this
  record is about, on a state that is not armed: a holder cut off with one of
  its two followers acknowledges, the larger side takes the group over and
  acknowledges too, both at the same offset. The armed case is next.
  Taken out one at a time, the task's reading, its taking of what a read
  brought and its proposing each make the five-node test fail.
- **2026-12-30** — T9: the review of the pushed steps 9 to 14 (5208b8e, 6b6c6f4).
  *A leave to start over could outlive the non-voter it was given to.* The
  leader keeps what it was told about a member across a change of members, so
  a node that had the leave and was made a voter kept it, and a voter's lost
  log would have been overlooked once. `lease_membership::StartOver` is the
  driver's memory of whom it gave a leave: at every tick it takes back each one
  the step no longer names, and the step names no node that it promotes. A
  second test on two real nodes: the node is made a voter, loses its lease log,
  and is fed nothing. Eight mutations of the step and the leave, all caught.
  *A read that ended without a result was dropped in silence.* It is said.
  *The test link.* Its module says what of the broker's link it does not have,
  the control lane. A frame that does not decode fails the test where it is
  read. A link that is let go of ends its tasks.
  Carried to T10 and T11, and written into ADR 0094 ("What leans on the task"):
  the planner's task is not started again when it ends, and a broker's task
  starts in the mode that moves; while the task is off or gone, a dead node that
  a set names stays in the roster, and the catch-up sweep's wait for it does
  not end. Still open from earlier reviews, with no change here: a lease given
  on an acknowledgement that has gone stale, a pure promotion that does not
  wait, a voter that is kept though a better one stands, a dead holder's group
  moved while armed by the assigner's rule, an unknown copy taken to serve, and
  no test of a leader elected while the group stands between two voter sets.
- **2026-12-30** — T9: the table of the cut, on five real nodes (case H1 of the
  design). Test code only.
  `two_sides_of_a_cut_never_both_acknowledge_at_factor_3` and `_at_factor_2`
  take ADR 0094's table "What each side of a cut can do" row by row. Five armed
  nodes are cut into two and three, with the lease leader on the larger side,
  and each side buries the other. For every row a group is taken whose set
  stands across the cut as the row says; the groups are where the ring put
  them, so the planner has no wish to move them. Clients ask every node to
  append to every row's key once a tick for sixty ticks.
  Shown, for every row at both factors: exactly the side the table names
  acknowledges, and the other side is acknowledged nothing in sixty ticks.
  Where the table holds a group for the larger side (`X A C`, `X A`), its epoch
  does not move and the leader's board says that an earlier set cannot be
  read. After the heal every group comes back to the set the ring wishes for,
  with every chain sealed, and its present holder serves every record that was
  acknowledged, at the offset it was acknowledged at; no offset was
  acknowledged twice.
  It fails where it should: with one other copy taken as enough to read an
  agreed set, both sides acknowledge at factor 3; with the planner's test of
  what can be read taken out, the held group's epoch moves. The five tests of
  the harness passed twenty times in a row, about five seconds a run.
  With this the limit of issue 1030 is shown closed on real nodes for a lease
  state that is armed, and shown open for one that is not (the test before).
  No broker arms a state yet.
- **2026-12-30** — T9: a dead holder's groups, on five real nodes (case H2 of
  the design). Test code only.
  `a_dead_holders_groups_are_taken_over_sealed_and_left_alone_at_factor_3` and
  `_at_factor_2`: a node that holds some fifty groups stops for good and the
  others bury it. The test proposes nothing. Within the bound every group the
  dead node held is held by the first of its other members, which serves what
  the dead holder had acknowledged and takes the next append at the next
  offset. The new holders carry, the leader's planner reads their records over
  the links and seals. At the end every group is at the ring's wish without
  the dead node, every chain is sealed, no set names the dead node, and no
  entry follows over ten ticks.
  What the case found about the rule, as it is written: the dead holder's
  groups are moved at once, however many, and at factor 2 so are the groups the
  dead node followed in, since a pair without its second copy cannot write. At
  factor 3 the follower's places can wait and are given out sixteen groups at
  a time. There a seal and the set change behind it are made in one tick, which
  shows the planner's second round after a seal: with that round taken out,
  the case fails. It also fails with a read's result not taken, and with the
  last live member taking the group in place of the first.
  The harness can stop a node for good. Its seven tests passed twenty times in
  a row.
- **2026-12-30** — T9: the reviews of the pushed harness and of the leave's
  taking back (3b59688, a5a759b, e1f0794).
  *A leave whose taking back did not land was never taken back again.* The
  driver forgot whom it had given a leave as soon as it had asked for it back,
  whether the lease group had answered or not, and went on to make the node a
  voter. `StartOver::tick` now says which nodes may still hold a leave: those
  whose taking back got no answer within the tick's second. They are kept and
  asked for again at every tick, and `promotes` holds back an action that
  makes one of them a voter until the lease group has answered. An answer
  that the lease group holds no such leave, because this node does not lead
  or the node is no member, is an answer. The driver's three lines are one
  function now, `apply_step`, which says a hold when it begins and when it
  ends. Two tests of the keeper by a script of answers, one of `promotes`, and
  two on real nodes: what the lease group does answer, each answer asserted,
  and the step holding a promotion back when the taking back gets no answer.
  Nineteen mutations, all caught. That the driver calls the two steps still
  has no test of its own (harness case H4).
  *The gate for timed waits filed a wait under no function.* A `;` inside
  brackets cut a function's header in `scripts/check-test-hygiene.py`, so a
  function with an array type in its signature had no name: forty in the tree,
  and the harness's `clients` among them, whose marker was listed under
  `<file>`. A `;` now ends a statement only outside `(…)` and `[…]`. With the
  longer headers an `impl Trait for [T; N]` would have read as a loop, as every
  `impl Trait for Type` already did: 377 blocks in the tree. A loop is now a
  `loop`, a `while` or a `for … in`. No wait in the tree changes its class by
  either change, no rule flags anything new, and one row of the tables
  changed, the harness's. Six fixtures in the gate's self-test pin what the
  scan sees; each part of the change taken out fails one, except the depth
  that is put back when a block closes, which changes no header. One limit
  stays and is written down: a braced block inside a signature's brackets.
  *The harness.* The five-node test compares each group's holder and members
  with the ring's, where it compared the size. A leader is a node that says so
  and that a quorum has acknowledged within a lease's time. An append is asked
  again only after a refusal that means "not yet". The table of the cut waits
  until the lease leader is on the larger side before it cuts, asks for thirty
  acknowledgements where the cut is checked, and checks after the heal that the
  record from before the cut is still the first. Its floor is fifty-five of
  sixty where the serving side's holder and write quorum stand on it. A cut
  link ends its tasks before the nodes fail each other.
  The round was read by three reviewers, each checked by a second, before it
  was pushed: twelve findings, none above minor, all taken. They found no way
  left for a node to be made a voter while a leave for it may stand.
- **2026-12-30** — T9: the review of the dead-holder case (e68ea63).
  The case said less exactly what it saw than its words did, and now says it.
  The planner's board counts the requests it made in a tick's second round, the
  one planned on the state a seal of that tick had left: more than none at
  factor 3, none at factor 2, where nothing waits for a seal. Before, the case
  took any two requests in two samples of one tick for that. A watch beside the
  case looks at the planner every ten milliseconds, so that what it sees does
  not depend on what the case is waiting for: one set change moved every group
  the dead node held, and the groups open at one time stayed within the
  rule's bound. The case waits until a node other than the one that stops
  leads the lease group.
  It fails with the second round taken out, with the count wrong in either
  direction, with a read's result not taken, with the last live member in
  place of the first, and with a dead holder's group made to wait its turn
  among sixteen. The harness's seven tests passed twenty times in a row.
- **2026-12-30** — T9: a carry, its seal and an emptied copy across a cut (case H3
  of the design). Test code only.
  `a_carry_its_seal_and_an_emptied_copy_across_a_cut`, five armed nodes at
  factor 3. A group's holder is cut off alone, with three keys of three records
  each. The larger side gives the group to the first of its other members.
  With the planner standing off, so that the earlier set stays unsealed, a
  record is appended to one key, another is truncated and the third removed.
  The planner then seals and gives the cut-off node's other places away.
  Shown: while the cut stands the cut-off node's rows are as they were and its
  own state calls it the holder. On the larger side it stays in the lease group
  for as long as a set or an unsealed earlier set names it, looked at every
  fifty milliseconds, and is dropped once none does. After the heal it applies
  what it missed, its rows of the group are emptied before the group is its
  own again, and the group comes back to it as the ring wishes. It then serves
  the appended record at its offset, the truncated key as truncated, and
  nothing of the removed key, of which it had held three records through the
  cut.
  This is the first test of the driver's own lines about a named node: with the
  driver asking the step without the lease state, with the step dropping a
  named node, or with the driver not applying the step, the case fails; and so
  it does with the pass taken out that empties the copies a node should not
  hold. The harness's eight tests passed twenty times in a row.
- **2026-12-30** — T9: a named node that lost its disk comes back (the second
  half of case H4, with H5's lost store). Test code only.
  `a_named_node_that_lost_its_disk_is_fed_again_and_filled`, three armed nodes
  at factor 3, so that every set names every node and there is no spare. One
  node is cut off and buried. It is made a non-voter and stays in the lease
  group, over ten ticks. Then it loses everything, lease log and copies, and a
  new node starts under its name.
  Shown: the same leader feeds it the lease log from the first entry, with no
  election in between. Its store gets its fences, its groups get new epochs,
  its copies are filled again, and the cluster comes to rest at the ring's
  wish with it. What was acknowledged before it left and while it was away is
  served, and is on its copy again.
  This is the test of the leave in a running driver, the last of the driver's
  lines that had none: with the step not telling the lease group, with the
  leave given as one taken back, with no named node given one, or with the
  driver asking the step without the lease state, the case fails; in a build
  with debug assertions the leader's lease group stops at the returning node.
  The design had kept the lease store in case H5 for that reason. A voter that
  loses its lease log is still not covered, as ADR 0094 says.
  The harness can build a node anew in a stopped node's place. Its nine tests
  passed twenty times in a row.
- **2026-12-30** — T9: the reviews of the last four pushes, and a correction.
  **Correction.** The entry above says of the node that lost its disk that
  "its groups get new epochs". The case did not check that, and when it
  ended the new epoch had not come: it comes with the planner's next read of
  the copies, some seconds after the lease log has reached the node. The case
  now waits for it, and checks that the group keeps its holder, gets one new
  epoch and no second one in seventy ticks; with the rule for a lost copy
  taken out it fails. It also checks what its text said and did not check:
  the same term at the end, so no election stood in; a leader that has let go
  of no entry and a node without a snapshot, so the log itself was fed; and
  a store that has its fences.
  **The driver's step.** A hold that lasts is said again as a warning at
  every tenth step, since the removal of a dead voter waits with it. An action
  is held only for a node that does not vote yet: one that votes already is
  made a voter by nothing, so a leave that may stand for it by the driver's
  books holds nothing back, and the completing of a change of voters is never
  held. The line at the end of a hold says that nothing is held any more, and
  not that the change went on. A test shows that the step reads the group's
  voters.
  **The board** counts the most groups that one set change moved off a dead
  holder, so the dead-holder case reads the planner's own number and no
  sample of its last move list.
  **The harness.** A case says which nodes never lead before the group
  forms, so that none of them leads already. The watch leaves a stopped node
  out and ends when it is dropped. The bound on open chains at factor 3 is
  the larger of the dead holder's groups and thirty-two: a dead follower's
  place is a repair, and the text said sixteen. The carry case looks at the
  chain on the leader before and after its writes, and checks that the group
  is not the cut-off node's again at the moment its rows are seen emptied.
  Two readers, each checked by a second one, went over the change before it
  was pushed: seven findings, none above minor, all taken. The wide suites
  passed on it.
- **2026-12-30** — T9: case H6, a change of lease leader, in two cases. Test
  code only.
  `a_leader_that_dies_between_a_set_change_and_its_seal`. Five armed nodes at
  factor 3, and of the others than the leader only one that stands in an
  election. A holder is stopped; at the look that sees the leader's set change
  for its groups the leader is stopped too, before any seal. The node that
  leads next has a slow lease store: it leads, with a quorum that answers it,
  for seconds before the first entry of its own term is applied.
  Shown: in those seconds its planner looks at every tick and plans at none.
  With the own-term condition taken out, in the reading of the lease group or
  in the rule, the case fails. Then the new leader plans, seals only at first:
  a group that the first set change moved to nodes that all still run is
  sealed as that change left it, at the same epoch over the same set. What the
  dead holder had acknowledged in a group the dead leader was no member of is
  served. Two nodes of five are gone then. When the lease log has come to
  rest, every group that is held is held as unread and named both dead nodes,
  one as its holder, and no chain is open but a held group's.
  `a_leader_that_lost_the_lead_rests_and_its_late_request_changes_nothing`.
  What the leader sends in the lease group is kept at the others. A holder is
  stopped, and the leader's planner asks for a set change: a request in its
  lease log that no other log has. Another node is elected, and the old leader
  follows it in its term.
  Shown: the old leader's board comes to rest, and none of its requests was
  answered as committed since the cut; with the rest of the board at a lost
  lead taken out the case fails. The new leader moves the groups. With its
  planner standing off, the kept frames are let go, the old leader's set
  change among them: no group's lease, set or chain changes on the three other
  nodes, and the new leader leads on in its term. The lease group's refusal of
  an earlier term and the epoch each change names both stand behind that; the
  case sees the outcome and not which of the two. The cluster comes to rest,
  and the old leader has applied the same state and holds as many requests in
  its log, its own gone.
  ADR 0094's list of what is not shown is down to one, one read at a time.
  The harness can slow a node's lease store, and keep what one node sends in
  the lease group at the others. Its eleven tests passed twenty times in a
  row. Two readers, each checked by a second one, went over both cases before
  the push: nine findings, two of them major, one refuted, eight taken. The
  major ones: the hold check at the end of the first case passed at the first
  look that fitted, and nothing in the second case showed that the old
  leader's planner had asked for anything.
- **2026-12-30** — T9: one read of the planner at a time (of case H7). Test
  code only. `the_planner_reads_one_read_at_a_time`: the others see a holder
  dead that still runs, the leader's planner moves its groups and is told to
  stand off at the look that sees the change, so that the groups stay unsealed
  and their records are asked for every two ticks. One member falls silent:
  its links are up and carry nothing, and a read that asks its copies waits
  five seconds.
  Shown: over sixty ticks, in which a read came due thirty times, twelve
  begin; the case asks for two to fourteen. With a read allowed to begin while
  one is under way the case fails. Then the node speaks again, the planner
  goes on, and the cluster comes to rest.
  With this every line of the planner's task that ADR 0094 listed as not shown
  has a case of the harness that fails without it; the paragraph is now named
  "Shown on the real lease group". One thing stays unseen and is said there:
  that a read under way is dropped when the lead is lost.
  The harness can make a node silent, and let the others see a node alive
  again. Its twelve tests passed twenty times in a row.
- **2026-12-30** — T9: the reviews of 38fc8af, a38e2f9 and e87dd08.
  **A leave goes to no node that votes at the moment it is given.** The
  review asked whether a removal of voters around an unsure node that votes
  should be held, as it was before a38e2f9: the node weighs more among fewer.
  Two readers went through the lease group's library and the driver for a way
  that a leave stands for a voter, each checked by a second one. Under one
  unbroken lead there is none: a leave is given to a non-voter, the driver
  makes a node a voter only after the group answered that the leave is taken
  back, the leader keeps the leave across a change of members, and a leader
  that is elected holds none. Holding the removal would protect nothing and
  keep a dead voter in the quorum while the group does not answer; it stays
  unheld. Both found one way across leads, by reading and not by a run: the
  step is decided on a view from the top of the driver's tick, and where the
  driver waits after that while this node loses the lead and wins it again,
  with the node made a voter between, the step gave a leave to a voter. The
  step now reads the group's voters just before it gives, and a node that
  votes gets none. A test shows it, and fails with the filter out. ADR 0094
  states the rule and two limits: a voter that loses its lease log, as before,
  and a non-voter that loses it in the half second before it is made a voter.
  **Tests.** The latency test of the load generator prints the pairs that
  were off also when it passes. In the harness: the count of requests in a
  lease log says that it leans on nothing being let go behind a snapshot, and
  so do the two lines about a log fed from the first entry; the case of the
  lost lead waits for a lease log that stands before its cut, and compares
  the last applied entry of the old and the new leader at the end; the wait
  for the new leader's first entry is longer; why two new epochs cannot lie
  between two looks is said. ADR 0094 lists the one thing still not shown in
  a paragraph of its own.
  The wide suites passed on it.
- **2026-12-30** — T9: the rest of case H7, three cases. Test code only.
  `without_a_quorum_of_the_lease_group_no_set_changes`. Three of five nodes
  are stopped, none of them the leader. While its lease still lasts the
  leader's planner asks for one set change, which goes into its log and
  commits nowhere. Once the lease's time has passed and the planner has given
  up on that request, its board is at rest.
  Shown: at every one of sixty ticks from then the node still says that it
  leads, no quorum answers it, the board is at rest, and the planner has
  looked; the lease log is as long at the end, no request was taken as
  committed, and no group's lease, set, tenure or chain changed on the two
  nodes that are left. With the quorum condition taken out of the planner's
  lead the case fails.
  `a_set_change_that_names_a_node_that_is_cut_off_stops_nothing_else` and
  `..._that_is_silent_...`. Four armed nodes; a fifth joins and is absent
  from its first moment, cut off or silent, and seen alive. After ten ticks in
  which every driver has met it, the case gives a group a set with the absent
  node third.
  Shown: the holder and its other member apply the change and acknowledge an
  append under it; their placement has the new set within two ticks where the
  node is cut off, within eight where it is silent; the planner seals the
  change and the set stays. Then a holder that is there is stopped: the
  planner moves its groups, and the placement of the three nodes left follows
  within the same time. With the bound on the leader's wait for a member it
  has just added taken out, the silent case fails: the leader's driver stops.
  **Found, and carried to T10.** The design named the risk that the driver's
  loop stops on a node it cannot reach. It does not stop any more. It is held
  up: a silent member costs every node's driver the catch-up sweep's wait of
  five seconds a round, inside the loop, and the leader two seconds more once.
  The push of the lease state's sets to placement waits with the loop, and the
  store does not lean on it. This is as it was before agreed sets. ADR 0094
  says it under "What a silent member costs"; the sweep's wait belongs outside
  the loop.
  The harness can let a node join, give a group a set by a request of its own,
  and read what a driver pushed to placement. Its fifteen tests passed twenty
  times in a row. Two readers, each checked by a second one, went over the
  three cases before the push: ten findings, one of them major, all taken. The
  major one: the append could be acknowledged under the old set, before the
  holder had applied the change.
  Case H7 of the design is whole with this and the case of one read at a time.
- **2026-12-30** — T9: the reviews of 6b7f110 and 399507f. Tests, comments
  and the decision record; no line of the broker changes.
  The test of a step that is behind now shows that the lease group itself
  holds no leave, and not only the driver's books: the node then loses its
  lease log, as a voter, and is fed nothing. With the leave told all the same
  that line alone fails. The case of one read at a time counts, before the
  silence, eight reads and more in twenty ticks, so that the wait is the
  silent member's and nothing else's; and at its end the group of the holder
  that was seen dead is back at it, so the others did see it alive again. ADR
  0094 names a third limit of the leave: the second of the tellings, in which
  no election ends.
- **2026-12-30** — A correction to the message of 2cd2788. It says that the
  closure in the case of the lost lead cannot be one expression in this
  edition. That was written without trying it, and it is wrong: it compiles
  and passes the lints. The closure is one expression now, as the review
  asked.
- **2026-12-30** — T9: the first half of case H4. Test code only.
  `a_node_behind_on_the_lease_log_that_is_named_again`. Five armed nodes at
  factor 3; the planner seals and changes no set. A group over three nodes
  holds three records in each of three keys. From here the third node hears
  nothing of the lease group. The case gives the group another third member;
  one key gets a record, one is cut back, one is removed. Then the case gives
  the group its first set again, which the holder carries and the planner
  seals without the node that is behind.
  Shown: the node that is behind refuses an append under that set, its store
  counts one more write ahead of its lease state, and its rows are as they
  were. When the lease group's frames are let go it applies both changes, and
  with an append that comes at once its copy becomes the holder's, record for
  record, with nothing of the removed key; at no look does it hold another
  count of that key than its three old records or none. Given the group, it
  serves what was acknowledged.
  Three rules of the store's custody taken out, each caught: an append ahead
  of the lease state taken; a copy that is named again with rows written to
  as it is; a copy named again after a gap not taken for unwanted. The second
  one is caught because the append after the release meets the copy before
  the pass that empties it; the case does not force that order, and it was so
  in every run.
  The harness's sixteen tests passed twenty times in a row. Two readers, each
  checked by a second one, went over the case before the push: five findings,
  none above minor, one refuted, four taken.
  Case H4 of the design is whole with this and the case of the lost disk.
- **2026-12-30** — T9: the reviews of c5272c9, 2cd2788, a802f1b and 41d0960.
  Tests, comments and the decision record; outside the tests one check at
  build time and no line that runs.
  The case of an absent member measures the placement from the moment the
  lease state changed: before, the two or eight ticks began after an append
  that may take as long. It holds the placement against the lease state as it
  is at each look, so a second change of the group would be followed. The case
  without a quorum asks for at least one request in the leader's log, where it
  asked for exactly one. The case of one read at a time asks for six reads and
  more in the twenty ticks before the silence, and for thirteen at the most in
  the sixty after, which is what its comment worked out. The case of the node
  behind takes its count of refused writes when the count has stood for three
  seconds, looks at the key that was cut back on the way too, and says in its
  text that nothing makes its last append come before the pass that empties
  the copy. The two tests of a voter that loses its lease log share the code
  that takes the log away. The build now fails where the second in which a
  step tells the lease group is no shorter than an election; ADR 0094 says why
  two elections would be needed, and from when one is counted.
- **2026-12-30** — T9: case H5, and a fault in the harness that its review
  found. Test code only.
  **The harness measured the wrong wish.** `at_rest` and `off_wish` held each
  group against the ring's set as placement gives it, and that set begins with
  whoever holds the group now. So the holder was compared with itself, and only
  the members were held against the ring. Every case that ended "at the ring's
  wish" had checked the members and not the holder. They now go by the
  planner's own wish, the first nodes of the group's order, as many as the
  factor. All eighteen cases pass with it. The nodes of the harness are also
  built so that any member may hold a group, one that does not vote in the
  lease group too, as in a cluster that arms: without that the ring wishes no
  group under a non-voter.
  `a_member_that_lost_its_stores_gets_its_groups_a_new_epoch_at_factor_3` and
  `..._at_factor_2`. Six armed nodes, of which five vote. The sixth loses its
  lease log and its copies and is back in the same moment: nobody sees it
  dead. As a named non-voter it is fed the lease log again, through a lease
  store the case slows for that time.
  Shown: until its store has its fences no group that names it gets a new
  epoch, and the planner holds every group it holds for a store without
  fences. Then every group it follows in gets a new epoch under the holder it
  had, at every look: one at factor 3, with the followers turned round; two at
  factor 2, where the follower is swapped for a spare and comes back. No
  further one follows in seventy ticks. The groups it held are handed over and
  are its own again at the end. No more groups are open at a time than the
  node held, or thirty-two. The node holds again a record that was
  acknowledged before, and when that record's holder is stopped the group is
  taken over and the record served, at factor 2 by the node itself, whose copy
  is then the only one left.
  Five rules taken out, each caught: a lost copy brings no new epoch; at two
  members the lost copy becomes the holder though a spare is there; a holder
  whose store has no fences yet hands over at once; a holder that lost its
  copy keeps the group; the step gives no leave.
  Not shown: that the group could not have been taken over before the new
  epoch. The case shows that it can be after.
  Two readers, each checked by a second one, went over the case before the
  push: nine findings, three of them major, all taken. The major ones are the
  harness's wish above, twice, and a setup that held only by timing: the node
  that does not vote held groups that the ring did not wish under it.
- **2026-12-30** — Answers to the reviews of c310adc and d916dab. Test code
  and text only.
  The Will scenarios' look for the retained Will no longer fails at once on
  another retained message: a Will that an earlier, failed round left behind
  is replaced when the new one is stored, so the look goes on until then and
  names the stale one only at the end of its two seconds. A Will that was not
  there at the first look is now a warning with the time it took, so that a
  store that got slow shows before the two seconds are used up. Driven with a
  stub client through each path, and the whole script against a broker in
  both session modes.
  The window itself is written into ADR 0037 under "Left open": a client that
  subscribes between the live copy of a retained publish and its commit gets
  neither. Not decided.
  `placement_follows` in the harness took a group without a lease, and a
  placement without one, as following. It now needs a lease.
- **2026-12-30** — T9: case H8. Test code only.
  `a_far_behind_node_catches_up_while_groups_move`. Five armed nodes at
  factor 3. A sixth joins, and nothing the leader sends it in the lease group
  arrives. The leader takes it in as a member that does not vote, and at that
  moment a holder is stopped.
  Shown: every group the stopped node held is under its next member within
  three ticks, and the case of a dead holder with no such node is now held to
  the same bound, where it had thirty seconds. The placement of each of the
  four nodes the log reaches has a group the leader took over within three
  ticks more: the leader's driver is held at the new member for two seconds at
  the most. The next members serve what was acknowledged and acknowledge more.
  While the node is behind it has no lease state, no set names it, and it does
  not vote. The leader then takes a snapshot and lets go of its log up to
  there, and a set change and its seal follow. When the lease group reaches
  the node again it installs the leader's snapshot and gets the rest as
  entries, through a lease store the case slows. At no look does a set name
  the node while its store is without its fences, and the planner looked at
  least twice while the node followed the log with its store still without
  them. In the end the node votes, the cluster is at rest at the planner's
  wish, the node's lease state is the leader's, it is in more than twenty sets
  and holds more than twenty groups, and it serves a record that was
  acknowledged while it was behind, in a group it holds now.
  Four rules taken out, each caught: a node is named whatever its store says;
  the wait for an added member has no end; a snapshot is built of an empty
  state; an installed snapshot is not taken as the state. With the endless
  wait the case fails at the leader's placement, after the planner had moved
  every group in its three ticks: the planner's task was not held by the
  driver's wait, which is what the choice of a task of its own was for.
  Not shown. That the node does not follow the log is a second reason why no
  set names it while it is behind: taken out alone, nothing in this case
  fails, since its store has no fences either. That it does not vote is held
  twice too, by the decision and by the change, and neither was taken out
  here. The snapshot is taken by hand: that 5,000 entries bring one is the
  library's rule.
  Two departures from the design. The leader's frames are lost and not kept,
  so that nothing old arrives when the link opens. And the snapshot is asked
  for, where the design had the log grow to one.
  Two readers, each checked by a second one, went over the case before the
  push: seven findings, all minor, all taken. The heirs' keys are now read
  and not only appended to; the group of the record written while the node
  was behind can no longer be one of theirs; the guard on the time between
  following the log and the fences counts the planner's rounds; three
  comments said more than the case shows, one of them a reason I had given
  for losing the frames without reading the library, which sends an unreached
  member a few entries at a time and not its whole log.
- **2026-12-30** — Answers to the reviews of d510f79 and 43f9709, and the case
  the first of them asked for. Test code and text only.
  `a_holder_that_stops_before_the_new_epoch_leaves_them_unserved_at_factor_3`
  and `..._at_factor_2`. H5 had shown that a group can be taken over after the
  lost copy's new epoch, and had said that it did not show the other half.
  This does. The node that does not vote loses its stores; while its store is
  without its fences and no group that names it has a new epoch, a holder is
  stopped. The holder's groups that do not name the lost node are taken over
  within three ticks. Those that name it are handed on too, and are not
  served: seventy ticks after the lost node's store has its fences each has a
  new epoch under its next member, the board holds it as one whose earlier
  epoch no holder could read, its new holder refuses an append for want of a
  quorum and every other node of its set as one that does not hold it. The
  record is on the stopped holder's disk and not in the lost copy, and no
  node that runs serves the key. At factor 3 the follower that has the record
  does not serve it either.
  **What it showed of the planner.** The next member is the lost node itself
  where it stood second, and at factor 2 always: the lease state then names a
  node holder whose copy is empty. The planner hands a dead holder's group to
  its next member when nothing is known of that member's copy, and for a tick
  after a store got its fences nothing is: what was known of its copies is
  dropped, and the read that brings it again has only begun. It is the store
  that keeps such a holder from serving, by the read rule of its takeover.
  Nothing acknowledged is served wrongly or lost by it. It costs an epoch and
  an unsealed set per group, and when the stopped holder is back the group is
  read from it and carried, where it would otherwise have served at once.
  Whether the planner should wait that tick is for T10, with the board's
  view of such groups.
  Two rules taken out, each caught: a copy vouches whatever epoch it stands
  from (both factors); one other member is enough to read an entry (factor 3).
  Not shown: that the groups are served again when the stopped holder is
  back with its disk. The harness stops a node for good.
  **A limit of the ADR, met by the first draft and stated too narrowly.** The
  draft stopped the holder, a voter, right after the lost node was back
  behind a slow lease store. The leader still held the node's acknowledgement
  from before, took it for caught up, and made it a voter in the dead voter's
  place with its leave to start over taken back. When the node answered with
  its empty log, the library's assertion stopped the leader's lease task. The
  ADR had this as a limit, "in the half second before it is made a voter".
  That was too short, and my first correction of it was wrong in another way:
  I wrote that the time holds the node's absence while gossip shows it alive.
  A member that does not vote fills a place only while the leader has a link
  to it. So the time is that of a link the leader still has to a node that is
  gone, and, once the node is linked again, the time to its first answer,
  which a slow disk under its vote lengthens. The ADR now says so, with what
  frees a place, and with what follows in a debug and in a release build, the
  second read from the library's source and not run. The case stops the
  holder only when the leader has heard of the loss. A way to narrow the
  limit is written down for T10 and T11: remove a dead voter in one change
  and fill its place in a later one. It does not close it.
  From the reviews. The cases' sets are taken from the lease state and no
  longer from the ring (`sets_by_index`). `owned` says what it waits for: that
  every node has applied the same leases, not that a group is where the ring
  wishes it; that is what the arming needs, a set with the present holder
  first. `at_rest` and its failure text name the planner's wish. Not changed:
  every harness node may hold a group. The flag matters only where a member
  does not vote, which is so in the cases with six nodes; no case runs an
  armed cluster with the flag off and such a member. Whether such a cluster
  may arm is T11's check, and a case for it belongs there if it may.
  **A correction to 43f9709.** Its message said that a Will stored late
  "shows before the two seconds are used up". The smoke run is quiet and
  prints no warning of a scenario that passes, so in CI it did not show. A
  Will that takes more than a second to be stored now fails its scenario,
  with the time it took, measured to the look that found it; below that it
  stays a warning, seen where the run is not quiet. In four rounds with every
  line printed the Will was there at the first look each time.
  Two readers, each checked by a second one, went over this before the push:
  seven findings, one of them major, all taken. The major one is the link
  above. The others: the case now asserts the state it reaches and that the
  refusal is the store's; it reads the key on every node; the Will's time is
  taken before its clearing publish; and three statements of the ADR's limit
  said more than holds.
  From the review of 3b33998, on H8. The guard on the time between following
  the log and the fences counts the planner's rounds over looks in a row. The
  bound on a takeover names its tick, a second. Not changed: nothing in the
  case sees that the leader's driver is still in its wait when the holder is
  stopped. The harness has no view of that. It is the rule taken out, the wait
  without an end, that shows the case meets the wait.
  **One run that failed, not explained.** Of twenty runs of the harness's
  tests in a row, the first failed once, while the Will scenarios ran beside
  it. Its output was not kept, so which test it was is not known.
  Seventy-seven runs after it passed, fifty-eight of them with the
  processors or the disk kept busy or the Will scenarios beside them, and so
  did sixty runs of the two new tests alone with the disk kept busy. The
  loop keeps the output of a run that fails from now on.
- **2026-12-30** — T9: case H9, a node that leaves. Test code, and a way for a
  test to name leaving nodes to a node's planner.
  **The one change outside the tests.** A node's planner takes the nodes that
  are leaving from a function. In a broker that function gives nobody, as
  before: the same line, under `cfg(not(test))`. In a test build it reads a
  set the test writes (`NodeParts::leaving`). No broker's code path changed.
  The signal itself is T10's.
  `a_leaving_nodes_sets_move_off_it_and_its_drain_ends` (five nodes at factor
  3) and `a_leaving_nodes_sets_end_at_two_members_where_no_node_is_left`
  (three). Every group is at the planner's wish. The last node is told to
  leave: every node's planner is told, and the node runs its drain. A client
  appends to three keys, ten times a tick: of the first and of the last group
  the node holds, which the planner moves first and last, and of one it
  follows in.
  Shown: the drain ends, and when it does no set and no unsealed earlier set
  names the node, by the leader's lease state and by its own. Each group it
  held got exactly one new epoch. For none of the three keys are two
  acknowledgements more than a tick apart, a key's offsets rise, and the
  present holder of each serves every record that was acknowledged, at its
  offset. Every set has three members with five nodes, and two with three,
  where no node is there for the third place. The planner holds no group and
  the lease log gets no entry over ten ticks. The node then stops for good,
  the cluster is at rest at the planner's wish, and no group has another
  epoch than before the node stopped: its going moved nothing.
  `a_leaving_node_of_two_stays_and_its_drain_does_not_end` (two nodes at
  factor 2). A set is not brought below two members. Over a hundred and
  twenty ticks the drain does not end and counts all groups; the groups the
  node held are handed over in one change each and it stays their follower;
  the board holds every group as one that has no spare; the three groups the
  client writes to serve all the while; and at the end every group
  acknowledges an append.
  Four rules taken out, each caught: a leaving node is wished like any other;
  a set may go down to one member; the drain does not look whether a set
  names the node; a leaver that cannot leave is not said.
  Not shown: the signal that a node is leaving, which no broker has yet; that
  the node's copies are emptied after it left the sets (the cut case shows an
  emptied copy); a node that leaves while another is dead. The bound of a
  tick between two acknowledgements rests on at most one refusal that is
  asked again after half a second, and not on a rule that promises it.
  Two readers, each checked by a second one, went over the case before the
  push: seven findings, one of them major and refuted by its checker, the
  rest taken. The refuted one said the client's count could be wrong across a
  change of holder, when the next holder takes up a record the old one had
  refused. Its checker found no way for that here. The count no longer leans
  on it all the same: each try has a record of its own, a key's offsets have
  to rise, and what is served has to hold every acknowledged record and
  nothing but refused tries beside them. The client wrote to one group and
  the text said every group served; it writes to three now, and the two-node
  case asks every group once at the end. The start is asserted to be at the
  planner's wish, on which "one change" leans. And that the node's going
  moves nothing is now checked, by the epochs before and after.
- **2026-12-30** — Answers to the review of 1bce84e. Test code and text only.
  **The limit, run without the library's assertion.** The review asked what
  the build that ships does where the debug build stops on the assertion.
  The first draft of the case was run again as a probe, with debug
  assertions off: a voter stops right after a non-voter came back with its
  lease log lost, behind a slow lease store. The probe never got past that
  moment. For twenty-eight minutes the process used a whole processor and
  the paused clock did not move; three looks into it found a frame being
  handed to a node, the leader's replication stream to that node building
  its next request, and a task woken by the leader's changing metrics. So
  the leader asks the node again at once and the node refuses, without an
  end. In a broker that is a loop at the pace of the round trip between the
  two, until the leader lets go of its log past that entry or another node
  leads. The ADR says so now, and says which part was run and which was
  read. The probe is not in the tree: a test that does not end is no test.
  The same would follow for a voter that loses its lease log, the first of
  the ADR's limits. That was not run.
  For T10 and T11, beside the two-step change of voters: a count of refused
  replication requests per member, so that such a loop is seen, and what an
  operator does about it, which is to have another node lead.
  The case's guard is now specific to the loss: it waits until the
  acknowledgement the leader holds of the node is below the one from before,
  where it had waited for the node to leave the set of those that follow
  the log, which a long log could empty for another reason. The Will check
  counts its second from the first look, after the subscriber has
  subscribed, and the bound has a name. The ragged lines of the ADR's
  paragraph are reflowed.
- **2026-12-30** — Answers to the review of e883290, on H9. Test code only.
  Each key of the leaving-node cases has a client of its own now. They ran
  one after another in one loop, so a key whose append waited through its
  group's handover counted against the two others, and the bound of a tick
  between two acknowledgements of one key measured the slowest of three. The
  bound has a name and says that no rule promises it. The epochs are looked
  at once more when the drain has ended, so that "exactly one new epoch" does
  not lean on the seal coming a tick before the end. The last check names
  the group that fails it. `leave` says that a node built later is not told.
- **2026-12-30** — Answers to the review of 627942b. Test code and text only.
  The guard of the unserved-groups case compared two optional numbers, and
  "none" is below any number, so it also passed where the leader kept no
  book of the node at all: where it does not lead, or the node is no member.
  It now passes only while the leader keeps its book of the node and that
  book holds less than before. Which of the two trips it is asserted: the
  acknowledgement taken back to none. That is the library's answer to a
  shorter log while the node's leave stands. The ADR's "keeps the old
  acknowledgement" is the other case, a shorter log with no leave.
  **How to run the limit again.** No test in the tree does. In the case
  `a_holder_that_stops_before_the_new_epoch`, leave out the wait for the
  leader to hear of the loss, so that the holder is stopped right after the
  lost node is healed behind its slow lease store. In a debug build the
  leader's lease task then stops on the library's assertion. With
  `CARGO_PROFILE_DEV_DEBUG_ASSERTIONS=false` and
  `CARGO_PROFILE_TEST_DEBUG_ASSERTIONS=false` the test does not end: it uses
  a whole processor and its clock stands still.
  Not done: an ignored test for it. Here an ignored test is declared with
  the tier that runs it, and no tier could run this one: in the build it is
  about it has no end, and a watch that gave up after some seconds would
  leave its thread turning for the rest of the run. The test belongs with
  the mending, in T10 or T11, where it has an end.
  Not done either, and not mine to do unasked: an issue for the limit. The
  delivery record and the ADR hold it; an issue is the owner's call.
- **2026-12-30** — Before the merge of pull request 1286: a review of what the
  whole branch changes for a broker that does not arm, and what it found. Five
  readers, one each for the replica log and the store's write path, the driver
  and the lease group's members, the group-routed store and the plane, the
  wire and the upgrade, and the release notes; each was checked by a second
  reader. Nine findings, all confirmed, none a blocker. Two change code that
  every broker runs.
  **A segment gets room behind its head.** The fix of the double roll wrote a
  batch into the segment its roll had begun, behind the head. The segment was
  still sized for its room alone. A head as long as a segment, which a node
  with about a million keys that were ever truncated has, then filled it, and
  every later batch began another segment and wrote the whole head again. A
  segment is now as much larger as its head is long, and the next one is
  prepared with room for a head as long as the last. A roll takes a prepared
  segment that leaves at least half the room and is not more than the room
  again too large; else it makes one of the exact size. A segment longer than
  the configured size is nothing new to a reader: 1.3.0 reads a segment to the
  end of its file. Shown at the segment log and at the replica log, each test
  failing with the old sizing.
  **The sweep asks about many keys at a time.** The fix of the copy that holds
  only a mark has a node ask each member that lists such a key whether it
  holds an entry above the mark. It asked one key after another, on the
  driver's loop, which also moves leases and changes voters. It asks about 64
  at a time now. A member that does not answer still costs one wait: the
  questions asked together wait together, and no key after them is asked of
  it. The number of questions is as before; the time on the loop is a
  sixty-fourth. Not done: an end to it by the clock. A node with very many
  such keys still spends that many round trips there, and the sweep's place is
  outside the loop, which T10 has.
  **The release notes** now say first, under the known limits, that a
  partition can still lose acknowledged durable messages: the fix is built in
  part, is off, and nothing turns it on yet. They name the fix they had left
  out, the count of writes that outlives a removal, with what it leaves open;
  the cost of the sweep's question; what still holds the leader's loop; and a
  group whose copy stays uncounted after a session was removed and created
  again while a node outside its set keeps rows of the earlier life. That last
  one is a limit of the question added here, found by reading and not run.
  **The records.** The ADR's head and two of its lines said the planner and
  the harness were not built. The upgrade test's text said more than the test
  does: no phase of it writes a floor that 1.3.0 then reads, which rests on
  reading 1.3.0's code.
  Not changed: the ADR and this record say that everything here is released
  in 1.4.0 and that an operator turns the new mode on. That is the plan the
  maintainer decided, and it holds as long as 1.4.0 waits for T10 and T11.
  The wide suites ran on the head before these two changes and again with
  them.
  **The two changes were read in turn**, by two readers, each checked by a
  second: nine findings, all confirmed, none against the changes' own
  correctness. Taken: the texts that said a segment grows to the configured
  size; the sweep's comments, which claimed a sixty-fourth of the round trips
  where the 64 are counted for each group apart, and one wait for a silent
  member where one that answers some questions can cost almost two; and a
  test that used a wait of half a second where nothing was to be waited out.
  **Left for the next pull request, each written down here so that it has an
  owner.** In the segment log: after a restart the first prepared segment has
  no room for the head, so a store whose head is over half a segment zeroes
  its next segment on the write path once; the compaction's trigger counts
  heads as dead bytes, so a store whose head is as long as a segment and that
  holds several segments of live data compacts without end, as 1.3.0 does
  from a lower mark; and, in 1.3.0 too, a roll that fails while its segment is
  made, on a full disk, leaves the segment's file behind under its name, after
  which the store may not open again or cannot roll until it is restarted.
  That last one is the gravest of the three and is the first thing to mend.
  In the sweep: the questions are counted and not weighed, so 64 answers of
  large entries, or of whole logs from a node older than 1.3.0, can outrun
  the wait and have a member taken for silent; and the time on the driver's
  loop has no end by the clock. Both end with the sweep in a task of its own
  (T10).
- **2026-12-30** — Of what the entry above left for the next pull request, the
  segment log's part is done but for one point: a roll that fails leaves nothing
  behind, and the first prepared segment after a restart has room for the head. The
  record is with the segment log's own (ADR 0078 §3 and its delivery record). Still
  open there: the compaction's trigger counts heads as dead bytes. Still open here:
  the sweep's questions are counted and not weighed, and its time on the driver's
  loop has no end by the clock.
- **2026-12-30** — Four points of the reviews of the harness that were still open,
  test code only. The epochs of a leaving node's groups are sampled before its
  drain is begun, not after: on the harness's one thread that came to the same,
  and on another runtime it would not. The wait for the leader to hear that a
  node's lease log is gone now waits for a book that holds less than before, as
  the record said, where the code took any change. Its failure text says that a
  book which is not there means node 0 does not lead. And the guard that a
  leaving node holds more than twenty groups says why the count is the same in
  every run: the ring over the harness's fixed node names.
- **2026-12-30** — Case H10 of task T9: clients that write while a group is
  carried (`clients_that_write_while_a_carry_runs`). Test code only. Five armed
  nodes at factor 3; fifty keys of one group with a client each, twenty that
  append, fifteen that also truncate by the counted truncation, fifteen that
  also remove while the chain is open; thirty-two idle keys. The member that is
  to hold the group falls behind first: what the holder sends it is kept, so what
  is acknowledged then, appends and counted truncations and six whole keys, is
  with the holder and the third member alone. The group is then given a set that
  the lagging member holds, with what it sends the set's new member kept, so
  that every first touch waits and the carry is begun and not recorded for long.
  In that time appends, counted truncations and removals are answered, some
  hundreds, tens and tens in the runs made; the case asserts at least one of each
  before anything else. The
  planner seals the change as placed. Then the group is given to the third
  member with the writer's frames to it kept, so that it has to read its own copy
  and the new member's, and it serves every key as its client was answered; and
  so does the holder at the ring's wish at the end.
  **Three new harness methods:** the copies' plane of one direction of a link
  kept and let go, and the counted truncation.
  **What it holds, by taking each rule out once:** a removal under an open chain
  leaves its mark (without it an offset is given out twice); an earlier set is
  read from its holder or from both others (with one other copy enough, a record
  acknowledged while the new holder lagged is lost); the carry takes over the
  keys its listing names (without, the keys the holder never heard of are served
  empty); and with neither of the carry's two takeovers, no write falls into the
  carry at all. **What it does not hold, and does not claim:** that an offset
  waits for a removal's mark to be counted, and that the counted truncation is
  counted: both changes pass, since the marks reach every follower that is not
  held in this case all the same. The store's own tests hold those two. The
  carry's second pass over its own copy alone is not needed here either.
  **Reviewed** by two readers, each checked by a second: nine findings, one
  major, all taken. The major one: the first draft read the keys back only at
  the ring's wish, and the planner brings the group there by a set that the
  writer still holds, so that only the writer's copy was ever read. Hence the
  holder that cannot read the writer. The lag then held no truncation and no
  unknown key, and has both now. The rework was not read again; the changes it
  answers to are the ones taken out above.
  The harness has twenty-five tests. H11, H12 and the task's records are left.
- 2026-12-31 — **T9, the last two cases of the harness: an arming and a
  disarming that one node does not hear of. T9 is done.**
  Both cases were mapped first by three readers, each checked by a second
  (the harness, the arming, the disarming). The map changed the design of both.
  **The arming** (`an_arming_while_the_old_holder_is_behind`). Five unarmed
  nodes at factor 3. The holder of a group is kept from the lease group and the
  others are armed; it is acknowledged on, by followers that are armed. Past
  the design: the group is then given to one follower while the other has not
  heard of that, so that the old holder is acknowledged a record the new
  holder's copy refuses. The new holder serves nothing until the other follower
  has heard, then reads that record from its copy. The old holder is refused
  from there on, by each follower below the tenure's start, and keeps the record
  it tried on its own copy; when it hears at last, the copy is emptied and
  filled, and the group goes back to it with exactly what was acknowledged.
  Taken out and caught: the entry from before the arming read from one copy; an
  arming that starts the tenure at its new epoch; a change of holder that does
  not move the tenure's start; a copy that takes a write below it; a copy named
  again above its fence that is not emptied. Taken out and not caught, and not
  claimed: the stamp and the gap conditions of a vouching copy, since every copy
  here vouches; the custody rules' own tests hold those. Not drawn: factor 2,
  where the new holder cannot read without the old one; an arming with another
  set than the holder counts over, the known limit; a write of the old holder
  while the new one carries; truncations and removals.
  **The disarming** (`a_disarming_with_one_node_behind_refuses_only_a_new_epoch`
  at factor 3 and at factor 2). The design said that the node behind refuses
  what the agreed rules refuse and that at factor 2 the groups that count on it
  wait. The map showed that neither happens by a disarming alone: it mints no
  epoch, so the node behind is named at the epoch everyone writes at. The case
  shows that first, with clients writing across the disarming and no wait of a
  tick, and every group acknowledged at the first try afterwards. Then it gives
  one group a new epoch under the same holder: the node behind refuses that as
  ahead of its lease state, at factor 3 the group goes on, at factor 2 it is
  refused for want of a quorum until the node has heard. In the end no node is
  armed, every key is served as acknowledged, and no lease has moved since
  before the disarming but by that one epoch. On the way a group under another
  holder shows that a state cannot be disarmed then: for its open chain first,
  for its holder once sealed.
  Taken out and caught: a copy that takes a write ahead of its lease state; a
  disarming that does not ask who holds a group; a disarming over an open chain;
  an assigner that gives a group at its owner a new lease.
  Not drawn: a node behind by more than the disarming; a truncation or removal
  sent to the node behind; a write at an epoch whose set does not name it; a
  copy that nothing names.
  **Found by reading, not run, and handed to T11** (ADR 0094, D7): three ways
  an old caught-up stamp vouches after a disarming for what its copy does not
  hold. The new mode is off in a broker, and nothing disarms one.
  **Reviewed** by three readers, each checked by a second: thirty-two findings,
  two major, both in the disarming case and both taken. It said that nothing
  waits after a disarming and asked each holder again until it answered; it
  now takes the first answer. It said that no lease moves and took its
  baseline after the assigner's first ticks; it now takes it before the
  disarming. The other findings were claims wider than their assertions, in
  both cases, and stale lines in the ADR; all taken but the ones named above as
  not drawn. The rework was not read again; the rules taken out were run again
  on it.
  **The harness:** `arm()` is `stamped()` and `arm_on()`, and `may_disarm()`,
  `disarm_on()` and `mint()` are new. Twenty-eight tests, run twenty times
  without a failure before the rework and again after it.
  **The records:** ADR 0094 has the planner's ranking of heirs as built, the
  sentence on a leaving follower, what "the same set" means, two costs, what a
  disarming alone does not pause, and what these two cases show. Two lines that
  said the planner was still to come are corrected. T10 and T11 carry what T9
  hands on.
  Test-only and records: the wide suites were not run for it.
