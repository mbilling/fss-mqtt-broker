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
    title: "D8.2: a takeover that dies half way costs nothing acknowledged: the re-commit sends a key's top entry first, and the merge keeps everything up to the last entry whose tag is at least every tag below it"
    status: done
    date: 2026-12-27
    evidence: "Issue #1030. cluster_log.rs: a takeover re-tagged a key's entries on its own copy from the lowest offset up, then sent them all at once. An owner that died after one of three left [1 at the new epoch, 2 and 3 at the old], and the next merge cut 2 and 3 as a tail from a lower epoch: the test read one record where three were acknowledged. recommit_retagged now sends the top entry first and the rest only once a write quorum holds it (recommit_wave), and merge_replica_logs_tagged keeps the contiguous run through the last entry whose tag is at least every tag below it, where it cut at the first dip. Tests: a_takeover_that_stops_half_way_costs_nothing_acknowledged (the owner's writer stops after one and after two of its own writes) and merge_keeps_what_lies_below_a_later_high_tag, which also shows a tail above that tag still cut; the first fails with the old order, both with the old rule. merge_truncates_a_tail_whose_tag_regresses and the 1000-seed durable_sim pass unchanged. Each recovered key with more than one entry now costs two quorum rounds instead of one; not measured. Added after the review: a_takeover_that_stops_in_its_fan_out_costs_nothing_acknowledged (the owner dies with the top on a quorum and one more entry on one follower; fails with the old rule), and merge_can_serve_two_owners_unacknowledged_entries_side_by_side, which pins what the rule does not promise: with appends under way at once a copy can hold an owner's later entry without its earlier one, and an older owner's unacknowledged entry at the earlier offset is then served below it, where the old rule cut both. Nothing acknowledged is displaced; the cost is a message delivered although its publisher was told nothing. Tags alone cannot tell that layout from a re-commit that stopped, so the rule was not narrowed."
  - id: 0094-T4
    title: "D8.3: a replaced group log is closed: it refuses a submit and reports no commit"
    status: done
    date: 2026-12-27
    evidence: "Issue #1030. A group's log is replaced when its replica set changes under the same lease. A caller that still held the old one was given the next offset by it, which the new one gave out too, under an equal tag; an append under way on the old one was acknowledged after the new one had recovered without it. Both tests read Ok(2) from the replaced log. cluster_log.rs: ClusterLog::close, called by the store when it replaces a group's log, after which submit_open hands the record back and the commit step fails what is staged; the store submits on the group's present log (GroupRoutedLog::submit). The new log's seqs start above the old one's (with_seq_base), because a write of the old log can still reach a copy afterwards. Tests in cluster_store/tests/rebuild.rs, with the owner's writer and the followers holding one append back: a_replaced_log_takes_no_append and an_append_under_way_on_a_replaced_log_is_not_acknowledged; each of the three parts (the refusal at submit, the refusal at commit, the seq base) taken out fails one of them. What a publisher sees: an append that is under way when its group's replica set changes now fails, where it was acknowledged and could be written over."
  - id: 0094-T5
    title: "D5: a replica refuses a write below the start of the group's tenure in its own applied lease state, and a store without a fence for every group accepts nothing until its lease state has caught up to a point heard from the leader after it started"
    status: planned
    issue: 1030
    notes: "Size M. No format change, but it sits on every replica write: a fault here refuses a rightful holder. To check before building: how a follower reads the leader's commit index from openraft 0.10."
  - id: 0094-T6
    title: "D1: the lease state holds each group's set, chain and tenure start and the nodes' names; the requests that change them; dormant until armed, with the unarmed bytes pinned by the existing golden tests"
    status: planned
    issue: 1030
    notes: "Size M. Format work: a minor release only. Nothing proposes any of it yet."
  - id: 0094-T7
    title: "D2 and D4 in the store: the agreed set in routing, the holder's own copy in every acknowledgement, the fence round, recovery from the old holder or every other member of each chain entry, and the refusal when they do not answer; the three partition tests pass"
    status: planned
    issue: 1030
    notes: "Size L. The core of the fix, in the store's routing and recovery. The test harness hands out what the lease group would commit; the tests' assertions do not change. Dormant in production until T11."
  - id: 0094-T8
    title: "D4 group-wide: agreed sets in placement for the sweep, health and the drain; the stamp rules; the carry in its own task; the seal; copies deleted when no set and no chain names a node"
    status: planned
    issue: 1030
    notes: "Size M to L. Many readers of the replica set. Closes the second way of today's defect: an empty copy stamped once the roster dropped the members that held the data."
  - id: 0094-T9
    title: "D3: the leader's planner: forced, replacement and voluntary set changes, the hold when the old sets cannot be read, arming and sealing; with a multi-node test harness over the real lease group"
    status: planned
    issue: 1030
    notes: "Size L. The crate has no harness that cuts a real lease group into two sides; this task builds it and a five-node partition test on it."
  - id: 0094-T10
    title: "D6 and operations: the decommission drain, the factor change on agreed sets, the operator's command that accepts the loss of named nodes, /statusz, the gauges for held groups and chain length, readiness"
    status: planned
    issue: 1030
    notes: "Size M. T11 must not ship without the gauges."
  - id: 0094-T11
    title: "D7: the gate: the protocol version, the setting, arm and disarm with the snapshot and purge it needs, and the two-binary roll test (roll up, arm, write, disarm, roll back under load); the corrections to GLOSSARY and ADR 0006, 0043, 0073 and 0080"
    status: planned
    issue: 1030
    notes: "Size M. Little code, but it carries the rollback story. This is the task that changes behaviour in production."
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

The record is Proposed. Of its four decisions the first is taken: everything here is
released in 1.4.0, T2 to T4 first. The other three (on by default or not, what a group
without copies does, and the holder's own disk in every acknowledgement) are open, and
T5 onward waits for them. So does 1.4.0.

A gap the tests leave, for T7: the partition tests give every replica the write from
before the cut (`level`). A copy on the far side that lacks the last write before the cut,
which a real cluster can produce, is in no test yet.

## Status

<!-- status-table:0094 -->
| Task | Status | Issue | When | Evidence / notes |
|------|--------|-------|------|------------------|
| 0094-T1 | ✅ done | — | 2026-12-27 | "Issue #1030. crates/mqtt-cluster/src/cluster_store/tests/partition.rs: five nodes with the real store each, cut two against three. All three tests fail on main and are ignored as known defects: at factor 3 both sides acknowledge offset 2; at factor 2 the side without a copy acknowledges offset 1 after the roster shrank; after the heal the log holds offset 1 only. The design was written three times independently (agreed sets in the lease state; sets recorded with requests 1.3.0 can decode; no agreed sets, read all but one), each attacked by a reviewer looking for a schedule that breaks it; ADR 0094 is the first, with the repairs its attack found. By reading throughout: no part of the design is built or run." |
| 0094-T2 | ✅ done | — | 2026-12-27 | "Issue #1030. cluster_log.rs: a batch on a shard writer decides with the state locked, writes with it released and applies with it locked again; the fence a factor change raised in between was assigned back to the batch's epoch, in memory and on disk (the test read 5 where 9 was raised). ReplicaState::raise_fences_on takes the state's gate alone, a batch holds it shared from decision to apply, and a batch's fences are taken only where higher (ReplicaState::raise). The driver raises through raise_fences_on. Tests: a_fence_raised_while_a_batch_is_written_does_not_fall (memory and after a reopen) and a_batch_cannot_lower_a_fence; each fails with its half of the fix taken out. The review of the change found a second write from outside the writers: the collection's delete of a copy the node no longer has to hold (replica_change.rs collect_round). It now waits at the same gate (ReplicaState::alone); before, a delete between a batch's decision and its apply left the batch's entry in the deleted copy, and its fence row could land below the batch's. Test: a_copy_deleted_while_a_batch_is_written_stays_deleted_or_whole. The compare when a fence row is written, which the record names, is not built: with every outside write at the gate nothing writes a lower row after a higher one, and the rows a batch writes are already only those above what the state takes the disk to hold." |
| 0094-T3 | ✅ done | — | 2026-12-27 | "Issue #1030. cluster_log.rs: a takeover re-tagged a key's entries on its own copy from the lowest offset up, then sent them all at once. An owner that died after one of three left [1 at the new epoch, 2 and 3 at the old], and the next merge cut 2 and 3 as a tail from a lower epoch: the test read one record where three were acknowledged. recommit_retagged now sends the top entry first and the rest only once a write quorum holds it (recommit_wave), and merge_replica_logs_tagged keeps the contiguous run through the last entry whose tag is at least every tag below it, where it cut at the first dip. Tests: a_takeover_that_stops_half_way_costs_nothing_acknowledged (the owner's writer stops after one and after two of its own writes) and merge_keeps_what_lies_below_a_later_high_tag, which also shows a tail above that tag still cut; the first fails with the old order, both with the old rule. merge_truncates_a_tail_whose_tag_regresses and the 1000-seed durable_sim pass unchanged. Each recovered key with more than one entry now costs two quorum rounds instead of one; not measured. Added after the review: a_takeover_that_stops_in_its_fan_out_costs_nothing_acknowledged (the owner dies with the top on a quorum and one more entry on one follower; fails with the old rule), and merge_can_serve_two_owners_unacknowledged_entries_side_by_side, which pins what the rule does not promise: with appends under way at once a copy can hold an owner's later entry without its earlier one, and an older owner's unacknowledged entry at the earlier offset is then served below it, where the old rule cut both. Nothing acknowledged is displaced; the cost is a message delivered although its publisher was told nothing. Tags alone cannot tell that layout from a re-commit that stopped, so the rule was not narrowed." |
| 0094-T4 | ✅ done | — | 2026-12-27 | "Issue #1030. A group's log is replaced when its replica set changes under the same lease. A caller that still held the old one was given the next offset by it, which the new one gave out too, under an equal tag; an append under way on the old one was acknowledged after the new one had recovered without it. Both tests read Ok(2) from the replaced log. cluster_log.rs: ClusterLog::close, called by the store when it replaces a group's log, after which submit_open hands the record back and the commit step fails what is staged; the store submits on the group's present log (GroupRoutedLog::submit). The new log's seqs start above the old one's (with_seq_base), because a write of the old log can still reach a copy afterwards. Tests in cluster_store/tests/rebuild.rs, with the owner's writer and the followers holding one append back: a_replaced_log_takes_no_append and an_append_under_way_on_a_replaced_log_is_not_acknowledged; each of the three parts (the refusal at submit, the refusal at commit, the seq base) taken out fails one of them. What a publisher sees: an append that is under way when its group's replica set changes now fails, where it was acknowledged and could be written over." |
| 0094-T5 | ⬜ planned | [#1030](https://github.com/mbilling/fss-mqtt-broker/issues/1030) | — | "Size M. No format change, but it sits on every replica write: a fault here refuses a rightful holder. To check before building: how a follower reads the leader's commit index from openraft 0.10." |
| 0094-T6 | ⬜ planned | [#1030](https://github.com/mbilling/fss-mqtt-broker/issues/1030) | — | "Size M. Format work: a minor release only. Nothing proposes any of it yet." |
| 0094-T7 | ⬜ planned | [#1030](https://github.com/mbilling/fss-mqtt-broker/issues/1030) | — | "Size L. The core of the fix, in the store's routing and recovery. The test harness hands out what the lease group would commit; the tests' assertions do not change. Dormant in production until T11." |
| 0094-T8 | ⬜ planned | [#1030](https://github.com/mbilling/fss-mqtt-broker/issues/1030) | — | "Size M to L. Many readers of the replica set. Closes the second way of today's defect: an empty copy stamped once the roster dropped the members that held the data." |
| 0094-T9 | ⬜ planned | [#1030](https://github.com/mbilling/fss-mqtt-broker/issues/1030) | — | "Size L. The crate has no harness that cuts a real lease group into two sides; this task builds it and a five-node partition test on it." |
| 0094-T10 | ⬜ planned | [#1030](https://github.com/mbilling/fss-mqtt-broker/issues/1030) | — | "Size M. T11 must not ship without the gauges." |
| 0094-T11 | ⬜ planned | [#1030](https://github.com/mbilling/fss-mqtt-broker/issues/1030) | — | "Size M. Little code, but it carries the rollback story. This is the task that changes behaviour in production." |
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
