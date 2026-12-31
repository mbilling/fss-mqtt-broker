---
adr: "0078"
title: "The replica store becomes an append-only segment log — the disk is the limit, not the B-tree"
adr_status: Accepted
tasks:
  - id: 0078-T1
    title: "The segment log — format, one-flush batch commit, torn-tail recovery, segment roll"
    status: done
    issue: 659
    date: 2026-09-28
    evidence: "PR #663. crates/mqtt-cluster/src/segment_log.rs — preallocated segments of framed records (len, crc32c over kind+lsn+payload, kind, lsn, payload); a batch is one pwrite + one fdatasync; replay in LSN order stops at the first invalid record (CRC, LSN out of sequence, length out of bounds): a torn tail in the last segment, corruption (open fails) in any earlier one; recovery ZEROES the rest of the segment from the valid end so intact records of an unacked batch can never replay (the equal-size case an LSN check misses — mutation-checked: removing the zeroing fails two tests); a new segment is created, extended, flushed and its directory flushed before any record lands in it; an empty segment from a crashed roll is removed; drop_before deletes a prefix, never the active segment. CRC-32C in-house (check value 0xE3069283), no new dependency. 12 unit tests, incl. the zero-gap sector-reorder ghost (review finding). Standalone: T2 wires it into ReplicaState."
  - id: 0078-T2
    title: "ReplicaState on the segment log, behind MQTTD_REPLICA_STORE=redb|log"
    status: done
    issue: 660
    date: 2026-09-28
    evidence: "PR #665. One commit path (drive_plan) feeds a redb sink or a log sink, so the engines cannot drift; log records mirror the redb rows (Truncate carries up_to AND low_water). A differential test drives the same changes through every apply path on both backends (1 and 4 shards) and requires identical state live and after reopen — mutation-checked. One-way import from redb (staged, renamed into place; redb files kept as *.imported; an interrupted import is redone); redb refuses a log-format data dir. MQTTD_REPLICA_STORE wired in main.rs (default redb); store_watch counts the log dir; the restore guard treats it as store files. Default stays redb until T4. Review fix: the store counts as committed once shard 0 carries its format stamp, not once its directory exists (an unstamped shard 0 left by a crash is a fresh store; regression test, mutation-checked)."
  - id: 0078-T3
    title: "Space reclamation — segment drop and bounded compaction"
    status: done
    issue: 661
    date: 2026-09-28
    evidence: "PR #667. LogShard tracks where each live entry's record sits and per-segment live counts (decoded from the records it just wrote — the replay's own decoder); drops a dead PREFIX of segments; restates format, fences, caught-up sets and low-waters (a new LowWater record that deletes nothing) at every segment head; above 2x live bytes copies the oldest segment's live entries forward a bounded step per batch (1/4 segment, max 1 MiB) under the state lock. The import writes through the same path, so it restates heads too. Review fixes: a failed compaction append puts back the entries it took (no permanent pin); an entry tracked as live but absent from the state is untracked as dead; one call examines at most 4,096 queued entries; compaction starts with one non-active segment, not two. Tests: bounded growth when consumers keep up, a slow consumer compacted forward (not pinning the log), metadata outliving its segment — each equal to the redb reference after reopen; the three review fixes, each mutation-checked."
  - id: 0078-T4
    title: "Evidence and the default flip — the writer's hot path is not the limit (§6)"
    status: planned
    issue: 662
    notes: "First log-store calibration 2026-09-28: WRITER-BOUND (musl allocator) and failed on false queue-overflow drops (the truncate flusher). Re-run as a redb/log A/B on one provisioning after the fixes; the flip needs every criterion in ADR 0078 §6 (criterion 1 amended 2026-09-28). AUDIT 2026-10-01 (recorded from an issue audit; status unchanged): The redb/log A/B ran 2026-09-29 on one provisioning (candidate 512ec41, 3 x CCX23 + 8 x CCX33; results in issue #662, no bench/scale card yet): log store GREEN to 12 sites / 24k msg/s per node at p99 <= 100 ms vs redb 6 sites / 12k per node; writer 0.010 vs 0.021 ms/op; no loss on either. Criterion 1 NOT met (both WRITER-BOUND, log writer up to 90% busy with the disk at most 36% utilised); criterion 3 met in substance but uncertified (the log arm's in-arm control aborted on a 5.2 ms clock bound); criterion 4 met (local suites); criterion 5 (recovery per GB) open. Remaining before the flip: a certifying log-arm re-run with its control, criterion 1 (cut per-op work or amend), criterion 5, and a published card. EVIDENCE 2026-10-22 (status unchanged): criterion 1 met on the 2026-10-21 run (bench/scale/durable-knees-2026-10-21.md): the log-store arms at 10 and 3 nodes read DISK-BOUND, not WRITER-BOUND (one flush up to 113% / 74% of a commit, disks at most 42% / 34% utilised). Criterion 2 not met as written: at the knee the brokers' durable appends are even (38.6k-41.1k/s at 3 nodes) across barrier floors 2.9x apart (996-2,906/s), because placement spreads the load; an amendment is proposed (no broker WRITER-BOUND on the knee rung, the knee not set by the slowest disk). Criterion 3 met and certified (27k per node at 10 nodes, 30k at 3, GREEN). Criterion 4: durable_sessions 13/13, inflight_durability 4/4, false_dead_delivery 12/12, cluster_stress 16/16, cluster_proc 8/8 with MQTTD_REPLICA_STORE=log and MQTTD_DURABLE_WRITE_ELISION_MS=50 (after #1090); the torn-tail unit tests are in segment_log.rs and replica_log.rs. Criterion 5 measured: replay at open (replica_log::tests::replay_time_at_open_per_gb, release, live appends with nothing truncated, one shard, 64 MiB segments, a Mac SSD): 1,343 MB in 7.4 s (5,646 ms per GB), 2,623 MB in 16.5 s (6,441 ms per GB), 650-725k records/s. THE FLIP (1.3.0 defaults PR, decided 2026-10-23, option A): unset MQTTD_REPLICA_STORE, a fresh data dir gets the segment log and a data dir that already holds redb keeps it (StoreBackend::for_data_dir), so an upgrade from 1.2 changes nothing on disk and rolling back stays possible; MQTTD_REPLICA_STORE=log migrates a node, once. Criterion 2 dropped (#1094); the default rests on criteria 1, 3, 4 and 5, all met."
---

# Delivery: ADR 0078 — The replica store becomes an append-only segment log

[ADR 0078](../adr/0078-replica-segment-log.md) · tasks and status in the
frontmatter above · this file is the plan, progress log, and changelog.

<!-- status-table:0078 -->
| Task | Status | Issue | When | Evidence / notes |
|------|--------|-------|------|------------------|
| 0078-T1 | ✅ done | [#659](https://github.com/mbilling/fss-mqtt-broker/issues/659) | 2026-09-28 | "PR #663. crates/mqtt-cluster/src/segment_log.rs — preallocated segments of framed records (len, crc32c over kind+lsn+payload, kind, lsn, payload); a batch is one pwrite + one fdatasync; replay in LSN order stops at the first invalid record (CRC, LSN out of sequence, length out of bounds): a torn tail in the last segment, corruption (open fails) in any earlier one; recovery ZEROES the rest of the segment from the valid end so intact records of an unacked batch can never replay (the equal-size case an LSN check misses — mutation-checked: removing the zeroing fails two tests); a new segment is created, extended, flushed and its directory flushed before any record lands in it; an empty segment from a crashed roll is removed; drop_before deletes a prefix, never the active segment. CRC-32C in-house (check value 0xE3069283), no new dependency. 12 unit tests, incl. the zero-gap sector-reorder ghost (review finding). Standalone: T2 wires it into ReplicaState." |
| 0078-T2 | ✅ done | [#660](https://github.com/mbilling/fss-mqtt-broker/issues/660) | 2026-09-28 | "PR #665. One commit path (drive_plan) feeds a redb sink or a log sink, so the engines cannot drift; log records mirror the redb rows (Truncate carries up_to AND low_water). A differential test drives the same changes through every apply path on both backends (1 and 4 shards) and requires identical state live and after reopen — mutation-checked. One-way import from redb (staged, renamed into place; redb files kept as *.imported; an interrupted import is redone); redb refuses a log-format data dir. MQTTD_REPLICA_STORE wired in main.rs (default redb); store_watch counts the log dir; the restore guard treats it as store files. Default stays redb until T4. Review fix: the store counts as committed once shard 0 carries its format stamp, not once its directory exists (an unstamped shard 0 left by a crash is a fresh store; regression test, mutation-checked)." |
| 0078-T3 | ✅ done | [#661](https://github.com/mbilling/fss-mqtt-broker/issues/661) | 2026-09-28 | "PR #667. LogShard tracks where each live entry's record sits and per-segment live counts (decoded from the records it just wrote — the replay's own decoder); drops a dead PREFIX of segments; restates format, fences, caught-up sets and low-waters (a new LowWater record that deletes nothing) at every segment head; above 2x live bytes copies the oldest segment's live entries forward a bounded step per batch (1/4 segment, max 1 MiB) under the state lock. The import writes through the same path, so it restates heads too. Review fixes: a failed compaction append puts back the entries it took (no permanent pin); an entry tracked as live but absent from the state is untracked as dead; one call examines at most 4,096 queued entries; compaction starts with one non-active segment, not two. Tests: bounded growth when consumers keep up, a slow consumer compacted forward (not pinning the log), metadata outliving its segment — each equal to the redb reference after reopen; the three review fixes, each mutation-checked." |
| 0078-T4 | ⬜ planned | [#662](https://github.com/mbilling/fss-mqtt-broker/issues/662) | — | "First log-store calibration 2026-09-28: WRITER-BOUND (musl allocator) and failed on false queue-overflow drops (the truncate flusher). Re-run as a redb/log A/B on one provisioning after the fixes; the flip needs every criterion in ADR 0078 §6 (criterion 1 amended 2026-09-28). AUDIT 2026-10-01 (recorded from an issue audit; status unchanged): The redb/log A/B ran 2026-09-29 on one provisioning (candidate 512ec41, 3 x CCX23 + 8 x CCX33; results in issue #662, no bench/scale card yet): log store GREEN to 12 sites / 24k msg/s per node at p99 <= 100 ms vs redb 6 sites / 12k per node; writer 0.010 vs 0.021 ms/op; no loss on either. Criterion 1 NOT met (both WRITER-BOUND, log writer up to 90% busy with the disk at most 36% utilised); criterion 3 met in substance but uncertified (the log arm's in-arm control aborted on a 5.2 ms clock bound); criterion 4 met (local suites); criterion 5 (recovery per GB) open. Remaining before the flip: a certifying log-arm re-run with its control, criterion 1 (cut per-op work or amend), criterion 5, and a published card. EVIDENCE 2026-10-22 (status unchanged): criterion 1 met on the 2026-10-21 run (bench/scale/durable-knees-2026-10-21.md): the log-store arms at 10 and 3 nodes read DISK-BOUND, not WRITER-BOUND (one flush up to 113% / 74% of a commit, disks at most 42% / 34% utilised). Criterion 2 not met as written: at the knee the brokers' durable appends are even (38.6k-41.1k/s at 3 nodes) across barrier floors 2.9x apart (996-2,906/s), because placement spreads the load; an amendment is proposed (no broker WRITER-BOUND on the knee rung, the knee not set by the slowest disk). Criterion 3 met and certified (27k per node at 10 nodes, 30k at 3, GREEN). Criterion 4: durable_sessions 13/13, inflight_durability 4/4, false_dead_delivery 12/12, cluster_stress 16/16, cluster_proc 8/8 with MQTTD_REPLICA_STORE=log and MQTTD_DURABLE_WRITE_ELISION_MS=50 (after #1090); the torn-tail unit tests are in segment_log.rs and replica_log.rs. Criterion 5 measured: replay at open (replica_log::tests::replay_time_at_open_per_gb, release, live appends with nothing truncated, one shard, 64 MiB segments, a Mac SSD): 1,343 MB in 7.4 s (5,646 ms per GB), 2,623 MB in 16.5 s (6,441 ms per GB), 650-725k records/s. THE FLIP (1.3.0 defaults PR, decided 2026-10-23, option A): unset MQTTD_REPLICA_STORE, a fresh data dir gets the segment log and a data dir that already holds redb keeps it (StoreBackend::for_data_dir), so an upgrade from 1.2 changes nothing on disk and rolling back stays possible; MQTTD_REPLICA_STORE=log migrates a node, once. Criterion 2 dropped (#1094); the default rests on criteria 1, 3, 4 and 5, all met." |
<!-- /status-table:0078 -->

## Plan

1. **T1 — the log itself**, standalone, with crash tests. Nothing in the broker
   uses it yet, so it can land and be reviewed on its own.
2. **T2 — ReplicaState on the log**, behind `MQTTD_REPLICA_STORE`, default
   `redb`; the ReplicaState suite runs on both backends.
3. **T3 — space reclamation**, so a long run holds segments proportional to its
   live backlog.
4. **T4 — the hardware evidence** (ADR 0078 §6) and, only then, the default flip.

## Changelog

- 2026-09-28 — ADR accepted (PR #658 merged). Delivery tasks T1–T4 opened as
  issues #659–#662; T1 started.
- 2026-09-28 — T1 in review (PR #663): the segment log module, standalone,
  with torn-tail, ghost-record (bad-CRC and zero-gap), corruption,
  crashed-roll and prefix-drop tests.
- 2026-09-28 — T1 done: PR #663 merged, issue #659 closed.
- 2026-09-28 — T2 in review: ReplicaState on the segment log behind
  `MQTTD_REPLICA_STORE`, with the redb import.
- 2026-09-28 — T2 done: PR #665 merged, issue #660 closed.
- 2026-09-28 — T3 done: PR #667 merged, issue #661 closed. T4 (the hardware
  evidence and the default flip) is next; it needs a paid calibration run.
- 2026-09-28 — T4's first paid calibration (log store, 3 × CCX23): the GREEN
  knee rose from 2k–6k to 6k–12k msg/s per node, but the 6- and 9-site rungs
  failed on `queue-overflow` drops that were the truncate flusher starving
  sessions (every message was delivered exactly once), and the writer's
  per-op cost was musl's allocator under contention. §6 criterion 1 amended:
  DISK-BOUND cannot hold at saturation under group commit; the verdict is now
  DISK-BOUND / WRITER-BOUND / NOT STORE-BOUND.
- 2026-12-30 — A step of the log's file work that fails while the broker runs
  (ADR 0078 §3, the paragraph added today). Found by the review before pull request
  1286 was merged, which named one case: a roll that fails on a full disk leaves its
  segment's file behind. Three readers then mapped every failing step of the write
  path, the callers and the open, each checked by a second: the same class had four
  more members, all in 1.3.0. Mended in the segment log: a roll builds its segment
  under the spare's name with its head and names it last; a refused batch is zeroed
  out before the next write; a failed flush of the directory closes the log to writes;
  a dropped prefix is forgotten file by file; a small segment where a whole one has
  no room; an open flushes what it read. In the replica log: a batch is checked before
  a segment is begun for it, a segment that holds only its head is not rolled from,
  and an opened store tells the log how long its head is, so that the segment prepared
  ahead has room for it. Tests fail each step by a hook that exists in test builds
  only; one of them fails every step of a script once and opens the result by this
  tree's rules and by 1.3.0's. Each part was taken out once and a test failed.
  Reviewed by three readers, each checked by a second: no finding against what is
  written to the disk; the review's points on what an operator sees, on a disk that
  stays almost full and on five tests that showed less than they said are taken. Not
  done, and listed in the ADR: the repair of directories an older build left damaged,
  the open's read through the page cache, a count of refused batches, the fence raise
  across shards, the stamp that is not tried again, the first start's shard window.
  Not done either: the compaction's trigger still counts heads as dead bytes
  (delivery record of ADR 0094, 2026-12-30).
- 2026-12-30 — From the review of pull request 1293: on a disk without room for
  a whole segment the log asked for one again at the next roll, ahead and at the
  roll, and each attempt filled the disk for a moment before the small segment
  was made. The log now remembers that the disk had no room and makes small
  segments until it has dropped one. The first segment's making moved into a
  function of its own. Not taken: an assertion that a segment before the last
  has a zero tail, since a directory an older build left can have one and opens;
  a count or a health flag for a store that is closed, which is with the gauges
  of ADR 0094's task T10.
- 2026-12-31 — Three small points of the last review of pull request 1293,
  which was merged with them open. A disk that fills under the segment being
  prepared in the background is remembered as one that fills at the roll: the
  roll makes a small segment at once and does not try a whole one on the write
  path first. A test makes the background thread's disk full. A batch that
  could not be cleared from its segment is logged once at error level, with
  what stops and what to look at, where it was a warning; the refusals after it
  are the caller's to log. And the ADR says how the size grows after a drop.
