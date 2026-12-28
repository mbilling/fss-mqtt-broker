//! The takeover of a key under agreed replica sets (ADR 0094 D4): fence, then read
//! the earlier sets, and serve nothing that could not be read.
//!
//! In this order, for a key's first touch at the group's present epoch:
//!
//! 1. Once for the group's log: what the logs it replaced still have under way gets
//!    its wait ([`ClusterLog::quiesce`]). A fence would make every copy refuse it.
//! 2. Once: this node's own copy is fenced at the epoch, through its own writer, and
//!    what its fence was before that is kept. No frame at the epoch leaves this node
//!    before the copy has answered. The fence from before is read only from a copy
//!    that has its fences from the lease state (ADR 0094 D5): one that lost its rows
//!    says nothing by it, and the touch is refused until the copy has them.
//! 3. What has to be read is worked out ([`agreed::required`]): every entry of the
//!    chain, and this node's own epoch if its copy was fenced there already.
//! 4. The members of those entries are sent the fence, unless this node's own copy
//!    reads every entry by itself. A member is read only after it answered the fence:
//!    a copy does not order a read against its writes, the reader does.
//! 5. A witness is chosen for every entry ([`agreed::chosen`]) from the members that
//!    took the fence, were read after it, and vouch for their copy. If an entry has
//!    none, the key is refused: `NoQuorum`, with nothing written for it.
//! 6. The witnesses' copies are merged, and no other copy. The caller re-commits the
//!    result, numbered above every tag of this epoch on any copy that was read: an
//!    earlier try may have merged other copies.
//!
//! A refusal writes nothing for the key. It does leave the fences: this node's own
//! copy and every member that answered are fenced at the epoch, so an old holder that
//! needs one of them is stopped as well until the key can be read. That is the price
//! of fencing before reading, which is what keeps the old holder from acknowledging
//! after it was read.
//!
//! That a holder's copy alone reads its epoch rests on the write rule of a log over
//! an agreed set ([`ClusterLog::with_holder_copy`]): every write that epoch counted
//! is on the holder's copy, and no other copy holds an attempt the holder's does not.
//!
//! The fence is a truncation up to 0 on the group's floor key at the new epoch: the
//! write issue 168 added for an empty recovered log. It needs no message of its own,
//! raises the copy's fence for the group, changes no data, and is answered after the
//! copy has it on disk, behind every write queued before it.
//!
//! [`ClusterLog::quiesce`]: crate::cluster_log::ClusterLog::quiesce
//! [`ClusterLog::with_holder_copy`]: crate::cluster_log::ClusterLog::with_holder_copy

use super::agreed::{self, Kind, ReadEntry};
use super::{
    floor_key, highest_tag, lock_or_recover, AgreedGrant, GroupEntry, GroupRoutedLog, LeaseSource,
    RecoveryRefusal, REPLACED_LOG_SETTLES,
};
use crate::cluster_log::{
    merge_replica_logs_tagged, EpochEntry, ReplOp, ReplicaRead, ReplicaTransport,
};
use crate::lease::Epoch;
use crate::lease_raft::GroupId;
use crate::NodeId;
use mqtt_storage::repl::ReplError;
use mqtt_storage::Offset;
use std::collections::{BTreeMap, BTreeSet};

/// What a group's log remembers of its fence round, for every key it takes over.
#[derive(Default)]
pub(super) struct Round {
    /// The logs this one replaced have had their wait.
    quiesced: bool,
    /// This node's own copy's fence for the group as it was before this log fenced
    /// it, read from a copy that had its fences from the lease state. Kept for the
    /// log's life, also over a touch that was refused: once this log has fenced the
    /// copy, the fence no longer says what an earlier life took.
    own_before: Option<Epoch>,
    /// This node's own copy has taken the fence at this log's epoch.
    own_fenced: bool,
    /// The members that answered the fence with yes.
    fenced: BTreeSet<NodeId>,
    /// The members whose answer is still out.
    asked: BTreeSet<NodeId>,
    /// Their deliveries. They go on when a touch stops waiting for them, and the
    /// next touch takes their answers.
    asking: tokio::task::JoinSet<(NodeId, bool)>,
}

impl Round {
    /// Take the answers that are in.
    fn collect(&mut self) {
        while let Some(done) = self.asking.try_join_next() {
            self.note(done);
        }
    }

    fn note(&mut self, done: Result<(NodeId, bool), tokio::task::JoinError>) {
        if let Ok((node, took)) = done {
            self.asked.remove(&node);
            if took {
                self.fenced.insert(node);
            }
        }
        // A delivery that did not come back as an answer leaves nobody waited for
        // once none is out.
        if self.asking.is_empty() {
            self.asked.clear();
        }
    }
}

/// What a recovery hands back: the entries, the truncation mark, and the highest tag
/// any read held.
pub(super) type Recovered = (Vec<EpochEntry>, Offset, Option<(Epoch, u64)>);

impl<S: LeaseSource, T: ReplicaTransport + Clone + 'static> GroupRoutedLog<S, T> {
    /// Steps 1 and 2: the replaced logs' wait, and the fence on this node's own copy.
    /// What the copy's fence was before.
    async fn begin_round(
        &self,
        key: &str,
        group: GroupId,
        entry: &GroupEntry<T>,
    ) -> Result<Epoch, ReplError> {
        let mut round = entry.round.lock().await;
        if !round.quiesced {
            let replaced = lock_or_recover(&entry.replaced).clone();
            for old in &replaced {
                old.quiesce(REPLACED_LOG_SETTLES).await;
            }
            round.quiesced = true;
        }
        let own_before = if let Some(found) = round.own_before {
            found
        } else {
            // Only a copy that has its fences from the lease state says what an
            // earlier life of this node took (ADR 0094 D5). One that has not is new
            // or lost its rows: its fence reads 0 now, and the fill may put it at
            // this very epoch. Checked under the lock the fence is read under, and
            // nothing is kept of a copy that fails it.
            let found = {
                let copy = lock_or_recover(&self.local_replicas);
                copy.filled().then(|| copy.fence_for_key(floor_key(group)))
            };
            let Some(found) = found else {
                return Err(self.refuse(
                    key,
                    RecoveryRefusal::OwnCopyRefused,
                    "this node's own copy has not been given its fences from the lease state yet",
                ));
            };
            round.own_before = Some(found);
            found
        };
        if !round.own_fenced {
            if !entry.log.fence_own_copy(floor_key(group)).await {
                return Err(self.refuse(
                    key,
                    RecoveryRefusal::OwnCopyRefused,
                    "this node's own copy did not take the fence at the group's epoch",
                ));
            }
            round.own_fenced = true;
        }
        Ok(own_before)
    }

    /// Step 4: send the fence to every one of `targets` that has not taken it and is
    /// not being asked, and wait until the members that took it are `enough` or every
    /// answer is in. The members that have taken it, and whether answers are still out.
    async fn fence_members(
        &self,
        group: GroupId,
        entry: &GroupEntry<T>,
        targets: &BTreeSet<NodeId>,
        enough: impl Fn(&BTreeSet<NodeId>) -> bool,
    ) -> (BTreeSet<NodeId>, bool) {
        let mut round = entry.round.lock().await;
        round.collect();
        let epoch = entry.log.epoch();
        let fence = ReplOp::Truncate {
            key: floor_key(group).to_string(),
            up_to: 0,
        };
        for node in targets {
            if round.fenced.contains(node) || !round.asked.insert(node.clone()) {
                continue;
            }
            let (transport, node, fence) = (self.transport.clone(), node.clone(), fence.clone());
            round.asking.spawn(async move {
                let took = transport.deliver(&node, epoch, &fence).await;
                (node, took)
            });
        }
        while !enough(&round.fenced) {
            let Some(done) = round.asking.join_next().await else {
                break;
            };
            round.note(done);
        }
        (round.fenced.clone(), !round.asking.is_empty())
    }

    /// Wait for every answer to the fence that is still out, and ask nobody anew: a
    /// member that has just said no, or said nothing, is asked again by the next
    /// touch, not by this one. The members that have taken the fence.
    async fn fences_still_out(&self, entry: &GroupEntry<T>) -> BTreeSet<NodeId> {
        let mut round = entry.round.lock().await;
        while let Some(done) = round.asking.join_next().await {
            round.note(done);
        }
        round.fenced.clone()
    }

    /// Read `key` from each of `nodes` at once; the reads that came back.
    async fn read_members(&self, key: &str, nodes: &[NodeId]) -> BTreeMap<NodeId, ReplicaRead> {
        let mut reading = tokio::task::JoinSet::new();
        for node in nodes {
            let (transport, node, key) = (self.transport.clone(), node.clone(), key.to_string());
            reading.spawn(async move {
                let read = transport.read_replica(&node, &key).await;
                (node, read)
            });
        }
        let mut reads = BTreeMap::new();
        while let Some(done) = reading.join_next().await {
            if let Ok((node, Some(read))) = done {
                reads.insert(node, read);
            }
        }
        reads
    }

    /// Recover `key` at the group's present epoch from the sets the lease state names
    /// (the module docs give the order).
    ///
    /// # Errors
    /// [`ReplError::NoQuorum`] when this node's own copy refuses the fence, or an
    /// entry that has to be read has no witness among the members that answer.
    pub(super) async fn take_over_key(
        &self,
        key: &str,
        group: GroupId,
        entry: &GroupEntry<T>,
        agreed: &AgreedGrant,
    ) -> Result<Recovered, ReplError> {
        let own_before = self.begin_round(key, group, entry).await?;
        let required = agreed::required(agreed, entry.log.epoch(), own_before);
        if required.is_empty() {
            // Nothing to read: the group's first lease, or a chain that is sealed,
            // which says every key of the earlier epochs is carried or let go. And
            // this node did not hold the group at this epoch in an earlier life.
            return Ok((Vec::new(), 0, None));
        }

        // This node's own copy. It was fenced in `begin_round`, so it is read after
        // its fence like any other.
        let (own, stamped) = self.read_own_copy(key, group);
        let own_gap_free = own.complete;
        let mut reads = BTreeMap::from([(self.local.clone(), own)]);

        // Whether `node` counts for `entry`, given who took the fence and what was
        // read: it took the fence, was read after it, and vouches for its copy.
        let local = &self.local;
        // This node's own copy vouches when it is stamped caught up for the group. For
        // the entry from before the arming its copy is one vote among the others, so
        // it has to be gap-free too, as today's rule asks.
        let own_counts =
            |entry: &ReadEntry| stamped && (entry.kind != Kind::Legacy || own_gap_free);
        let counts = |entry: &ReadEntry,
                      fenced: &BTreeSet<NodeId>,
                      reads: &BTreeMap<NodeId, ReplicaRead>,
                      node: &NodeId| {
            if node == local {
                own_counts(entry)
            } else {
                fenced.contains(node) && reads.get(node).is_some_and(|read| read.complete)
            }
        };
        let witnesses = |fenced: &BTreeSet<NodeId>, reads: &BTreeMap<NodeId, ReplicaRead>| {
            let chosen = |entry: &ReadEntry| {
                let counts = |node: &NodeId| counts(entry, fenced, reads, node);
                agreed::chosen(entry, local, &agreed.set, counts).ok_or_else(|| {
                    // The members of the entry that do not count, for the refusal.
                    let missing: Vec<&str> = (entry.set.iter().flatten())
                        .filter(|node| !counts(node))
                        .map(|node| node.0.as_str())
                        .collect();
                    (entry.epoch, entry.kind, missing.join(", "))
                })
            };
            required.iter().map(chosen).collect::<Result<Vec<_>, _>>()
        };

        let nobody = BTreeSet::new();
        let mut chosen = witnesses(&nobody, &reads);
        if chosen.is_err() {
            let targets: BTreeSet<NodeId> = required
                .iter()
                .flat_map(|entry| entry.set.iter().flatten())
                .filter(|node| *node != local)
                .cloned()
                .collect();
            // Enough fences are in when every entry could be read if the members that
            // took one all vouched.
            let could_read = |fenced: &BTreeSet<NodeId>| {
                required.iter().all(|entry| {
                    agreed::readable(entry, |node| {
                        if node == local {
                            own_counts(entry)
                        } else {
                            fenced.contains(node)
                        }
                    })
                })
            };
            let (mut fenced, mut out) = self
                .fence_members(group, entry, &targets, &could_read)
                .await;
            loop {
                let unread: Vec<NodeId> = fenced
                    .iter()
                    .filter(|node| !reads.contains_key(*node))
                    .cloned()
                    .collect();
                let more = self.read_members(key, &unread).await;
                reads.extend(more);
                chosen = witnesses(&fenced, &reads);
                // The members that answered first did not all vouch, and others have
                // not answered yet: their answers may still make a witness.
                if chosen.is_ok() || !out {
                    break;
                }
                fenced = self.fences_still_out(entry).await;
                out = false;
            }
        }
        let chosen = match chosen {
            Ok(chosen) => chosen,
            Err((epoch, kind, missing)) => {
                let (why, what) = match kind {
                    Kind::Own => (
                        RecoveryRefusal::OwnEpochUnread,
                        "this node's own earlier life at the epoch",
                    ),
                    Kind::Agreed | Kind::Legacy => (
                        RecoveryRefusal::ChainUnread,
                        "an earlier epoch of the group",
                    ),
                };
                let detail = format!(
                    "epoch {epoch}, {what}, has not been read from enough of its set; \
                     members that do not count: {missing}"
                );
                return Err(self.refuse(key, why, &detail));
            }
        };

        Ok(merge_witnesses(reads, &chosen))
    }

    /// This node's own copy of `key` as a read, and whether the copy carries a
    /// caught-up stamp for the group: whether it vouches.
    fn read_own_copy(&self, key: &str, group: GroupId) -> (ReplicaRead, bool) {
        let copy = lock_or_recover(&self.local_replicas);
        let read = ReplicaRead {
            watermark: copy.watermark(key),
            complete: copy.complete(key),
            entries: copy.epoch_entries(key),
        };
        let stamped = copy.caught_up_set(group).is_some_and(|set| !set.is_empty());
        (read, stamped)
    }
}

/// Step 6: the merge over the witnesses' copies alone, with the highest truncation
/// mark among them; and the highest tag over everything that was read, so that this
/// epoch's tags go on above every one a copy holds.
fn merge_witnesses(reads: BTreeMap<NodeId, ReplicaRead>, chosen: &[Vec<NodeId>]) -> Recovered {
    let read: Vec<ReplicaRead> = reads.values().cloned().collect();
    let reads_high = highest_tag(&read);
    let picked: BTreeSet<&NodeId> = chosen.iter().flatten().collect();
    let merged: Vec<ReplicaRead> = reads
        .into_iter()
        .filter(|(node, _)| picked.contains(node))
        .map(|(_, read)| read)
        .collect();
    let floor = merged.iter().map(|read| read.watermark).max().unwrap_or(0);
    (merge_replica_logs_tagged(&merged), floor, reads_high)
}
