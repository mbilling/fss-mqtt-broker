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
//!    chain, and this node's own epoch if its copy was fenced there already. The
//!    chain is left out where this node's own copy holds the record of the group's
//!    carry at the epoch and the key on it is whole (`carried`).
//! 4. The members of those entries are sent the fence, unless this node's own copy
//!    reads every entry by itself. A member is read only after it answered the fence:
//!    a copy does not order a read against its writes, the reader does.
//! 5. A witness is chosen for every entry ([`agreed::chosen`]) from the members that
//!    took the fence, were read after it, and vouch for their copy. If an entry has
//!    none, the key is refused: `NoQuorum`, with nothing written for it. The entry
//!    from before the arming has a second way: when those that vouch are no majority
//!    of its set, every member is a witness, once all of them took the fence and were
//!    read and at least one vouches.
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
//! How it waits. No lock is held while a member's answer is out: the answers are
//! kept with the group's log, and every touch of the group waits on the same ones.
//! A wait ends as soon as its outcome is decided, either way: when the members that
//! answered can be read from, and when those still out could no longer make up what
//! is missing. A member whose link is up and that does not take the fence, because it
//! refuses it or because it does not answer, is not asked again for a moment, and the
//! touches in between that need it are refused at once: a member that does not answer
//! costs one touch one wait, and one that refuses is sent one frame a moment and not
//! one a touch. The moment is a second for a member that was slow to say no
//! ([`FENCE_RETRY`]), and the lease group's heartbeat for one that refused at once
//! ([`REFUSED_RETRY`]): a member whose lease state was a moment behind takes the fence
//! one heartbeat later. One with no link says so at once, and is asked again by the
//! next touch. A touch that holds a member's read keeps it when
//! another key's touch has to fence the member again, and waits for that fence like
//! for any answer that can still decide it.
//!
//! [`ClusterLog::quiesce`]: crate::cluster_log::ClusterLog::quiesce
//! [`ClusterLog::with_holder_copy`]: crate::cluster_log::ClusterLog::with_holder_copy

use super::agreed::{self, Answer, Kind, ReadEntry};
use super::{
    floor_key, highest_tag, lock_or_recover, AgreedGrant, GroupEntry, GroupRoutedLog, LeaseSource,
    NotServed, RecoveryRefusal, REPLACED_LOG_SETTLES,
};
use crate::cluster_log::{
    merge_replica_logs_tagged, CopyFacts, EpochEntry, ReplOp, ReplicaRead, ReplicaTransport,
};
use crate::custody;
use crate::lease::Epoch;
use crate::lease_raft::GroupId;
use crate::NodeId;
use mqtt_storage::Offset;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// A member that took this long to say no to the fence, or to fail a read, has a
/// link that is up and does not answer: the transport gave it up.
const FENCE_SLOW: Duration = Duration::from_secs(1);
/// A member that took [`FENCE_SLOW`] to say no to the fence over a link that is up,
/// or to give no read, is not asked again for this long.
pub(super) const FENCE_RETRY: Duration = Duration::from_secs(1);
/// A member that said no to the fence sooner than [`FENCE_SLOW`], over a link that is
/// up, is asked again after this long: the lease group's heartbeat. It refused,
/// having taken a later epoch, or standing behind its barrier, or because its lease
/// state has not reached the epoch yet. The answer is one bit, so the asker cannot
/// tell which: the last of them is over a heartbeat later, and the others are asked
/// twice a second for it.
pub(super) const REFUSED_RETRY: Duration = Duration::from_millis(crate::lease_group::HEARTBEAT_MS);

/// What a group's log remembers of its fence round, for every key it takes over.
#[derive(Default)]
pub(super) struct Round {
    /// The steps taken once. The lock is held across the replaced logs' wait and the
    /// own copy's fence, and across no member's answer.
    begun: tokio::sync::Mutex<Begun>,
    /// What the members answered: shared with the deliveries.
    members: Arc<Members>,
    /// The deliveries. They go on when a touch stops waiting, and end with the log.
    asking: Mutex<tokio::task::JoinSet<()>>,
}

#[derive(Default)]
struct Begun {
    /// The logs this one replaced have had their wait.
    quiesced: bool,
    /// This node's own copy's fence for the group as it was before this log fenced
    /// it, read from a copy that had its fences from the lease state. Kept for the
    /// log's life, also over a touch that was refused: once this log has fenced the
    /// copy, the fence no longer says what an earlier life took.
    own_before: Option<Epoch>,
    /// This node's own copy has taken the fence at this log's epoch.
    own_fenced: bool,
}

#[derive(Default)]
struct Members {
    answers: Mutex<Answers>,
    /// Woken at every answer.
    answered: tokio::sync::Notify,
}

#[derive(Default)]
struct Answers {
    /// The members that answered the fence with yes.
    fenced: BTreeSet<NodeId>,
    /// The members whose answer is out.
    out: BTreeSet<NodeId>,
    /// The members that did not take the fence over a link that is up, or were slow
    /// to give no read ([`FENCE_SLOW`]), each with the instant until which it is left
    /// alone.
    slow: BTreeMap<NodeId, Instant>,
    /// The members found on a link that cannot carry the read with a copy's facts.
    /// Such a member is fenced and not read. It is fenced once more when its link
    /// carries the read: the fence it took may be from another life of it, on a
    /// build that does not refill a lost store's fences before it takes writes.
    old_link: BTreeSet<NodeId>,
}

impl Members {
    /// A member's answer to the fence, which came `after` it was sent. A no over a
    /// link that is up (`linked`) is a member that refuses, having taken a later epoch
    /// or standing behind its barrier, or one that does not answer: the next touch
    /// would hear the same, so it is left alone for a moment, a shorter one when it
    /// said no at once ([`REFUSED_RETRY`]). A no over no link is asked again by the
    /// next touch, which finds the link back as soon as it is.
    fn answer(&self, node: NodeId, took: bool, linked: bool, after: Duration) {
        let mut answers = lock_or_recover(&self.answers);
        answers.out.remove(&node);
        if took {
            answers.fenced.insert(node);
        } else if linked {
            let pause = if after < FENCE_SLOW {
                REFUSED_RETRY
            } else {
                FENCE_RETRY
            };
            answers.slow.insert(node, Instant::now() + pause);
        }
        drop(answers);
        self.answered.notify_waiters();
    }

    /// Which of `targets` cannot be asked for a read with a copy's facts over their
    /// links as they stand. One that could not at an earlier touch and can now is
    /// taken off the fenced members, so that it is fenced again before it is read.
    fn on_old_links(
        &self,
        targets: &BTreeSet<NodeId>,
        reads_facts: impl Fn(&NodeId) -> bool,
    ) -> BTreeSet<NodeId> {
        // The transport is asked before the answers are locked: it has locks of its
        // own, and nothing here should depend on it never calling back.
        let cannot: BTreeSet<NodeId> = (targets.iter())
            .filter(|node| !reads_facts(node))
            .cloned()
            .collect();
        let mut answers = lock_or_recover(&self.answers);
        for node in targets {
            if cannot.contains(node) {
                answers.old_link.insert(node.clone());
            } else if answers.old_link.remove(node) {
                answers.fenced.remove(node);
            }
        }
        cannot
    }

    /// A fenced member gave no read, after `after`. It is fenced again before it is
    /// read again: whatever stopped the read may have been the member starting anew.
    fn gave_no_read(&self, node: &NodeId, after: Duration) {
        let mut answers = lock_or_recover(&self.answers);
        answers.fenced.remove(node);
        if after >= FENCE_SLOW {
            answers
                .slow
                .insert(node.clone(), Instant::now() + FENCE_RETRY);
        }
    }
}

/// A delivery of the fence that has not reported yet. If its task ends without
/// reporting, because the delivery panicked or the task was stopped, it reports a no
/// as over no link: a member left as "being asked" would be asked by nobody again,
/// and waited for by every touch that needs it.
struct Asking {
    members: Arc<Members>,
    node: Option<NodeId>,
    /// When the fence was sent.
    sent: Instant,
}

impl Asking {
    fn answer(&mut self, took: bool, linked: bool) {
        if let Some(node) = self.node.take() {
            let after = self.sent.elapsed();
            self.members.answer(node, took, linked, after);
        }
    }
}

impl Drop for Asking {
    fn drop(&mut self) {
        self.answer(false, false);
    }
}

impl Round {
    /// Send `fence` to every one of `targets` that has not taken it, is not being
    /// asked, and was not left alone a moment ago.
    ///
    /// A target whose link cannot carry the read with a copy's facts is sent the
    /// fence like any other, once: its old holder is stopped there too. It is asked
    /// for no read ([`read_members`](GroupRoutedLog::read_members)), so it stays
    /// fenced. The first touch after its link carries the read fences it once more
    /// and then reads it ([`Members::on_old_links`]).
    fn ask<T: ReplicaTransport + Clone + 'static>(
        &self,
        transport: &T,
        epoch: Epoch,
        fence: &ReplOp,
        targets: &BTreeSet<NodeId>,
    ) {
        let mut asking = lock_or_recover(&self.asking);
        while let Some(ended) = asking.try_join_next() {
            match ended {
                Ok(()) => {}
                // Its guard has reported a no for it.
                Err(e) if e.is_panic() => {
                    tracing::warn!(error = %e, "a delivery of the fence panicked");
                }
                Err(e) => tracing::debug!(error = %e, "a delivery of the fence was stopped"),
            }
        }
        let mut answers = lock_or_recover(&self.members.answers);
        let now = Instant::now();
        answers.slow.retain(|_, until| now < *until);
        for node in targets {
            let skip = answers.fenced.contains(node) || answers.slow.contains_key(node);
            if skip || !answers.out.insert(node.clone()) {
                continue;
            }
            let mut asked = Asking {
                members: self.members.clone(),
                node: Some(node.clone()),
                sent: now,
            };
            let (transport, node, fence) = (transport.clone(), node.clone(), fence.clone());
            asking.spawn(async move {
                let took = transport.deliver(&node, epoch, &fence).await;
                asked.answer(took, took || transport.linked(&node));
            });
        }
    }

    /// Wait until `done` says so of the members' answers. It is asked now and after
    /// every answer.
    async fn until<R>(&self, mut done: impl FnMut(&Answers) -> Option<R>) -> R {
        loop {
            let answered = self.members.answered.notified();
            tokio::pin!(answered);
            answered.as_mut().enable();
            let found = done(&lock_or_recover(&self.members.answers));
            if let Some(found) = found {
                return found;
            }
            answered.await;
        }
    }
}

/// What a recovery hands back: the entries, the truncation mark, and the highest tag
/// any read held.
pub(super) type Recovered = (Vec<EpochEntry>, Offset, Option<(Epoch, u64)>);

/// An entry that has no witness: its epoch, its kind, and its members that do not
/// count.
type Unread = (Epoch, Kind, String);

/// What one touch knows while it reads the entries of its chain.
struct Reading<'a> {
    local: &'a NodeId,
    /// The present set, which says whom to prefer among the members that count.
    present: &'a [NodeId],
    required: &'a [ReadEntry],
    /// The copies read, this node's own among them.
    reads: BTreeMap<NodeId, ReplicaRead>,
    /// What each copy read is ([`CopyFacts`]), as it said with its read.
    facts: BTreeMap<NodeId, CopyFacts>,
    /// The fenced members that gave no read in this touch. It reads a member once,
    /// also when another key's touch has the member fenced again meanwhile.
    silent: BTreeSet<NodeId>,
    /// The keys of the group that the copies listed, where the copies were asked for
    /// a listing in place of a key ([`Ask::Group`]).
    listed: BTreeSet<String>,
}

/// What the members of the entries are asked for once they took the fence.
#[derive(Clone, Copy)]
enum Ask<'a> {
    /// One key, with what the copy is: a key's touch.
    Key(&'a str),
    /// The keys the copy holds of the group, with what the copy is: the carry. A
    /// listing counts as a read of a copy without a hole; whether a key has one is
    /// for that key's touch to judge.
    Group,
}

/// What a group's carry has to do, by what its lease and this node's own copy say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Work {
    /// Nothing: no earlier set is left to read, or the caller says the record is
    /// written, and this node's own copy reads everything that has to be read.
    /// (`carry_group` answers a recorded group before it lists.)
    Nothing,
    /// This node's own copy does not read what has to be read, with no earlier set
    /// left to carry or the record written: a store that was lost. Its keys are
    /// taken over again, and no record is written.
    Refill,
    /// The group's chain holds an earlier set and no record of this epoch says it
    /// was carried.
    Carry,
}

/// A group's keys as its copies list them, for the carry
/// ([`GroupRoutedLog::list_for_carry`]).
#[derive(Debug)]
pub(super) struct Listed {
    /// What there is to do.
    pub(super) work: Work,
    /// Every key this node's own copy holds of the group, and every key a listing
    /// that arrived whole named, from a copy that counts or not. It says which keys
    /// there are, not that any copy holds one whole: that is each key's own touch's
    /// to find.
    pub(super) keys: BTreeSet<String>,
}

impl Reading<'_> {
    /// Whether the copy of `node`, as read, vouches for `entry`: one rule for this
    /// node's own copy and for a member's, by what the copy is.
    ///
    /// For an agreed entry, and for the holder's own epoch, the store is filled and
    /// the copy stands from before the entry's epoch: it took what that epoch sent
    /// it. A hole in the key does not count against it there; what an epoch
    /// acknowledged lies on its witnesses between them. For the entry from before
    /// the arming, whose copies were only counted: a caught-up stamp that covers the
    /// entry's set, a copy that stands from before the first agreed epoch, and the
    /// key gap-free, as today's rule asks.
    fn vouches(&self, entry: &ReadEntry, node: &NodeId) -> bool {
        let (Some(read), Some(facts)) = (self.reads.get(node), self.facts.get(node)) else {
            return false;
        };
        match entry.kind {
            Kind::Agreed | Kind::Own => custody::vouches_for(facts, entry.below),
            Kind::Legacy => custody::vouches_legacy(facts, &entry.set, entry.below, read.complete),
        }
    }

    /// Whether `node` counts for `entry`: it is this node, whose copy was fenced when
    /// the round began, or it took the fence and was read after it; and its copy
    /// vouches.
    fn counts(&self, entry: &ReadEntry, fenced: &BTreeSet<NodeId>, node: &NodeId) -> bool {
        (node == self.local || fenced.contains(node)) && self.vouches(entry, node)
    }

    /// Whether every entry could be read if each member that has not been read yet
    /// vouched: one that took the fence, or one whose answer is `pending`. A member
    /// that was read and vouches counts as well while its answer is `pending`:
    /// another key's touch found it without a read and is fencing it again. For the
    /// entry from before the arming, which can ask every member to have answered, a
    /// member that was read is an answer in the same way, whether it vouches or not.
    ///
    /// The read such a touch holds is from before the renewed fence, and stands. The
    /// member took the first fence before it was read, and a copy has a fence on disk
    /// before it answers for it, so a restart with its store does not lower it. A
    /// member back without its store takes no write before its fences are filled from
    /// a lease state that is current (ADR 0094 D5), and that state names this epoch:
    /// it was committed before the first fence was sent. So no write of an earlier
    /// epoch reaches the member between the read and the second fence.
    fn readable_with(&self, fenced: &BTreeSet<NodeId>, pending: &BTreeSet<NodeId>) -> bool {
        // A member that was read, or can still be: fenced, or its answer is out.
        let live = |node: &NodeId| {
            (fenced.contains(node) || pending.contains(node))
                && (self.reads.contains_key(node) || !self.silent.contains(node))
        };
        let may_count = |entry: &ReadEntry, node: &NodeId| {
            if node == self.local {
                self.vouches(entry, node)
            } else if self.reads.contains_key(node) {
                self.vouches(entry, node) && live(node)
            } else {
                live(node)
            }
        };
        // What a member's answer is, or would be at best: one that was not read
        // yet may turn out to stand from before the arming.
        let may_answer = |entry: &ReadEntry, node: &NodeId| {
            if node != self.local && !live(node) {
                Answer::None
            } else if self.reads.contains_key(node) {
                self.stands(entry, node)
            } else {
                Answer::Stands
            }
        };
        (self.required.iter()).all(|entry| {
            let counts = |node: &NodeId| may_count(entry, node);
            agreed::readable(entry, counts, |node| may_answer(entry, node))
        })
    }

    /// What the copy of `node`, which was read, is for the entry from before the
    /// arming: one that stands from before the first agreed epoch, or one that lost
    /// its rows since.
    fn stands(&self, entry: &ReadEntry, node: &NodeId) -> Answer {
        match self.facts.get(node) {
            Some(facts) if custody::vouches_for(facts, entry.below) => Answer::Stands,
            _ => Answer::Lost,
        }
    }

    /// What `node` answered. It did if it is this node, whose copy was fenced when
    /// the round began and is read, or if it took the fence and was read after it,
    /// whatever its copy is.
    fn answered(&self, entry: &ReadEntry, fenced: &BTreeSet<NodeId>, node: &NodeId) -> Answer {
        if (node == self.local || fenced.contains(node)) && self.reads.contains_key(node) {
            self.stands(entry, node)
        } else {
            Answer::None
        }
    }

    /// A witness for every entry, or the first entry that has none.
    fn witnesses(&self, fenced: &BTreeSet<NodeId>) -> Result<Vec<Vec<NodeId>>, Unread> {
        let chosen = |entry: &ReadEntry| {
            let counts = |node: &NodeId| self.counts(entry, fenced, node);
            let answered = |node: &NodeId| self.answered(entry, fenced, node);
            agreed::chosen(entry, self.local, self.present, counts, answered).ok_or_else(|| {
                let missing: Vec<&str> = (entry.set.iter().flatten())
                    .filter(|node| !counts(node))
                    .map(|node| node.0.as_str())
                    .collect();
                (entry.epoch, entry.kind, missing.join(", "))
            })
        };
        self.required.iter().map(chosen).collect()
    }

    /// The members of `targets` that took the fence and have not been read.
    fn unread(&self, fenced: &BTreeSet<NodeId>, targets: &BTreeSet<NodeId>) -> Vec<NodeId> {
        (fenced.intersection(targets))
            .filter(|node| !self.reads.contains_key(*node) && !self.silent.contains(*node))
            .cloned()
            .collect()
    }
}

impl<S: LeaseSource, T: ReplicaTransport + Clone + 'static> GroupRoutedLog<S, T> {
    /// Steps 1 and 2: the replaced logs' wait, and the fence on this node's own copy.
    /// What the copy's fence was before.
    async fn begin_round(
        &self,
        key: &str,
        group: GroupId,
        entry: &GroupEntry<T>,
    ) -> Result<Epoch, NotServed> {
        let mut begun = entry.round.begun.lock().await;
        if !begun.quiesced {
            let replaced = lock_or_recover(&entry.replaced).clone();
            for old in &replaced {
                old.quiesce(REPLACED_LOG_SETTLES).await;
            }
            begun.quiesced = true;
        }
        let own_before = if let Some(found) = begun.own_before {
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
                    RecoveryRefusal::OwnCopyUnfilled,
                    "this node's own copy has not been given its fences from the lease state yet",
                ));
            };
            begun.own_before = Some(found);
            found
        };
        if !begun.own_fenced {
            if !entry.log.fence_own_copy(floor_key(group)).await {
                let (why, detail) = self.own_copy_refusal(group, entry.log.epoch());
                return Err(self.refuse(key, why, detail));
            }
            begun.own_fenced = true;
        }
        Ok(own_before)
    }

    /// Why this node's own copy did not take the fence at `epoch`, for the refusal
    /// and its text. The copy's writer put the fence to the custody rules, and its
    /// verdict is the one that counted; it reaches the takeover as a bare no. So the
    /// same question is put again here, for the words only: to the lease state this
    /// store reads, and to the copy as it stands now, which can have moved since.
    /// Where the rules give no reason of their own, the text is the one from before.
    pub(super) fn own_copy_refusal(
        &self,
        group: GroupId,
        epoch: Epoch,
    ) -> (RecoveryRefusal, &'static str) {
        use custody::{Verdict, Why};
        let as_built = (
            RecoveryRefusal::OwnCopyRefused,
            "this node's own copy did not take the fence at the group's epoch",
        );
        // The lease state first and the copy after, neither lock inside the other.
        let Some(naming) = self.leases.naming(group) else {
            return as_built;
        };
        let copy = lock_or_recover(&self.local_replicas);
        let rows = || copy.rows_held(group);
        match custody::judge(&naming, epoch, false, copy.group_fence(group), rows, false) {
            Verdict::Refuse(Why::HeldUntilSeal) => (
                RecoveryRefusal::OwnCopyHeld,
                "this node's own copy holds rows from before the node was named for the \
                 group, and the group has no seal yet: the copy can be neither emptied nor \
                 written. The group needs the seal of an earlier holder's record, or \
                 another holder",
            ),
            Verdict::Empty => (
                RecoveryRefusal::OwnCopyRefused,
                "this node's own copy did not take the fence at the group's epoch: it \
                 holds rows from before the node was named for the group, and is being \
                 emptied first",
            ),
            _ => as_built,
        }
    }

    /// Steps 4 and 5: fence the members of the entries, read each after its answer,
    /// and stop as soon as every entry has a witness, or cannot get one from the
    /// answers that are still out. The witnesses, or the entry that has none.
    async fn read_members(
        &self,
        ask: Ask<'_>,
        group: GroupId,
        entry: &GroupEntry<T>,
        reading: &mut Reading<'_>,
    ) -> Result<Vec<Vec<NodeId>>, Unread> {
        let targets: BTreeSet<NodeId> = (reading.required.iter())
            .flat_map(|entry| entry.set.iter().flatten())
            .filter(|node| *node != reading.local)
            .cloned()
            .collect();
        let fence = ReplOp::Truncate {
            key: floor_key(group).to_string(),
            up_to: 0,
        };
        let round = &entry.round;
        // A member whose link cannot carry the read with a copy's facts gives none
        // in this touch, and is not asked for one: a read that fails takes a member
        // off the fenced ones, and it would be fenced again at every touch. Fenced
        // once, it stays so while its link is that one, and counts for nothing.
        let cannot =
            (round.members).on_old_links(&targets, |node| self.transport.reads_facts(node));
        reading.silent.extend(cannot);
        round.ask(&self.transport, entry.log.epoch(), &fence, &targets);
        let nobody = BTreeSet::new();
        loop {
            // Until the members that took the fence could be read from, or those
            // still out could not make up what is missing.
            let (fenced, hope) = round
                .until(|answers| {
                    let pending = answers.out.intersection(&targets).cloned().collect();
                    let now = reading.readable_with(&answers.fenced, &nobody);
                    let ever = now || reading.readable_with(&answers.fenced, &pending);
                    (now || !ever).then(|| (answers.fenced.clone(), now))
                })
                .await;
            let unread = reading.unread(&fenced, &targets);
            if !hope || unread.is_empty() {
                return reading.witnesses(&fenced);
            }
            let key = match ask {
                Ask::Key(key) => Some(key.to_string()),
                Ask::Group => None,
            };
            let mut out = tokio::task::JoinSet::new();
            for node in &unread {
                let (transport, key, node) = (self.transport.clone(), key.clone(), node.clone());
                out.spawn(async move {
                    let sent = Instant::now();
                    // With what the copy is. A member whose link does not carry
                    // that gives no read, and does not count.
                    let read = match &key {
                        Some(key) => (transport.read_vouched(&node, key).await)
                            .map(|vouched| (vouched.read, vouched.facts, Vec::new())),
                        None => (transport.list_group(&node, group).await).map(|listing| {
                            let whole = ReplicaRead {
                                complete: true,
                                ..ReplicaRead::default()
                            };
                            (whole, listing.facts, listing.keys)
                        }),
                    };
                    (node, read, sent.elapsed())
                });
            }
            // The reads still out when every entry has its witness are dropped. The
            // holder's own copy is read, and it took every write of this epoch before
            // any other copy did. A tag of this epoch is missed by that only where
            // that copy no longer holds what it took: a key removed with nothing
            // committed keeps no row there, and a member that missed the removal
            // keeps its attempt (ADR 0094, "What it does not fix", on restarts).
            while let Some(done) = out.join_next().await {
                match done {
                    Ok((node, Some((read, facts, keys)), _)) => {
                        reading.facts.insert(node.clone(), facts);
                        reading.reads.insert(node, read);
                        reading.listed.extend(keys);
                    }
                    Ok((node, None, after)) => {
                        round.members.gave_no_read(&node, after);
                        reading.silent.insert(node);
                    }
                    Err(_) => {}
                }
                if let Ok(chosen) = reading.witnesses(&fenced) {
                    return Ok(chosen);
                }
            }
            // A read whose task ended without an answer is one that gave none.
            for node in unread {
                if !reading.reads.contains_key(&node) {
                    reading.silent.insert(node);
                }
            }
        }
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
    ) -> Result<Recovered, NotServed> {
        let own_before = self.begin_round(key, group, entry).await?;
        let required = agreed::required(agreed, entry.log.epoch(), own_before);
        let required = self.carried(key, group, entry.log.epoch(), required);
        if required.is_empty() {
            // Nothing to read: the group's first lease, or a chain that is sealed,
            // which says every key of the earlier epochs is carried or let go, or
            // one this node's own copy holds the record of a carry of. And this node
            // did not hold the group at this epoch in an earlier life.
            //
            // The key goes on above the mark this node's own copy holds for it. A
            // queue that was read to its end is carried as a mark and no entry;
            // numbered from 1 again, its next record would sit below that mark on
            // every copy that holds it. No entry of an earlier epoch is taken from
            // the copy: nothing that was read vouches for one. The mark is, also from
            // a copy that vouches for nothing, which a merge does not do: there a mark
            // hides the entries below it, and here it can only number the next record
            // higher.
            //
            // What the copy holds of the key at this epoch is this log's own: an
            // earlier touch of the key whose re-commit reached this copy, which takes
            // every write first, and no quorum. It is read as the full path reads the
            // own epoch, so the key goes on with those entries and numbers above their
            // tags. Left out, the next records would be given the same tags, and a
            // member that took only the earlier try would hold other records under
            // them.
            let epoch = entry.log.epoch();
            let (mut own, _) = self.read_own_copy(key, group);
            own.entries.retain(|held| held.epoch == epoch);
            // A re-commit goes onto this copy one entry after the other, from the top
            // down, and stops at a write the copy refuses. What it left is then the top
            // of the key and not the key, and what lay below can no longer be read. The
            // key is refused: served from its top, it would have lost the rest unseen.
            // Nor is a run with a hole in it. None comes about here: this log has
            // given the key no offset yet, and a re-commit leaves an unbroken top.
            if !whole_at(&own, epoch) {
                return Err(self.refuse(
                    key,
                    RecoveryRefusal::OwnEpochUnread,
                    "an earlier touch of the key left only the top of its re-commit on this \
                     node's own copy, and nothing is left to read the rest from",
                ));
            }
            let high = highest_tag(std::slice::from_ref(&own));
            let mark = own.watermark;
            let earlier_try = merge_replica_logs_tagged(std::slice::from_ref(&own));
            return Ok((earlier_try, mark, high));
        }

        // This node's own copy. It was fenced in `begin_round`, so it is read after
        // its fence like any other.
        let (own, facts) = self.read_own_copy(key, group);
        let mut reading = Reading {
            local: &self.local,
            present: &agreed.set,
            required: &required,
            reads: BTreeMap::from([(self.local.clone(), own)]),
            facts: BTreeMap::from([(self.local.clone(), facts)]),
            silent: BTreeSet::new(),
            listed: BTreeSet::new(),
        };
        // With this node's own copy a witness of every entry, no member is asked.
        let mut chosen = reading.witnesses(&BTreeSet::new());
        if chosen.is_err() {
            let ask = Ask::Key(key);
            chosen = self.read_members(ask, group, entry, &mut reading).await;
        }
        match chosen {
            Ok(chosen) => Ok(merge_witnesses(reading.reads, &required, &chosen)),
            Err(unread) => Err(self.no_witness(key, &unread)),
        }
    }

    /// What a touch of `key` still has to read where this node's own copy holds the
    /// record of the group's carry at `epoch`: its own epoch at most, and no earlier
    /// set. The record says that every key the earlier epochs acknowledged was taken
    /// over at `epoch` before it was written, the own copy first: so a copy that
    /// holds the record and stands from before `epoch` holds all of that. `required`
    /// comes back as it is unless all of this holds:
    ///
    /// - The record on the own copy names `epoch` in its body, not in its tag, which a
    ///   later holder renews; and the copy vouches for `epoch`. A store that was lost
    ///   and filled again holds a record and none of what it stands for.
    /// - What the own copy holds of the key at `epoch` runs from its mark without a
    ///   hole. Only the top of a re-commit that stopped half way is not the key, and
    ///   the earlier sets are where the rest is.
    /// - Where this node held the group at `epoch` in an earlier life, the own copy
    ///   holds something of the key. A holder that comes back numbers the key on
    ///   from what it reads. Of a key it holds nothing of, a member can still hold an
    ///   attempt at a higher number, so such a key is read as it was before there
    ///   was a record. That finds the number only where the read reaches the member:
    ///   with the own copy standing for every entry nobody is asked, and a member of
    ///   the present set alone is not waited for (ADR 0094, "What it does not fix",
    ///   on a holder that restarts).
    ///
    /// The touch that follows reads the copy again. Nothing writes the key there in
    /// between: the copy is fenced at this epoch by then, so no earlier holder's
    /// write lands, and this log gives the key no offset before its touch is over.
    fn carried(
        &self,
        key: &str,
        group: GroupId,
        epoch: Epoch,
        mut required: Vec<ReadEntry>,
    ) -> Vec<ReadEntry> {
        if required.iter().all(|entry| entry.kind == Kind::Own) {
            return required;
        }
        let (recorded, own, facts) = {
            let copy = lock_or_recover(&self.local_replicas);
            let record = copy.epoch_entries(super::carry::carried_key(group));
            let recorded = record.last().map(|last| last.record.clone());
            let own = ReplicaRead {
                watermark: copy.watermark(key),
                complete: copy.complete(key),
                entries: copy.epoch_entries(key),
            };
            (recorded, own, copy.facts(group))
        };
        let names = recorded.and_then(|body| super::carry::decode_carried(&body)) == Some(epoch);
        let held = own.watermark > 0 || own.entries.iter().any(|held| held.epoch == epoch);
        let came_back = required.iter().any(|entry| entry.kind == Kind::Own);
        if names
            && custody::vouches_for(&facts, epoch)
            && whole_at(&own, epoch)
            && (held || !came_back)
        {
            required.retain(|entry| entry.kind == Kind::Own);
        }
        required
    }

    /// The refusal for an entry that has no witness, as a key's touch gives it.
    fn no_witness(&self, key: &str, (epoch, kind, missing): &Unread) -> NotServed {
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
        self.refuse(key, why, &detail)
    }

    /// List the keys of `group` for its carry: from this node's own copy always, and
    /// from the members of the entries that have to be read where the own copy does
    /// not read them alone. Each member is listed only after it took the fence, as a
    /// key is read only after it: a listing is no snapshot, and a write of an
    /// earlier epoch that lands after it would be missed. `recorded` says that this
    /// node's own copy holds the record of a carry at this log's epoch.
    ///
    /// Every entry that has to be read has to be listed by copies that count for it,
    /// by the rule a key's touch reads it by, with a listing in place of a read: a
    /// listing has no gap test, which is the key's own touch's. The keys are those of
    /// every listing that arrived whole, counting or not.
    ///
    /// # Errors
    /// The refusals a key's touch gives: the own copy does not take the fence, or an
    /// entry has no witness among the members that listed.
    pub(super) async fn list_for_carry(
        &self,
        group: GroupId,
        entry: &GroupEntry<T>,
        agreed: &AgreedGrant,
        recorded: bool,
    ) -> Result<Listed, NotServed> {
        let key = super::carry::carried_key(group);
        let own_before = self.begin_round(key, group, entry).await?;
        let required = agreed::required(agreed, entry.log.epoch(), own_before);
        // After the round began: the fence on this node's own copy went through its
        // writer, behind every write an earlier log of this node had queued.
        let (own, facts) = {
            let mut copy = lock_or_recover(&self.local_replicas);
            (copy.keys_of_group(group), copy.facts(group))
        };
        let whole = ReplicaRead {
            complete: true,
            ..ReplicaRead::default()
        };
        let mut reading = Reading {
            local: &self.local,
            present: &agreed.set,
            required: &required,
            reads: BTreeMap::from([(self.local.clone(), whole)]),
            facts: BTreeMap::from([(self.local.clone(), facts)]),
            silent: BTreeSet::new(),
            listed: own.into_iter().collect(),
        };
        // "Counts for every entry" is "reads every entry alone": a holder that was a
        // follower of an earlier set counts for it and still needs others with it.
        let alone = reading.witnesses(&BTreeSet::new()).is_ok();
        let work = if !agreed.chain.is_empty() && !recorded {
            Work::Carry
        } else if alone {
            Work::Nothing
        } else {
            Work::Refill
        };
        if !alone {
            let listed = self.read_members(Ask::Group, group, entry, &mut reading);
            if let Err(unread) = listed.await {
                return Err(self.no_witness(key, &unread));
            }
        }
        let keys = reading.listed;
        Ok(Listed { work, keys })
    }

    /// This node's own copy of `key` as a read, and what the copy of its group is,
    /// both under one lock: what a member gives with a read that carries its facts.
    fn read_own_copy(&self, key: &str, group: GroupId) -> (ReplicaRead, CopyFacts) {
        let copy = lock_or_recover(&self.local_replicas);
        let read = ReplicaRead {
            watermark: copy.watermark(key),
            complete: copy.complete(key),
            entries: copy.epoch_entries(key),
        };
        (read, copy.facts(group))
    }
}

/// Whether what a copy holds of a key at `epoch` is the key at that epoch and not
/// only its top: nothing, or a run without a hole from the copy's mark.
///
/// A re-commit goes onto the holder's own copy one entry after the other, from the
/// top down, and stops at a write the copy refuses. What it left is then the top of
/// the key and not the key. Nor is a run with a hole in it. A re-commit leaves none.
/// Appends handed in together can: where one batch of them could not be stored and
/// the next could, the copy holds the later offset and not the earlier. Such a key
/// is not whole either, which is the safe side: it is read from where it was read
/// before.
fn whole_at(own: &ReplicaRead, epoch: Epoch) -> bool {
    let mut at = (own.entries.iter()).filter(|held| held.epoch == epoch);
    let Some(lowest) = at.next() else {
        return true;
    };
    let run = at.zip(lowest.offset + 1..);
    lowest.offset == own.watermark + 1
        && run.fold(true, |whole, (held, next)| whole && held.offset == next)
}

/// Step 6: the merge over the witnesses' copies alone, with the highest truncation
/// mark among them; and the highest tag over everything that was read, so that this
/// epoch's tags go on above every one a copy holds.
///
/// A witness gives what it took at its entry's epoch or later: at the earliest of
/// them when it is the witness of several, and everything when one of them is the
/// entry from before the arming. Nothing an entry acknowledged is left out by that.
/// Every write a log sends carries the log's epoch, an append and a re-commit alike,
/// so what an epoch acknowledged through a member is on that member at a tag of that
/// epoch or a later one. What a witness holds from before its entry is from an
/// earlier time it was named: the entry's epoch never vouched for it, and whatever
/// became of it while the node was named nowhere, a removal for one, is not on it.
///
/// A truncation mark carries no epoch, so a witness's mark is taken whenever it is
/// from. One left from an earlier time the node was named can stand above a key that
/// was removed and begun again meanwhile, and hide that key's entries here. Nothing
/// in this module prevents it. What does (task T8): a copy that is named again after
/// a gap takes no write before it is emptied ([`custody`]), and a key removed under a
/// chain that is not sealed keeps a mark at its committed top, so that it does not
/// begin again below one ([`ClusterLog::let_go`]). A key removed under a sealed chain
/// keeps none, and a member of the set that missed that removal still hides what the
/// key is acknowledged next, below its mark.
///
/// A mark on a copy that is no witness is left out with the copy. A truncation that
/// was counted is on a witness of its epoch, as every counted write is. One that was
/// not counted, the kind an acknowledgement sends along without waiting, can be on
/// that copy alone: what it had let go is then served again, as it can be today when
/// the copies a recovery reads did not get it.
///
/// The entry from before the arming can be read from every member of its set, when
/// those that vouch are not more than half of it (`agreed::chosen`). Then a copy that
/// vouches for nothing is a witness too, and is merged with its mark: the floor is
/// the highest mark of all of them, as the recovery from before the arming takes the
/// highest over every copy it reads. A truncation of that time was counted over any
/// majority, so it can lie on the copies that do not vouch alone, and left out it
/// would hand back what a queue had let go, or a key's earlier life below a counted
/// start. What that costs is today's limit and no more: a mark from an earlier life
/// of a key that was begun again, on any copy read, can hide the new life.
fn merge_witnesses(
    reads: BTreeMap<NodeId, ReplicaRead>,
    required: &[ReadEntry],
    chosen: &[Vec<NodeId>],
) -> Recovered {
    debug_assert_eq!(required.len(), chosen.len(), "one witness set an entry");
    let read: Vec<ReplicaRead> = reads.values().cloned().collect();
    let reads_high = highest_tag(&read);
    // For each witness, the earliest epoch it is a witness of.
    let mut from: BTreeMap<&NodeId, Epoch> = BTreeMap::new();
    for (entry, witnesses) in required.iter().zip(chosen) {
        let epoch = if entry.kind == Kind::Legacy {
            0
        } else {
            entry.epoch
        };
        for node in witnesses {
            let earliest = from.entry(node).or_insert(epoch);
            *earliest = (*earliest).min(epoch);
        }
    }
    let merged: Vec<ReplicaRead> = reads
        .into_iter()
        .filter_map(|(node, mut read)| {
            let earliest = *from.get(&node)?;
            read.entries.retain(|entry| entry.epoch >= earliest);
            Some(read)
        })
        .collect();
    let floor = merged.iter().map(|read| read.watermark).max().unwrap_or(0);
    (merge_replica_logs_tagged(&merged), floor, reads_high)
}
