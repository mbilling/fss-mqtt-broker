//! The carry of a group's keys onto its present set, and the record that says it was
//! made (ADR 0094 D4, task T8).
//!
//! A group whose set changed has a chain: the earlier sets, whose acknowledged writes a
//! takeover still has to read. The holder carries the group forward: it lists every key
//! the members of those sets hold, takes each over, and so re-commits what they
//! acknowledged at its own epoch, on a write quorum of the present set. Then it writes a
//! record under one key of the group, naming its epoch. The record is what allows the
//! chain to be sealed, and what lets this holder, coming back at the same epoch, read
//! its own copy and no earlier set.

use super::takeover::Work;
use super::{floor_key, lock_or_recover, AgreedGrant, GroupEntry, GroupRoutedLog, LeaseSource};
use super::{NotServed, Refused};
use crate::cluster_log::{CopyFacts, EpochEntry, ReplicaState, ReplicaTransport};
use crate::lease::Epoch;
use crate::lease_raft::{GroupId, LeaseMap, LeaseVersion};
use crate::placement::NUM_GROUPS;
use crate::NodeId;
use futures_util::stream::{FuturesUnordered, StreamExt};
use mqtt_storage::repl::{DurabilityTier, ReplError, ReplicatedLog};
use std::collections::BTreeMap;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, Mutex};

/// The prefix of the key a group's carry record is written under.
const CARRIED_PREFIX: &str = "c/";

/// The key the record of `group`'s carry is written under: `c/` and the number of the
/// group's floor key ([`floor_key`]), so that it hashes into the group and is a key
/// like any other of it: recovered, replicated and handed over with the rest. Part of
/// the stored format.
pub(crate) fn carried_key(group: GroupId) -> &'static str {
    static KEYS: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
    let keys = KEYS.get_or_init(|| {
        let number = |group| &floor_key(group)[2..];
        let key = |group| format!("{CARRIED_PREFIX}{}", number(group));
        (0..NUM_GROUPS).map(key).collect()
    });
    &keys[usize::try_from(group % NUM_GROUPS).unwrap_or(0)]
}

/// The body of a carry record: the epoch of the log that carried, eight bytes, the
/// highest first. It says what was done before it was written, so it is true whether
/// or not the write that carries it reaches a quorum. A later holder re-commits the
/// record under its own tag and leaves the body as it is.
pub(crate) fn encode_carried(epoch: Epoch) -> Vec<u8> {
    epoch.to_be_bytes().to_vec()
}

/// The epoch a carry record names. What a later release adds after the eight bytes is
/// not read; a body shorter than eight bytes names none.
pub(crate) fn decode_carried(body: &[u8]) -> Option<Epoch> {
    body.first_chunk().map(|epoch| Epoch::from_be_bytes(*epoch))
}

/// A copy's word that a group was carried: the epoch the last record on it names
/// ([`read_carried`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    /// The group.
    pub group: GroupId,
    /// The epoch the record names: the one of the log that carried.
    pub epoch: Epoch,
    /// Whose copy held the record. For the log line: a seal goes by the epoch.
    pub from: NodeId,
}

/// What a member's copy of a group is ([`read_carried`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyReport {
    /// The group.
    pub group: GroupId,
    /// The member.
    pub from: NodeId,
    /// What its copy is. `None` where the member gave no answer, or one over a link
    /// that does not carry the facts.
    pub facts: Option<CopyFacts>,
}

/// What the copies of some groups say of their carries ([`read_carried`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Carried {
    /// The records found, one for each copy that holds one.
    pub reports: Vec<Report>,
    /// What each member's copy is, for every member that was asked.
    pub copies: Vec<CopyReport>,
}

/// Read the record of each of `groups`' carries from every copy the lease state
/// names for the group: the members of its present set and of every set of its
/// chain, sixty-four at a time. This node's own copy is read directly, where `state`
/// names `local`. A member is asked for the record with what its copy is; over a
/// link that does not carry that, for the record alone. It is asked once: a member
/// that gives no answer over a link that carries the facts is not asked again for
/// less, so a copy reported without facts is one that did not answer or one that
/// cannot say. And a member that gave no answer for one group is asked for no other
/// in the same read: the read then waits one answer's time for it and not one for
/// every sixty-four of its groups. Whoever calls this should still not wait for it
/// where leases are moved: a member whose link is up and does not answer costs it a
/// request's whole timeout. And one answer that fails to come, for whatever reason,
/// blanks that member for the rest of the read: its other groups come back without
/// a report and without facts, as copies that were not asked, and the next read
/// asks again. A caller must not take such a copy for one that does not vouch.
///
/// A member the state holds no name for is asked nothing and is not among the
/// copies reported. Whoever judges a set by its copies' facts holds them against the
/// set, not against what came back.
///
/// A report is the epoch the last record on a copy names. It is kept only where the
/// record was written at that epoch or a later one: a later holder takes the record
/// over and writes it again under its own epoch with the body as it was, and no
/// writer puts a record under an epoch below the one it names. One copy's word is
/// enough: the record says what was done before it was written, so it is true
/// wherever it is found.
///
/// A copy's facts are reported for a group whose chain is empty too: from them the
/// lease leader sees which copy does not vouch for the group's epoch.
///
/// Nothing is proposed here ([`seals_for`] says what the reports allow). The
/// planner's reads call it (`planner::reads`), from a task no broker starts yet.
pub async fn read_carried<T: ReplicaTransport>(
    transport: &T,
    own: &Mutex<ReplicaState>,
    local: &NodeId,
    state: &LeaseMap,
    groups: &[GroupId],
) -> Carried {
    let mut asked = Vec::new();
    for group in groups {
        let Some(agreed) = state.view(*group).agreed else {
            continue;
        };
        for id in agreed.members() {
            let name = agreed.names.get(&id);
            if let Some(member) = name.and_then(|name| crate::node_registry::named(id, name)) {
                asked.push((*group, member));
            }
        }
    }
    // A member that gave no answer is asked for nothing more in this read: asked
    // for each of its groups in turn, one that does not answer would cost the read a
    // timeout for every sixty-four of them, where it cost one when all were asked
    // at once.
    let silent = Mutex::new(std::collections::BTreeSet::new());
    let silent = &silent;
    let reads = asked.into_iter().map(|(group, member)| async move {
        let key = carried_key(group);
        let (record, facts) = if member == *local {
            let copy = lock_or_recover(own);
            (copy.epoch_entries(key).pop(), Some(copy.facts(group)))
        } else if lock_or_recover(silent).contains(&member) {
            (None, None)
        } else if transport.reads_facts(&member) {
            let vouched = transport.read_vouched(&member, key).await;
            if vouched.is_none() {
                lock_or_recover(silent).insert(member.clone());
            }
            let facts = vouched.as_ref().map(|vouched| vouched.facts.clone());
            let last = vouched.and_then(|vouched| vouched.read.entries.last().cloned());
            (last, facts)
        } else {
            let plain = transport.read_replica(&member, key).await;
            if plain.is_none() {
                lock_or_recover(silent).insert(member.clone());
            }
            (plain.and_then(|read| read.entries.last().cloned()), None)
        };
        (group, member, record.as_ref().and_then(named_by), facts)
    });
    // Not all at once: asked of every group of a large state, that is a few thousand
    // requests, each a frame on a link and a place in the link's table of answers
    // awaited.
    let answers = futures_util::stream::iter(reads).buffer_unordered(READS_AT_ONCE);
    let mut answers: Vec<_> = answers.collect().await;
    answers.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    let mut carried = Carried::default();
    for (group, from, epoch, facts) in answers {
        if let Some(epoch) = epoch {
            let from = from.clone();
            carried.reports.push(Report { group, epoch, from });
        }
        carried.copies.push(CopyReport { group, from, facts });
    }
    carried
}

/// Whether `node`'s store has its fences, asked with a read of a key that every
/// store can be asked for, whatever groups it holds: what a copy is comes with any
/// read of it. `None` where the node gave no answer, or its link does not carry
/// what a copy is. This node's own store is asked directly.
///
/// For a node that no agreed set names yet: no group's read reaches it, and the
/// lease leader may not name a node whose store is not known to have its fences.
pub async fn read_filled<T: ReplicaTransport>(
    transport: &T,
    own: &Mutex<ReplicaState>,
    local: &NodeId,
    node: &NodeId,
) -> Option<bool> {
    if node == local {
        return Some(lock_or_recover(own).filled());
    }
    if !transport.reads_facts(node) {
        return None;
    }
    let vouched = transport.read_vouched(node, carried_key(0)).await?;
    Some(vouched.facts.filled)
}

/// How many copies [`read_carried`] asks at a time.
const READS_AT_ONCE: usize = 64;

/// The epoch a record names, where it was written at that epoch or a later one.
fn named_by(record: &EpochEntry) -> Option<Epoch> {
    decode_carried(&record.record).filter(|named| record.epoch >= *named)
}

/// The seals `reports` allow in `state`: for each group the highest epoch a report
/// names for which the state allows a seal ([`LeaseMap::seal_for`]). A record of an
/// epoch the group has left behind still allows the seal at that epoch, which keeps
/// what came after it; a record of an epoch the state does not have for the group
/// allows none.
#[must_use]
pub fn seals_for(state: &LeaseMap, reports: &[Report]) -> Vec<(GroupId, Epoch)> {
    let mut seals = BTreeMap::new();
    for report in reports {
        if let Some((group, epoch)) = state.seal_for(report.group, report.epoch) {
            let highest: &mut Epoch = seals.entry(group).or_insert(epoch);
            *highest = (*highest).max(epoch);
        }
    }
    seals.into_iter().collect()
}

/// How many keys a carry takes over at a time.
const KEYS_AT_ONCE: usize = 16;

/// What a carry of a group did, or found ([`GroupRoutedLog::carry_group`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Carry {
    /// This node does not hold the group.
    NotHolder,
    /// Nothing to do: the lease state holds no agreed sets, or the group has no
    /// earlier set left to read and this node's own copy reads what is left alone.
    Nothing,
    /// The group's keys are carried at this epoch, and the record says so: written by
    /// this call, or found on this node's own copy, whose keys this log or the copy
    /// itself stands for. The record is counted like any write when it is written.
    /// Found, it can be one that reached no quorum, which is as true.
    Carried(Epoch),
    /// This node's own copy was filled again from the members, at this epoch: its
    /// store had been lost. No record is written for that.
    Refilled(Epoch),
    /// The carry could not go on: a rule refused, and the next call tries again.
    Waiting {
        /// The epoch of the log that carries; 0 where none was found.
        epoch: Epoch,
        /// How many keys the group's copies listed.
        listed: usize,
        /// How many of them are not taken over yet.
        left: usize,
        /// The rule that refused.
        why: &'static str,
    },
    /// The group's lease or set moved while it was carried. No record is known to
    /// stand: one of the old epoch can have reached some copies while the group
    /// moved, and is true. The next call carries under the lease as it stands then.
    Moved,
}

/// What the store keeps of a group's last carry.
#[derive(Debug, Clone)]
pub(super) struct Kept {
    /// What it answered.
    pub(super) answer: Carry,
    /// The version of the group's lease as the source had it before the carry
    /// began; `None` where the source could not say. The lease state only goes
    /// forward, so the carry ran under this version or a later one: kept for the
    /// earlier of the two, an answer can cost the group one more carry, which finds
    /// its record and asks nobody, and can never stand for a version that was not
    /// carried.
    pub(super) version: Option<LeaseVersion>,
}

impl Kept {
    /// Whether the group is done at `version`: its carry ended there, and not in a
    /// refusal or a move.
    pub(super) fn done_at(&self, version: &LeaseVersion) -> bool {
        let ended = matches!(
            self.answer,
            Carry::Carried(_) | Carry::Refilled(_) | Carry::Nothing
        );
        ended && self.version.as_ref() == Some(version)
    }
}

/// Why a carry stopped before its end.
#[derive(Debug)]
pub(super) enum Stopped {
    /// The lease or the set moved.
    Moved,
    /// A rule refused.
    Waiting {
        listed: usize,
        left: usize,
        why: &'static str,
    },
}

/// What this node's own copy says of a carry at an epoch.
struct OwnRecord {
    /// The copy's last record of the group's carry names the epoch.
    names: bool,
    /// The copy vouches for the epoch: it stands from before it.
    vouches: bool,
}

impl<S: LeaseSource, T: ReplicaTransport + Clone + 'static> GroupRoutedLog<S, T> {
    /// Carry `group` forward, if this node holds it and there is something to carry:
    /// list every key the earlier sets hold, take each over at this epoch, and write
    /// the record that says so (the module docs). Where nothing is to carry and this
    /// node's own copy lost its store, fill the copy again in the same way, without a
    /// record. One call does as much as it can and answers what it did; the caller
    /// calls again where the answer is [`Carry::Waiting`] or [`Carry::Moved`].
    ///
    /// One carry of a group runs at a time; a second call waits for the first.
    pub async fn carry_group(&self, group: GroupId) -> Carry {
        // Asked before the group's entry, so that no log is built and nothing is kept
        // for a store that reads no agreed sets or a lease state that holds none:
        // whose group it is has not been asked by then.
        if !self.agreed_sets || !self.leases.armed() {
            lock_or_recover(&self.carries).remove(&group);
            return Carry::Nothing;
        }
        let turn = &self.carry_turns[usize::try_from(group % NUM_GROUPS).unwrap_or(0)];
        let _turn = turn.lock().await;
        // Read after the turn is taken and before the carry: an older call that ends
        // late then never stands over a newer one's answer.
        let version = self.leases.held(group).map(|held| held.version);
        let carry = self.carry_once(group).await;
        let mut carries = lock_or_recover(&self.carries);
        if carry == Carry::NotHolder {
            carries.remove(&group);
        } else {
            let answer = carry.clone();
            carries.insert(group, Kept { answer, version });
        }
        carry
    }

    /// What the last carry asked for of each group did or found. A group this node
    /// lost keeps its last answer until a carry is asked for it again, or until the
    /// caller says which groups it still holds
    /// ([`keep_carry_status`](Self::keep_carry_status)).
    #[must_use]
    pub fn carry_status(&self) -> BTreeMap<GroupId, Carry> {
        let carries = lock_or_recover(&self.carries);
        let answers = carries
            .iter()
            .map(|(group, kept)| (*group, kept.answer.clone()));
        answers.collect()
    }

    /// Forget the answer for every group `held` does not name. Whoever calls
    /// [`carry_group`](Self::carry_group) for the groups the lease state gives this
    /// node never asks again for one it lost, and that group's last answer would
    /// stand for good.
    pub fn keep_carry_status(&self, held: impl Fn(GroupId) -> bool) {
        lock_or_recover(&self.carries).retain(|group, _| held(*group));
    }

    async fn carry_once(&self, group: GroupId) -> Carry {
        let found = self.entry_of(carried_key(group), group, false).await;
        let (entry, grant) = match found {
            Ok((entry, grant, _)) => (entry, grant),
            Err(refused) if matches!(refused.error, ReplError::NotOwner) => {
                return Carry::NotHolder;
            }
            Err(refused) => {
                let why = refused.why;
                return Carry::Waiting {
                    epoch: 0,
                    listed: 0,
                    left: 0,
                    why,
                };
            }
        };
        let Some(agreed) = grant.agreed.as_deref() else {
            return Carry::Nothing;
        };
        let epoch = entry.log.epoch();
        match self.carry_entry(group, &entry, agreed).await {
            Ok(done) => done,
            Err(Stopped::Moved) => Carry::Moved,
            Err(Stopped::Waiting { listed, left, why }) => Carry::Waiting {
                epoch,
                listed,
                left,
                why,
            },
        }
    }

    /// The carry under one entry of the group: one log, one epoch, one set.
    async fn carry_entry(
        &self,
        group: GroupId,
        entry: &Arc<GroupEntry<T>>,
        agreed: &AgreedGrant,
    ) -> Result<Carry, Stopped> {
        let key = carried_key(group);
        let epoch = entry.log.epoch();
        let chained = !agreed.chain.is_empty();
        let stopped = |refused: &NotServed, listed| Self::stopped(entry, refused, listed, 0);
        // The record's own key first, taken over like any other: what an earlier
        // holder recorded is then on this node's own copy, under this epoch's tag
        // and with the body it had.
        if chained {
            let touched = self.log_and_grant(key, false).await;
            let (log, _) = touched.map_err(|refused| stopped(&refused, 0))?;
            if !Arc::ptr_eq(&log, &entry.log) {
                return Err(Stopped::Moved);
            }
        }
        let record = self.own_record(group, epoch);
        let recorded = record.names;
        // This log took every key the group's copies listed over once already.
        let taken = entry.taken_over.load(SeqCst);
        // The record of this epoch is on the copy, and the copy holds what it stands
        // for: it vouches for the epoch, or it lost its store and was filled by this
        // log since.
        if chained && recorded && (record.vouches || taken) {
            return Ok(Carry::Carried(epoch));
        }
        if !chained && taken && !record.vouches {
            return Ok(Carry::Refilled(epoch));
        }
        // A carry that took every key over and could not write its record owes the
        // record alone. Nothing below this epoch was acknowledged since its listing:
        // the copies that stood for each entry were fenced before they were listed.
        // So the earlier sets are not asked again. They may be gone by now, and a
        // carry that waited for them would wait for good. Only a carry leaves an
        // entry taken over under a chain without its record: a refill runs under an
        // empty chain or with the record on the copy, and an entry's chain never
        // grows, since a set change makes a new entry.
        let (carries, listed) = if chained && taken {
            (true, None)
        } else {
            let listing = self.list_for_carry(group, entry, agreed, recorded).await;
            let listing = listing.map_err(|refused| stopped(&refused, 0))?;
            if listing.work == Work::Nothing {
                return Ok(Carry::Nothing);
            }
            let keys: Vec<String> = listing.keys.into_iter().collect();
            self.touch_all(entry, &keys).await?;
            (listing.work == Work::Carry, Some(keys.len()))
        };
        // This node's own copy once more: a key whose touch began after the listing
        // and stopped half way left its top there, and is taken over whole here.
        let again = lock_or_recover(&self.local_replicas).keys_of_group(group);
        self.touch_all(entry, &again).await?;
        entry.taken_over.store(true, SeqCst);
        let listed = listed.unwrap_or(again.len());
        // The lease as it stands now, not as the entry was found under: a set change
        // nobody has touched yet shows only here. With the write floor on for a
        // record: its seal moves the earlier sets' promises onto this set.
        match self.entry_of(key, group, carries).await {
            Ok((now, _, _)) if Arc::ptr_eq(&now, entry) && !entry.log.is_closed() => {}
            Ok(_) => return Err(Stopped::Moved),
            Err(refused) => return Err(stopped(&refused, listed)),
        }
        if carries {
            self.write_record(group, entry, listed).await
        } else {
            Ok(Carry::Refilled(epoch))
        }
    }

    /// A refusal while a group is carried: the lease moving on is no rule's refusal.
    fn stopped(entry: &GroupEntry<T>, refused: &NotServed, listed: usize, left: usize) -> Stopped {
        if matches!(refused.error, ReplError::NotOwner) || entry.log.is_closed() {
            return Stopped::Moved;
        }
        let why = refused.why;
        Stopped::Waiting { listed, left, why }
    }

    /// What this node's own copy says of a carry of `group` at `epoch`, under one
    /// lock of the copy. The record is read from the copy and not through the log:
    /// its body says what was done before it was written, so it is true whether or
    /// not the write reached a quorum.
    fn own_record(&self, group: GroupId, epoch: Epoch) -> OwnRecord {
        let copy = lock_or_recover(&self.local_replicas);
        let record = copy.epoch_entries(carried_key(group));
        let named = record.last().and_then(|last| decode_carried(&last.record));
        OwnRecord {
            names: named == Some(epoch),
            vouches: crate::custody::vouches_for(&copy.facts(group), epoch),
        }
    }

    /// Take over every one of `keys` that this entry has not recovered, a few at a
    /// time. A key that is refused does not stop the ones under way; after as many
    /// refusals as keys go at a time no further key is begun, since no record can be
    /// written while one is refused.
    pub(super) async fn touch_all(
        &self,
        entry: &Arc<GroupEntry<T>>,
        keys: &[String],
    ) -> Result<(), Stopped> {
        let recovered = |key: &String| lock_or_recover(&entry.recovered).contains(key);
        let mut waiting = keys.iter().filter(|key| !recovered(key));
        let mut under_way = FuturesUnordered::new();
        let (mut refused, mut why, mut moved) = (0, None, false);
        loop {
            while under_way.len() < KEYS_AT_ONCE && !moved && refused < KEYS_AT_ONCE {
                let Some(key) = waiting.next() else { break };
                under_way.push(self.log_and_grant(key, false));
            }
            let Some(touched) = under_way.next().await else {
                break;
            };
            match touched {
                Ok((log, _)) if Arc::ptr_eq(&log, &entry.log) => {}
                Ok(_) => moved = true,
                Err(no) => match Self::stopped(entry, &no, 0, 0) {
                    Stopped::Moved => moved = true,
                    Stopped::Waiting { why: rule, .. } => {
                        refused += 1;
                        why.get_or_insert(rule);
                    }
                },
            }
        }
        if moved {
            return Err(Stopped::Moved);
        }
        let Some(why) = why else { return Ok(()) };
        let left = keys.iter().filter(|key| !recovered(key)).count();
        let listed = keys.len();
        Err(Stopped::Waiting { listed, left, why })
    }

    /// Write the record of the carry at this entry's epoch, counted like any write,
    /// and let go of the records below it: the key holds its last value, as a
    /// group's floor does.
    pub(super) async fn write_record(
        &self,
        group: GroupId,
        entry: &GroupEntry<T>,
        listed: usize,
    ) -> Result<Carry, Stopped> {
        let key = carried_key(group);
        let epoch = entry.log.epoch();
        let short = || Stopped::Waiting {
            listed,
            left: 0,
            why: "record-short",
        };
        let tier = DurabilityTier::Quorum;
        let pending = match entry
            .log
            .submit_open(key, encode_carried(epoch), tier)
            .await
        {
            Ok(pending) => pending,
            Err(Refused::Closed(_)) => return Err(Stopped::Moved),
            Err(Refused::StartNotCounted(_)) => return Err(short()),
        };
        let offset = match pending.await {
            Ok(offset) => offset,
            Err(_) if entry.log.is_closed() => return Err(Stopped::Moved),
            Err(_) => return Err(short()),
        };
        if offset > 1 {
            // Its answer is not judged: a truncation is lazy, and the record stands.
            let _ = entry.log.truncate(&key.to_owned(), offset - 1).await;
        }
        Ok(Carry::Carried(epoch))
    }
}

#[cfg(test)]
mod tests {
    use super::{carried_key, decode_carried, encode_carried};

    /// The record's body is the epoch in eight bytes, the highest first. A body that
    /// is too short names no epoch, and what follows the eight bytes is not read: a
    /// later release can add to it.
    #[test]
    fn the_carried_record_is_eight_bytes_big_endian() {
        let body = encode_carried(0x0102_0304_0506_0708);
        assert_eq!(body, [1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(decode_carried(&body), Some(0x0102_0304_0506_0708));
        assert_eq!(decode_carried(&body[..7]), None);
        let longer = [&body[..], &[9, 9]].concat();
        assert_eq!(decode_carried(&longer), Some(0x0102_0304_0506_0708));
        assert_eq!(
            carried_key(3),
            carried_key(3 + crate::placement::NUM_GROUPS)
        );
    }
}
