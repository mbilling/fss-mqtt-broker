//! The task that carries the groups this node holds (ADR 0094 D4, task T8), and what
//! it tells the catch-up sweep.
//!
//! A holder carries a group whose earlier sets are not sealed, and fills its own copy
//! again where that copy does not vouch for the group's epoch
//! ([`GroupRoutedLog::carry_group`]). Nothing asks it to: the lease state changes, and
//! this task, which reads the lease state once a second, sees that there is work. It
//! is a task of the store and not a step of the driver's loop, so a carry that waits
//! for a member that does not answer holds no lease, no placement push and no sweep.
//!
//! The catch-up sweep asks whether a carry is pending before it heals a group's
//! hollow keys one by one: the carry brings them, and a re-commit of each before it
//! would read the earlier sets once per key.

use super::carry::Carry;
use super::{lock_or_recover, GroupRoutedLog, LeaseSource};
use crate::cluster_log::ReplicaTransport;
use crate::lease_raft::{GroupId, Held, LeaseVersion};
use crate::placement::NUM_GROUPS;
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// How often the task looks at the lease state for work.
const CARRY_TICK: Duration = Duration::from_secs(1);

/// How many groups are carried at a time. Each takes up to sixteen keys over at once.
pub(super) const GROUPS_AT_ONCE: usize = 4;

/// How long a group whose carry was refused waits before it is tried again: this
/// long the first time, twice as long each time after, up to [`LONGEST_WAIT`].
const FIRST_WAIT: Duration = Duration::from_secs(1);

/// The longest a refused group waits between two tries.
const LONGEST_WAIT: Duration = Duration::from_secs(30);

/// A group whose carry was refused or found the group moved.
struct Wait {
    /// The lease version the group was picked at. A wait is for that version: a set
    /// change or a seal ends it, since it can have taken away what refused.
    version: LeaseVersion,
    /// When the group may be tried again.
    until: Instant,
    /// How long it waits this time.
    delay: Duration,
}

/// The groups that wait before their carry is tried again.
#[derive(Default)]
struct Waits(BTreeMap<GroupId, Wait>);

impl Waits {
    /// Book what `group`'s carry answered, picked at `version`: a refusal or a move
    /// makes the group wait, from now, twice as long as its wait before at that
    /// version; any other answer ends its waiting.
    fn book(&mut self, group: GroupId, version: LeaseVersion, answer: &Carry) {
        if !matches!(answer, Carry::Waiting { .. } | Carry::Moved) {
            self.0.remove(&group);
            return;
        }
        let before = self.0.get(&group).filter(|wait| wait.version == version);
        let delay = before.map_or(FIRST_WAIT, |wait| (wait.delay * 2).min(LONGEST_WAIT));
        let until = Instant::now() + delay;
        let wait = Wait {
            version,
            until,
            delay,
        };
        self.0.insert(group, wait);
    }

    /// The wait of `group` at `version`, if it was tried there.
    fn at(&self, group: GroupId, version: &LeaseVersion) -> Option<&Wait> {
        self.0.get(&group).filter(|wait| wait.version == *version)
    }
}

/// What the task keeps between its looks: the groups whose carry is under way, and
/// those that wait before they are tried again.
#[derive(Default)]
pub(super) struct Turns {
    waits: Waits,
    under_way: BTreeSet<GroupId>,
}

impl Turns {
    /// The groups to begin now, each with the lease version it is picked at: as many
    /// as there is room for beside those under way ([`GROUPS_AT_ONCE`] in all). They
    /// are under way from here on.
    pub(super) fn begin<S, T>(
        &mut self,
        store: &GroupRoutedLog<S, T>,
    ) -> Vec<(GroupId, LeaseVersion)>
    where
        S: LeaseSource,
        T: ReplicaTransport + Clone + 'static,
    {
        let room = GROUPS_AT_ONCE.saturating_sub(self.under_way.len());
        if room == 0 {
            // Every place is taken: a look at every group would pick none.
            return Vec::new();
        }
        let picked = store.picks(&mut self.waits, &self.under_way, room);
        self.under_way
            .extend(picked.iter().map(|(group, _)| *group));
        picked
    }

    /// The groups that would be begun now, with none of them begun.
    #[cfg(test)]
    pub(super) fn ready<S, T>(&mut self, store: &GroupRoutedLog<S, T>) -> Vec<GroupId>
    where
        S: LeaseSource,
        T: ReplicaTransport + Clone + 'static,
    {
        let room = GROUPS_AT_ONCE.saturating_sub(self.under_way.len());
        let picked = store.picks(&mut self.waits, &self.under_way, room);
        picked.into_iter().map(|(group, _)| group).collect()
    }

    /// The carry of `group`, begun at `version`, has answered: its place is free, and
    /// a group that was refused waits.
    pub(super) fn ended(&mut self, group: GroupId, version: LeaseVersion, answer: &Carry) {
        self.under_way.remove(&group);
        self.waits.book(group, version, answer);
    }
}

/// Says that the task runs for as long as it lives: a task that ended, however it
/// ended, must not leave its groups pending for good.
struct Runs<'a>(&'a AtomicBool);

impl<'a> Runs<'a> {
    fn start(flag: &'a AtomicBool) -> Self {
        flag.store(true, SeqCst);
        Self(flag)
    }
}

impl Drop for Runs<'_> {
    fn drop(&mut self) {
        self.0.store(false, SeqCst);
    }
}

/// Carry the groups `store`'s node holds, for as long as the task lives. Once a
/// second it reads what the node holds under agreed sets and picks the groups that
/// have work ([`GroupRoutedLog::carry_pending`] says which those are) and whose
/// carry has not ended at their present lease version; at most
/// [`GROUPS_AT_ONCE`] are under way, and a group that was refused waits before it is
/// tried again. A carry under way is not waited for before the next look, and a
/// place that comes free is filled at once: a group that waits for a member holds
/// one of the places and no more. Where all of them wait, the other groups wait for
/// the first answer.
///
/// The task owns nothing but its store. Whoever owns the task stops it by dropping
/// it; the carries under way go with it, and what they had taken over stays taken
/// over. One task runs over a store: a second one, begun before the first is gone,
/// would have its word that a task runs taken back when the first ends.
pub async fn run_carry<S, T>(store: Arc<GroupRoutedLog<S, T>>)
where
    S: LeaseSource,
    T: ReplicaTransport + Clone + 'static,
{
    let this = &*store;
    let _runs = Runs::start(&this.carry_task);
    let mut turns = Turns::default();
    let mut under_way = FuturesUnordered::new();
    // An interval, not a sleep made anew at each round: while answers keep coming,
    // a new sleep would never run out.
    let mut every = tokio::time::interval(CARRY_TICK);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        // At each look, and when a carry has answered: a freed place is not left
        // empty until the next look.
        tokio::select! {
            _ = every.tick() => {}
            Some((group, version, answer)) = under_way.next(), if !under_way.is_empty() => {
                turns.ended(group, version, &answer);
            }
        }
        for (group, version) in turns.begin(this) {
            under_way.push(async move { (group, version, this.carry_group(group).await) });
        }
    }
}

impl<S: LeaseSource, T: ReplicaTransport + Clone + 'static> GroupRoutedLog<S, T> {
    /// Whether a carry of `group` is pending: this node holds the group under agreed
    /// sets, the group has work, the task that carries is running, and no carry has
    /// ended yet at the group's present lease version. A group has work where
    /// earlier sets are left, or where this node's own copy does not vouch for the
    /// group's epoch; on a store that has not got its fences yet nothing pends, since
    /// no carry runs there to end it.
    ///
    /// "Ended" is any answer, a refusal too. A carry that is refused for good, with
    /// the members of an earlier set gone, would otherwise hold the sweep's heal of
    /// the group for good, and the keys the sweep can still heal one by one would be
    /// healed by nobody. So the sweep stands back for a group's first carry at a
    /// version and goes on as it does without one once that has answered, while the
    /// task tries again.
    ///
    /// Cheap, and never waits: the sweep asks it of a group at a time.
    #[must_use]
    pub fn carry_pending(&self, group: GroupId) -> bool {
        if !self.carry_task.load(SeqCst) {
            return false;
        }
        let Some(held) = self.leases.held(group) else {
            return false;
        };
        let ended = {
            let carries = lock_or_recover(&self.carries);
            (carries.get(&group)).is_some_and(|kept| kept.version.as_ref() == Some(&held.version))
        };
        if ended {
            return false;
        }
        // A store that has not got its fences from the lease state is carried by
        // nobody (see `picks`): nothing pends there that a carry would end.
        let copy = lock_or_recover(&self.local_replicas);
        let vouches = || crate::custody::vouches_for(&copy.facts(group), held.epoch);
        copy.filled() && (held.chained || !vouches())
    }

    /// Whether the task that carries this store's groups runs.
    #[cfg(test)]
    pub(crate) fn carry_task_runs(&self) -> bool {
        self.carry_task.load(SeqCst)
    }

    /// The groups to carry now, at most `room` of them, each with the lease version
    /// it is picked at: held by this node, with work, not under way (`busy`), not
    /// done at their version and not waiting. Groups that were never tried at their
    /// version go first: their carry is what the sweep still stands back for. Then
    /// those whose wait is over, the one that has been ready longest first; taken by
    /// their numbers, enough groups that are refused for good would keep a higher
    /// one from ever being tried again. The answers of groups this node no longer
    /// holds are let go of, and their waits.
    ///
    /// A store that has not got its fences from the lease state yet carries nothing:
    /// its copy can neither vouch nor take the fence, and every group would be
    /// refused and made to wait.
    ///
    /// The lease state, the answers and the copy are locked one after the other and
    /// never one inside another: the copy's writers ask the lease state under the
    /// copy's lock.
    fn picks(
        &self,
        waits: &mut Waits,
        busy: &BTreeSet<GroupId>,
        room: usize,
    ) -> Vec<(GroupId, LeaseVersion)> {
        let held: BTreeMap<GroupId, Held> = (0..NUM_GROUPS)
            .filter_map(|group| Some((group, self.leases.held(group)?)))
            .collect();
        self.keep_carry_status(|group| held.contains_key(&group));
        waits.0.retain(|group, _| held.contains_key(group));
        let unvouched: BTreeSet<GroupId> = {
            let copy = lock_or_recover(&self.local_replicas);
            if !copy.filled() {
                return Vec::new();
            }
            let stands = |group, epoch| crate::custody::vouches_for(&copy.facts(group), epoch);
            let unchained = held.iter().filter(|(_, held)| !held.chained);
            let lacking = unchained.filter(|(group, held)| !stands(**group, held.epoch));
            lacking.map(|(group, _)| *group).collect()
        };
        let now = Instant::now();
        let (mut fresh, mut again) = (Vec::new(), Vec::new());
        let carries = lock_or_recover(&self.carries);
        for (group, held) in held {
            let work = held.chained || unvouched.contains(&group);
            let done = (carries.get(&group)).is_some_and(|kept| kept.done_at(&held.version));
            if !work || done || busy.contains(&group) {
                continue;
            }
            match waits.at(group, &held.version) {
                Some(wait) if now < wait.until => {}
                Some(wait) => again.push((wait.until, group, held.version)),
                None => fresh.push((group, held.version)),
            }
        }
        again.sort_by_key(|(until, group, _)| (*until, *group));
        fresh.extend(
            again
                .into_iter()
                .map(|(_, group, version)| (group, version)),
        );
        fresh.truncate(room);
        fresh
    }

    /// One look and what it began, carried one group after the other to the end,
    /// with each answer booked: the task's own picking and booking, for a caller that
    /// drives the carries by hand. What it leaves out is that the task runs its
    /// carries side by side and fills a place as soon as it is free.
    #[cfg(test)]
    pub(super) async fn carry_pass(&self, turns: &mut Turns) -> Vec<(GroupId, Carry)> {
        let mut answers = Vec::new();
        for (group, version) in turns.begin(self) {
            let answer = self.carry_group(group).await;
            turns.ended(group, version, &answer);
            answers.push((group, answer));
        }
        answers
    }
}
