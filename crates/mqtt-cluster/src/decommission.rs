//! The decommission drain ([ADR 0043](../../../docs/adr/0043-elastic-cluster-resize.md)
//! P3): making a node's **voluntary** departure lossless before it leaves.
//!
//! Pulling a node's plug is crash semantics — the survivors recover from their
//! replicas, and anything whose only copy was on the dead node is gone. A
//! decommission must be better than that: it *waits* until every key this node
//! holds is content-complete on the replica set each group will have **after**
//! the departure, and only then hands control to the ordinary graceful-shutdown
//! leave ([ADR 0019](../../../docs/adr/0019-graceful-shutdown.md)), whose SWIM
//! departure triggers voter demotion ([ADR 0021](../../../docs/adr/0021-bounded-lease-voters.md))
//! and the eager migration of the moved groups (0043 P2).
//!
//! The drain cannot push data itself: a non-owner writing entries at old epochs
//! would be fenced by any replica that has seen newer appends, and minting
//! epochs is the owner's privilege. So each round it **verifies** its stored
//! copy of every key against every member of the key's post-departure replica
//! set (plain recovery reads), and for each shortfall asks the key's group
//! **owner** to re-commit the key to that one node
//! ([`ReplicaCatchUpTo`](crate::peer::PeerMessage::ReplicaCatchUpTo), proto 5 —
//! the targeted sibling of P1's catch-up). Rounds repeat until nothing falls
//! short; live writes landing mid-round are the owner's ordinary quorum
//! business and are re-verified next round.
//!
//! Under agreed replica sets ([ADR 0094](../../../docs/adr/0094-agreed-replica-sets.md))
//! none of that hand-off happens. A node's copies move when the lease leader moves
//! the group's set off it, and the new holder carries the group; a copy handed to a
//! node the set does not name would be refused its next write. The drain then only
//! **waits**, until no group may still name the node: none whose present set or
//! chain names it, none with the entry from before the arming still standing, and
//! none with a member the lease state has no usable name for.
//!
//! **Interruptible by construction**: the drain mutates nothing on this node —
//! a crash (or an operator's second signal) mid-drain simply is a crash, and
//! the survivors recover exactly as for any death. Progress is observable via
//! [`DrainStatus`] (surfaced on the health endpoint).

use crate::cluster_log::{ReplicaState, ReplicaTransport};
use crate::placement::{group_of_key, Placement};
use crate::repl_net::PeerReplicaTransport;
use crate::NodeId;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

/// Delay between drain rounds: long enough for the owners' targeted re-commits
/// (and any concurrent P1 catch-up traffic) to land, short enough that a
/// routine decommission completes in seconds.
const ROUND_DELAY: Duration = Duration::from_secs(1);

/// Observable decommission progress (ADR 0043 P3), surfaced by the health
/// endpoint so an operator can watch the drain instead of guessing.
#[derive(Debug, Default)]
pub struct DrainStatus {
    /// Set once a drain has been requested on this node.
    pub active: AtomicBool,
    /// `(key, successor)` pairs still falling short of content-complete, as of
    /// the last completed round. Under agreed sets (ADR 0094): the groups whose
    /// sets may still name this node.
    pub pending: AtomicUsize,
    /// Completed verification rounds.
    pub rounds: AtomicU64,
    /// Set when the drain verified everything: the node may now leave.
    pub complete: AtomicBool,
}

/// The decommission drain for one node. Runs beside normal service; see the
/// module docs for the protocol.
pub struct Drain {
    // (Debug below is manual: the catch-up source is a trait object.)
    node: NodeId,
    placement: Arc<RwLock<Placement>>,
    transport: Arc<PeerReplicaTransport>,
    replicas: Arc<Mutex<ReplicaState>>,
    source: Option<Arc<dyn crate::durable_plane::CatchUpSource>>,
    /// Whether the node's lease state holds agreed sets, asked of the state itself
    /// ([`Drain::with_lease_armed`]).
    lease_armed: Option<ArmedProbe>,
    status: Arc<DrainStatus>,
}

/// Whether a lease state is armed, asked at each call.
type ArmedProbe = Arc<dyn Fn() -> bool + Send + Sync>;

/// The groups a lease state holds an agreed set for.
type AgreedGroups = std::collections::BTreeSet<crate::lease_raft::GroupId>;

impl std::fmt::Debug for Drain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Drain")
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}

impl Drain {
    /// Assemble a drain over the durable plane's shared handles. `source` serves
    /// the targeted re-commit locally for groups this node itself owns (the same
    /// seam inbound `ReplicaCatchUpTo` requests use).
    #[must_use]
    pub fn new(
        node: NodeId,
        placement: Arc<RwLock<Placement>>,
        transport: Arc<PeerReplicaTransport>,
        replicas: Arc<Mutex<ReplicaState>>,
        source: Option<Arc<dyn crate::durable_plane::CatchUpSource>>,
    ) -> Self {
        Self {
            node,
            placement,
            transport,
            replicas,
            source,
            lease_armed: None,
            status: Arc::new(DrainStatus::default()),
        }
    }

    /// Let the drain ask the node's lease state itself whether it holds agreed sets
    /// (ADR 0094). Placement is given them by the driver, a tick after a start:
    /// without this, a drain begun in that tick on an armed node would take the sets
    /// for absent, and hand copies off or finish at once.
    #[must_use]
    pub fn with_lease_armed(mut self, armed: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        self.lease_armed = Some(Arc::new(armed));
        self
    }

    /// The observable progress handle (share with the health endpoint).
    #[must_use]
    pub fn status(&self) -> Arc<DrainStatus> {
        self.status.clone()
    }

    /// Run the drain to completion: verification rounds until every key this
    /// node holds is content-complete on its group's post-departure replica
    /// set, or under agreed sets (ADR 0094) until no group may still name this
    /// node. Returns when it is safe to leave. Never gives up on its own — an
    /// unreachable successor keeps the drain (honestly) pending, and the
    /// operator can always escalate to a plain shutdown (crash semantics).
    pub async fn run(&self) {
        self.status.active.store(true, Ordering::Release);
        loop {
            let pending = self.round().await;
            self.status.pending.store(pending, Ordering::Release);
            self.status.rounds.fetch_add(1, Ordering::Release);
            if pending == 0 {
                self.status.complete.store(true, Ordering::Release);
                tracing::info!(
                    rounds = self.status.rounds.load(Ordering::Acquire),
                    "decommission drain complete: every held key is content-complete \
                     on its post-departure replica set, or under agreed sets no set \
                     and no chain names this node (ADR 0043 P3, ADR 0094)"
                );
                return;
            }
            tracing::info!(
                pending,
                "decommission drain: hand-offs still short, or under agreed sets \
                 groups that may still name this node; retrying"
            );
            tokio::time::sleep(ROUND_DELAY).await;
        }
    }

    /// One verification round. For every key this node stores: read each member
    /// of the key's post-departure replica set and check **content
    /// sufficiency** (below); ask the group owner for a targeted re-commit
    /// wherever it falls short. Returns the number of `(key, successor)` pairs
    /// still short.
    ///
    /// Under agreed sets (ADR 0094) a round reads nobody and asks for nothing for a
    /// group the lease state holds a set for: it counts the groups that may still
    /// name this node (`named_by_agreed_sets`). A group the state holds no set for
    /// has no lease there and is not under agreed sets: a key of it that this node
    /// holds is verified and handed off as above, and counted until it is there.
    ///
    /// Content sufficiency of a successor's copy against ours: its truncation
    /// watermark has reached ours (so a prefix we saw acked away can never be
    /// resurrected from a merge that no longer includes us), and every entry we
    /// hold is either at-or-below the successor's watermark (acked away there)
    /// or present in its log **with the same record bytes** — offset presence
    /// alone would bless a copy holding a different record at the same offset
    /// (audit #203 hardening; the epoch fencing makes such divergence
    /// quorum-improbable, but a drain about to DELETE the last local copy is
    /// exactly where "improbable" is not a verification). Keys this node does
    /// NOT store cannot lose anything by this node leaving and are not this
    /// drain's business.
    pub async fn round(&self) -> usize {
        // A single-member "cluster" has nowhere to hand data to: a solo
        // decommission is just a shutdown, and holding it hostage would help
        // nobody. The operator keeps the data dir.
        let solo = {
            let p = self
                .placement
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            p.member_count() <= 1
        };
        if solo {
            return 0;
        }
        // Under agreed sets: how many groups may still name this node, and the groups
        // the lease state holds a set for. A key of one of those is not handed off.
        let (mut pending, agreed) = self.named_by_agreed_sets().unwrap_or_default();

        let keys = self.lock_replicas().keys();
        for key in keys {
            let group = group_of_key(&key);
            if agreed.contains(&group) {
                continue;
            }
            let (successors, owner) = {
                let p = self
                    .placement
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // The owner gossip gives, beside the set gossip gives: this is the
                // drain of a state that is not armed (see `named_by_agreed_sets`).
                (
                    p.group_replica_set_without(group, &self.node),
                    p.gossip_owner(group),
                )
            };
            let (our_watermark, our_entries) = {
                let r = self.lock_replicas();
                (r.watermark(&key), r.epoch_entries(&key))
            };
            for successor in &successors {
                debug_assert_ne!(*successor, self.node);
                let sufficient = match self.transport.read_replica(successor, &key).await {
                    Some(theirs) => {
                        let their_records: std::collections::BTreeMap<u64, &[u8]> = theirs
                            .entries
                            .iter()
                            .map(|e| (e.offset, e.record.as_slice()))
                            .collect();
                        theirs.watermark >= our_watermark
                            && our_entries.iter().all(|e| {
                                e.offset <= theirs.watermark
                                    || their_records
                                        .get(&e.offset)
                                        .is_some_and(|r| *r == e.record.as_slice())
                            })
                    }
                    // Unreachable (no link / timed out): not verified this round.
                    None => false,
                };
                if sufficient {
                    continue;
                }
                pending += 1;
                if owner == self.node {
                    // We own the group: hand the key off ourselves.
                    if let Some(source) = &self.source {
                        source.catch_up_key_to(&key, successor).await;
                    }
                } else {
                    self.transport.request_catch_up_to(&owner, &key, successor);
                }
            }
        }
        pending
    }

    /// Under agreed sets (ADR 0094): how many groups may still name this node, and
    /// the groups the lease state holds a set for; `None` when the lease state is not
    /// armed.
    ///
    /// An armed node hands no copy of such a group off. Its copies move when the
    /// lease leader moves the sets, and each new holder carries the group; a hand-off
    /// would put a copy on a node the set does not name, whose writes the group's
    /// holder then refuses. So for those groups the drain reads no peer and asks for
    /// nothing: it waits until no set and no chain names the node.
    ///
    /// A group counts while its present set or a set of its chain names the node,
    /// while the entry from before the arming stands (a copy from before the arming
    /// can be one a takeover reads by its stamp, whoever holds it), and while one of
    /// its members has no usable name, in the present set or in a set of the chain:
    /// nobody can say that such a set does not name this node, and a drain is about
    /// to let the node's copies go.
    ///
    /// Where the lease state is armed and placement has not been given its sets yet,
    /// every group counts, and none is handed off: the sets are not known here, which
    /// is not absent.
    fn named_by_agreed_sets(&self) -> Option<(usize, AgreedGroups)> {
        // Asked before placement is locked: the lease state has a lock of its own.
        let lease_armed = self.lease_armed.as_ref().is_some_and(|armed| armed());
        let p = self
            .placement
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let groups = 0..crate::placement::NUM_GROUPS;
        if !p.is_armed() {
            return lease_armed.then(|| (groups.clone().count(), groups.collect()));
        }
        let names = |agreed: &crate::placement::AgreedGroup| {
            agreed.legacy.is_some()
                || agreed.unnamed > 0
                || agreed.earlier_unnamed > 0
                || agreed.named().contains(&self.node)
        };
        let agreed: AgreedGroups = groups.filter(|g| p.agreed(*g).is_some()).collect();
        let counts = |g: &&crate::lease_raft::GroupId| p.agreed(**g).is_some_and(names);
        Some((agreed.iter().filter(counts).count(), agreed))
    }

    fn lock_replicas(&self) -> std::sync::MutexGuard<'_, ReplicaState> {
        self.replicas
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::Drain;
    use crate::cluster_log::{ReplOp, ReplicaState};
    use crate::cluster_store::{GroupRoutedLog, LeaseSource};
    use crate::lease_raft::GroupId;
    use crate::peer::PeerMessage;
    use crate::placement::{Placement, DEFAULT_REPLICAS, NUM_GROUPS};
    use crate::repl_net::PeerReplicaTransport;
    use crate::swim::MemberState;
    use crate::NodeId;
    use async_trait::async_trait;
    use std::sync::{Arc, Mutex, RwLock};
    use std::time::{Duration, Instant};
    use tokio::sync::mpsc;

    fn nid(s: &str) -> NodeId {
        NodeId(s.to_string())
    }

    /// A key of `group`.
    fn key_of(group: GroupId) -> String {
        let mut keys = (0..100_000).map(|i| format!("q/k{i}"));
        let found = keys.find(|key| crate::placement::group_of_key(key) == group);
        found.expect("a key of the group")
    }

    #[derive(Debug)]
    struct FixedLease(u64);

    #[async_trait]
    impl LeaseSource for FixedLease {
        async fn epoch_for(&self, _group: GroupId) -> Result<u64, mqtt_storage::repl::ReplError> {
            Ok(self.0)
        }
    }

    /// A successor node: applies replication frames into its state and answers
    /// recovery reads from it — the wire behaviour of a real plane, in-process.
    fn spawn_successor(
        transport: Arc<PeerReplicaTransport>,
        state: Arc<Mutex<ReplicaState>>,
        mut rx: mpsc::UnboundedReceiver<PeerMessage>,
    ) {
        tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                match msg {
                    PeerMessage::Replicate {
                        req_id, epoch, op, ..
                    } => {
                        let accepted = state.lock().unwrap().apply(epoch, &op);
                        transport.complete_ack(req_id, accepted);
                    }
                    PeerMessage::ReplicaRead { req_id, key } => {
                        let (watermark, complete, entries) = {
                            let s = state.lock().unwrap();
                            (
                                s.watermark(&key),
                                s.complete(&key),
                                s.epoch_entries(&key)
                                    .into_iter()
                                    .map(|e| crate::peer::ReplicaEntryWire {
                                        offset: e.offset,
                                        epoch: e.epoch,
                                        seq: e.seq,
                                        record: e.record,
                                    })
                                    .collect(),
                            )
                        };
                        transport.complete_read(req_id, watermark, complete, entries);
                    }
                    _ => {}
                }
            }
        });
    }

    /// Under agreed sets the drain hands nothing off and reads no peer: it waits
    /// while a group's present set or a set of its chain names the node, while the
    /// entry from before the arming stands, and while a set has a member without a
    /// usable name. Once the sets have moved off the node it is done. Disarmed, it
    /// is the drain that reads its successors again.
    #[tokio::test(start_paused = true)]
    async fn an_armed_drain_waits_while_a_set_or_chain_names_the_node_and_sends_nothing() {
        use crate::placement::AgreedGroup;
        let (leaver, succ) = (nid("leaver"), nid("succ"));
        let mut p = Placement::new(leaver.clone(), DEFAULT_REPLICAS);
        p.observe(&succ, MemberState::Alive, "s:7000", None);
        let entry = |set: &[&NodeId]| AgreedGroup {
            epoch: 5,
            holder: set.first().map(|node| (*node).clone()),
            set: set.iter().map(|node| (*node).clone()).collect(),
            ..AgreedGroup::default()
        };
        let elsewhere = || entry(&[&succ]);
        let view = std::collections::BTreeMap::from([
            (3, entry(&[&leaver, &succ])),
            (
                4,
                AgreedGroup {
                    earlier: [leaver.clone()].into(),
                    ..elsewhere()
                },
            ),
            (
                5,
                AgreedGroup {
                    legacy: Some(vec![succ.clone()]),
                    ..elsewhere()
                },
            ),
            (
                6,
                AgreedGroup {
                    unnamed: 1,
                    ..elsewhere()
                },
            ),
            (7, elsewhere()),
            (
                8,
                AgreedGroup {
                    earlier_unnamed: 1,
                    ..elsewhere()
                },
            ),
        ]);
        p.set_agreed(Some(view));
        let placement = Arc::new(RwLock::new(p));
        // A key the node holds, of a group with an agreed set: what a drain that hands
        // off would read its successor for.
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        let held = ReplOp::Append {
            key: key_of(7),
            offset: 1,
            seq: 1,
            record: b"m".to_vec(),
        };
        assert!(replicas.lock().unwrap().apply(1, &held));
        let transport = Arc::new(PeerReplicaTransport::new());
        let (tx, mut frames) = mpsc::unbounded_channel();
        transport.register(succ.clone(), tx);
        let drain = Drain::new(leaver, placement.clone(), transport, replicas, None);

        assert_eq!(drain.round().await, 5, "groups 3 to 6, and 8");
        assert!(frames.try_recv().is_err(), "an armed drain sent a frame");
        // The sets have moved off the node, and nothing else can name it.
        let moved = std::collections::BTreeMap::from([(3, elsewhere()), (7, elsewhere())]);
        placement.write().unwrap().set_agreed(Some(moved));
        assert_eq!(drain.round().await, 0);
        assert!(frames.try_recv().is_err());
        // Disarmed, the drain reads its successor for the key it holds.
        placement.write().unwrap().set_agreed(None);
        assert_eq!(drain.round().await, 1);
        assert!(matches!(
            frames.try_recv(),
            Ok(PeerMessage::ReplicaRead { .. })
        ));
    }

    /// In an armed state a group can be without an agreed set: the lease state holds
    /// no lease for it. A key of such a group is not under agreed sets, and a drain
    /// that let it go unverified would call itself complete over a copy nobody else
    /// is known to hold. The round verifies it against its successor as an unarmed
    /// drain does, and counts it until it is there.
    #[tokio::test(start_paused = true)]
    async fn an_armed_drain_still_verifies_a_key_of_a_group_without_an_agreed_set() {
        use crate::placement::AgreedGroup;
        let (leaver, succ) = (nid("leaver"), nid("succ"));
        let mut p = Placement::new(leaver.clone(), DEFAULT_REPLICAS);
        p.observe(&succ, MemberState::Alive, "s:7000", None);
        // One group has an agreed set, over the other node alone.
        let elsewhere = AgreedGroup {
            epoch: 5,
            holder: Some(succ.clone()),
            set: vec![succ.clone()],
            ..AgreedGroup::default()
        };
        p.set_agreed(Some([(7, elsewhere)].into()));
        let (agreed, loose) = (key_of(7), key_of(100));
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        for key in [&agreed, &loose] {
            let held = ReplOp::Append {
                key: key.clone(),
                offset: 1,
                seq: 1,
                record: b"m".to_vec(),
            };
            assert!(replicas.lock().unwrap().apply(1, &held));
        }
        let transport = Arc::new(PeerReplicaTransport::new());
        let (tx, mut frames) = mpsc::unbounded_channel();
        transport.register(succ, tx);
        let placement = Arc::new(RwLock::new(p));
        let drain = Drain::new(leaver, placement, transport, replicas, None);
        assert_eq!(drain.round().await, 1, "the key of the group without a set");
        let mut asked = std::collections::BTreeSet::new();
        while let Ok(frame) = frames.try_recv() {
            match frame {
                PeerMessage::ReplicaRead { key, .. }
                | PeerMessage::ReplicaCatchUpTo { key, .. } => asked.insert(key),
                other => panic!("an unexpected frame: {other:?}"),
            };
        }
        assert_eq!(asked, [loose].into());
    }

    /// Placement learns of the agreed sets from the driver, a tick after a start. A
    /// drain begun before that on an armed node asks the lease state itself: the
    /// sets are not known here yet, so every group may name the node, and nothing is
    /// read or handed off. Once the lease state is not armed, the drain is the one
    /// that reads its successors.
    #[tokio::test(start_paused = true)]
    async fn a_drain_begun_before_the_sets_are_pushed_waits_for_them() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let (leaver, succ) = (nid("leaver"), nid("succ"));
        let mut p = Placement::new(leaver.clone(), DEFAULT_REPLICAS);
        p.observe(&succ, MemberState::Alive, "s:7000", None);
        let placement = Arc::new(RwLock::new(p));
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        let held = ReplOp::Append {
            key: "q/c".into(),
            offset: 1,
            seq: 1,
            record: b"m".to_vec(),
        };
        assert!(replicas.lock().unwrap().apply(1, &held));
        let transport = Arc::new(PeerReplicaTransport::new());
        let (tx, mut frames) = mpsc::unbounded_channel();
        transport.register(succ, tx);
        let armed = Arc::new(AtomicBool::new(true));
        let probe = armed.clone();
        let drain = Drain::new(leaver, placement, transport, replicas, None)
            .with_lease_armed(move || probe.load(Ordering::SeqCst));
        let all = usize::try_from(NUM_GROUPS).unwrap();
        assert_eq!(drain.round().await, all);
        assert!(frames.try_recv().is_err(), "a frame was sent");
        armed.store(false, Ordering::SeqCst);
        assert_eq!(drain.round().await, 1);
        assert!(frames.try_recv().is_ok());
    }

    /// A solo node has nowhere to hand data to: the drain completes at once
    /// (a solo decommission is just a shutdown; the operator keeps the disk).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_solo_drain_completes_immediately() {
        let node = nid("solo");
        let placement = Arc::new(RwLock::new(Placement::new(node.clone(), DEFAULT_REPLICAS)));
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        replicas.lock().unwrap().apply(
            1,
            &ReplOp::Append {
                key: "q/c".into(),
                offset: 1,
                seq: 1,
                record: b"m".to_vec(),
            },
        );
        let drain = Drain::new(
            node,
            placement,
            Arc::new(PeerReplicaTransport::new()),
            replicas,
            None,
        );
        assert_eq!(drain.round().await, 0);
    }

    /// ADR 0043 P3, the drain protocol end to end at the store seam: a
    /// two-node ring where the leaver owns a truncated key the successor has
    /// nothing of. Round one finds the shortfall and hands the key off through
    /// the owner-side targeted re-commit; a later round verifies the successor
    /// holds every entry AND the truncation watermark, and reports clean.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_drain_hands_off_and_verifies_a_held_key() {
        let leaver = nid("leaver");
        let succ = nid("succ");
        // A key whose group the LEAVER owns in the two-node ring.
        let client = {
            let mut two = Placement::new(leaver.clone(), DEFAULT_REPLICAS);
            two.observe(&succ, MemberState::Alive, "s:7000", None);
            (0..100_000)
                .map(|i| format!("dc-{i}"))
                .find(|c| two.owner(c) == leaver)
                .expect("some client is owned by the leaver")
        };
        let qkey = format!("q/{client}");

        let mut p = Placement::new(leaver.clone(), DEFAULT_REPLICAS);
        p.observe(&succ, MemberState::Alive, "s:7000", None);
        let placement = Arc::new(RwLock::new(p));

        // The leaver's durable copy: entries 1..=3, offset 1 acked away.
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        {
            let mut r = replicas.lock().unwrap();
            for off in 1..=3u64 {
                assert!(r.apply(
                    1,
                    &ReplOp::Append {
                        key: qkey.clone(),
                        offset: off,
                        seq: off,
                        record: format!("m{off}").into_bytes(),
                    }
                ));
            }
            assert!(r.apply(
                1,
                &ReplOp::Truncate {
                    key: qkey.clone(),
                    up_to: 1
                }
            ));
            // Its boot sweep stamped it long ago — the recovery anchor.
            let stamps: Vec<_> = (0..NUM_GROUPS)
                .map(|g| (g, placement.read().unwrap().group_replica_set(g)))
                .collect();
            r.mark_groups_current(&stamps);
        }

        // The successor, wired over the shared transport, starts EMPTY.
        let transport = Arc::new(PeerReplicaTransport::new());
        let succ_state = Arc::new(Mutex::new(ReplicaState::new()));
        let (tx, rx) = mpsc::unbounded_channel();
        transport.register(succ.clone(), tx);
        spawn_successor(transport.clone(), succ_state.clone(), rx);

        // The owner-side catch-up source: the real group-routed store.
        let source = Arc::new(GroupRoutedLog::new(
            leaver.clone(),
            placement.clone(),
            transport.clone(),
            FixedLease(1),
            replicas.clone(),
        ));

        let drain = Drain::new(leaver, placement, transport, replicas, Some(source));

        // The first round must find the successor short and ask the hand-off.
        assert!(
            drain.round().await > 0,
            "an empty successor cannot verify; the drain must have work"
        );
        // Rounds converge: the targeted re-commit lands and verification passes.
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if drain.round().await == 0 {
                break;
            }
            assert!(Instant::now() < deadline, "the drain never converged");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // The successor now holds the leaver's live entries AND its watermark:
        // nothing the leaver held can be lost or resurrected once it leaves.
        let s = succ_state.lock().unwrap();
        assert_eq!(
            s.entries(&qkey)
                .iter()
                .map(|e| e.offset)
                .collect::<Vec<_>>(),
            vec![2, 3],
            "the successor holds every live entry"
        );
        assert!(
            s.watermark(&qkey) >= 1,
            "the truncation watermark was handed off too (no resurrection)"
        );
    }

    /// Audit #203 hardening: offset presence is not verification. A successor
    /// holding a DIFFERENT record at the same offset used to pass the
    /// sufficiency check — and the drain would then let the last GOOD copy
    /// leave the cluster. Content must match byte-for-byte for an entry above
    /// the successor's watermark to count.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_successor_with_divergent_content_is_not_sufficient() {
        let leaver = nid("leaver");
        let succ = nid("succ");
        let mut p = Placement::new(leaver.clone(), DEFAULT_REPLICAS);
        p.observe(&succ, MemberState::Alive, "s:7000", None);
        let placement = Arc::new(RwLock::new(p));

        // The leaver's copy: one entry, "good".
        let qkey = "q/divergent-client".to_string();
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        assert!(replicas.lock().unwrap().apply(
            1,
            &ReplOp::Append {
                key: qkey.clone(),
                offset: 1,
                seq: 1,
                record: b"good".to_vec(),
            }
        ));

        // The successor answers reads with the SAME offset and watermark but
        // different bytes — the shape the epoch fencing makes improbable and a
        // pre-deletion verification must nonetheless refuse to bless.
        let transport = Arc::new(PeerReplicaTransport::new());
        let succ_state = Arc::new(Mutex::new(ReplicaState::new()));
        assert!(succ_state.lock().unwrap().apply(
            1,
            &ReplOp::Append {
                key: qkey.clone(),
                offset: 1,
                seq: 1,
                record: b"evil".to_vec(),
            }
        ));
        let (tx, rx) = mpsc::unbounded_channel();
        transport.register(succ.clone(), tx);
        spawn_successor(transport.clone(), succ_state.clone(), rx);

        let drain = Drain::new(leaver, placement, transport, replicas, None);
        assert!(
            drain.round().await > 0,
            "a successor with divergent content at a matching offset must be \
             found INSUFFICIENT — offset presence alone blessed it before"
        );
    }
}
