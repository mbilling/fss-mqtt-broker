//! A group's log is replaced when its replica set changes under the same lease, and the
//! new one recovers every key from the copies. The old one gives out no offset from then
//! on, and what it has under way for a key is acknowledged before the new one reads that
//! key or not at all: it gives out offsets, and tags, that the new one gives out as well
//! (ADR 0094 D8).

use super::*;
use mqtt_storage::repl::{DurabilityTier, ReplError};
use tokio::sync::watch;

const HELD: &[u8] = b"under way";

/// Whether `op` is one the tests hold back: the append of [`HELD`], and every removal.
fn held(op: &ReplOp) -> bool {
    match op {
        ReplOp::Append { record, .. } => record == HELD,
        ReplOp::Remove { .. } => true,
        ReplOp::Truncate { .. } => false,
    }
}

/// An owner and two followers. The owner's own writes go through a writer, as on a node,
/// and both the writer and the followers hold the append of [`HELD`], and any removal,
/// until released.
struct Rig {
    log: GroupRoutedLog<FixedLease, Arc<PeerReplicaTransport>>,
    placement: Arc<RwLock<Placement>>,
    owner: Arc<Mutex<ReplicaState>>,
    f1: Arc<Mutex<ReplicaState>>,
    key: String,
    release: watch::Sender<bool>,
}

impl Rig {
    fn start() -> Self {
        let mut p = Placement::new(nid("owner"), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let key = format!("q/{}", owned_group_and_client(&p).1 .0);
        let states = || Arc::new(Mutex::new(ReplicaState::new()));
        let (owner, f1, f2) = (states(), states(), states());
        for state in [&owner, &f1, &f2] {
            stamp_current(state, &p);
        }
        let placement = Arc::new(RwLock::new(p));
        // Longer than a replaced log is waited for: an append held back here is not
        // given up by its own deliveries first.
        let transport = Arc::new(PeerReplicaTransport::with_timeout(
            std::time::Duration::from_mins(1),
        ));
        let (release, released) = watch::channel(false);
        for (name, state) in [("f1", &f1), ("f2", &f2)] {
            let (tx, mut rx) = mpsc::unbounded_channel();
            transport.register(nid(name), tx);
            let (on, frames) = mpsc::unbounded_channel();
            let released = released.clone();
            tokio::spawn(async move {
                while let Some(frame) = rx.recv().await {
                    if matches!(&frame, PeerMessage::Replicate { op, .. } if held(op)) {
                        let (on, mut released) = (on.clone(), released.clone());
                        tokio::spawn(async move {
                            let _ = released.wait_for(|open| *open).await;
                            let _ = on.send(frame);
                        });
                    } else if on.send(frame).is_err() {
                        break;
                    }
                }
            });
            spawn_follower(transport.clone(), state.clone(), frames);
        }
        let (writer, mut queued) = mpsc::unbounded_channel::<crate::cluster_log::DurableWrite>();
        let store = owner.clone();
        tokio::spawn(async move {
            while let Some((epoch, op, reply)) = queued.recv().await {
                if held(&op) {
                    let (store, mut released) = (store.clone(), released.clone());
                    tokio::spawn(async move {
                        let _ = released.wait_for(|open| *open).await;
                        let stored = store.lock().unwrap().apply(epoch, &op);
                        reply.send(stored);
                    });
                } else {
                    let stored = store.lock().unwrap().apply(epoch, &op);
                    reply.send(stored);
                }
            }
        });
        let log = GroupRoutedLog::new(
            nid("owner"),
            placement.clone(),
            transport,
            FixedLease(1),
            owner.clone(),
        )
        .with_owner_writer(Arc::new(vec![writer]));
        Self {
            log,
            placement,
            owner,
            f1,
            key,
            release,
        }
    }

    /// Gossip buries `f2`: the group's set is the owner and `f1` from now on, under the
    /// same lease, and both are caught up for it.
    fn bury_f2(&self) {
        let mut p = self.placement.write().unwrap();
        p.observe(&nid("f2"), MemberState::Dead, "f2:7000", None);
        for state in [&self.owner, &self.f1] {
            stamp_current(state, &p);
        }
    }

    async fn append(&self, record: &[u8]) -> Result<u64, ReplError> {
        self.log.append(&self.key, record.to_vec()).await
    }

    /// The log as the group's present log serves it.
    async fn records(&self) -> Vec<String> {
        let entries = self.log.read(&self.key, 0, 10).await.unwrap();
        let text = |record: &[u8]| String::from_utf8_lossy(record).into_owned();
        entries.iter().map(|e| text(&e.record)).collect()
    }

    /// What `copy` holds at `offset`.
    fn at(&self, copy: &Arc<Mutex<ReplicaState>>, offset: u64) -> Option<String> {
        let entries = copy.lock().unwrap().entries(&self.key);
        let entry = entries.into_iter().find(|e| e.offset == offset)?;
        Some(String::from_utf8_lossy(&entry.record).into_owned())
    }
}

/// Whoever still holds a group's log after it was replaced gets no offset from it. It
/// used to give out the next one, which the new log had given out too, under the same
/// tag: both callers were acknowledged and one record was written over the other.
#[tokio::test]
async fn a_replaced_log_takes_no_append() {
    let c = Rig::start();
    assert!(matches!(c.append(b"one").await, Ok(1)));
    let old = c.log.log_for_key(&c.key, true).await.unwrap();

    c.bury_f2();
    assert!(matches!(c.append(b"new").await, Ok(2)));

    let late = old.append(&c.key, b"late".to_vec()).await;
    assert!(
        late.is_err(),
        "the replaced log acknowledged {late:?}; offset 2 holds another record"
    );
    assert_eq!(c.records().await, ["one", "new"]);
    for copy in [&c.owner, &c.f1] {
        assert_eq!(c.at(copy, 2).as_deref(), Some("new"));
    }
}

/// An append that was under way on the old log when the group got a new one, and whose
/// replicas do not answer, is not acknowledged. The new log waits for it, then recovers
/// without it, since no copy holds it, and gives its offset to the next record. When the
/// held-up writes went through after that, the old log used to count their answers and
/// acknowledge a record that the copies no longer hold, or that had replaced the new
/// log's.
#[tokio::test(start_paused = true)]
async fn an_append_still_under_way_when_the_new_log_reads_is_not_acknowledged() {
    let c = Rig::start();
    assert!(matches!(c.append(b"one").await, Ok(1)));
    let old = c.log.log_for_key(&c.key, true).await.unwrap();
    let pending = old
        .submit_tiered(&c.key, HELD.to_vec(), DurabilityTier::Quorum)
        .await;
    let under_way = tokio::spawn(pending);

    c.bury_f2();
    assert!(matches!(c.append(b"new").await, Ok(2)));

    c.release.send(true).unwrap();
    let late = under_way.await.unwrap();
    assert!(
        late.is_err(),
        "the replaced log acknowledged {late:?}; offset 2 holds another record"
    );
    assert_eq!(c.records().await, ["one", "new"]);
    for copy in [&c.owner, &c.f1] {
        assert_eq!(c.at(copy, 2).as_deref(), Some("new"));
    }
}

/// An append under way on the old log that resolves while the new log waits for it is
/// acknowledged, and the new log has it: it reads the copies only afterwards. Refusing
/// every append that a new log overtakes would lose those nobody sends again, a Will
/// for one.
#[tokio::test(start_paused = true)]
async fn an_append_under_way_is_waited_for_and_kept() {
    let c = Rig::start();
    assert!(matches!(c.append(b"one").await, Ok(1)));
    let old = c.log.log_for_key(&c.key, true).await.unwrap();
    let pending = old
        .submit_tiered(&c.key, HELD.to_vec(), DurabilityTier::Quorum)
        .await;
    let under_way = tokio::spawn(pending);

    c.bury_f2();
    let (next, ()) = tokio::join!(c.append(b"new"), async {
        // The new log is waiting for the append by now, or about to.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        c.release.send(true).unwrap();
    });
    assert!(matches!(under_way.await.unwrap(), Ok(2)));
    assert!(matches!(next, Ok(3)), "{next:?}");
    assert_eq!(c.records().await, ["one", "under way", "new"]);
    for copy in [&c.owner, &c.f1] {
        assert_eq!(c.at(copy, 2).as_deref(), Some("under way"));
        assert_eq!(c.at(copy, 3).as_deref(), Some("new"));
    }
}

/// A removal that was under way on the old log is made again on the new one. The new
/// log read the key from copies the removal had not reached yet and wrote it back, so a
/// queue its session had discarded was there again.
#[tokio::test(start_paused = true)]
async fn a_removal_under_way_on_a_replaced_log_is_made_on_the_new_one() {
    let c = Rig::start();
    assert!(matches!(c.append(b"one").await, Ok(1)));

    let (removed, ()) = tokio::join!(c.log.remove(&c.key), async {
        // The removal is held at the copies by now, or about to be.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        c.bury_f2();
        assert_eq!(c.records().await, ["one"], "the new log read it back");
        c.release.send(true).unwrap();
    });
    assert!(removed.is_ok(), "{removed:?}");
    assert!(c.records().await.is_empty());
    for copy in [&c.owner, &c.f1] {
        assert_eq!(c.at(copy, 1), None);
    }
}
