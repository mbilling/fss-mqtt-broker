//! ADR 0093: `K` hub loops ("data shards") on one node behind one [`HubTx`], each owning
//! the clients of disjoint placement groups.
//!
//! A publish is matched on its publisher's shard, the subscribers that shard owns are
//! delivered there, and the rest are handed to their shard as one
//! [`HubCommand::ShardDeliver`] per batch (the messages and their clients), whose durable
//! completions come back as one [`HubCommand::ShardDone`] (D3). What a shard matches the
//! other shards' clients against is their routing as each last published it (Amendment 4):
//! every shard keeps the filters, `$share` memberships and presence of the clients it owns,
//! and at the end of a dispatch batch in which they changed it publishes an immutable copy
//! of them to the node's [`RoutingBoard`]. A SUBACK, UNSUBACK or CONNACK waits for that
//! publication, so a publish that follows the answer, on any shard, is matched with the
//! change.
//!
//! A node with peers runs its shards too (Amendment 5, `peer_view`): shard 0 is the node's
//! face to its peers and tells the others what changed in its view of them, so every shard
//! forwards its own publishes; a forward's answer comes back to the shard its seq names; a
//! peer's forwards are spread over the shards by its node and its sending shard; and the
//! node's retained mutations are committed by shard 0.
//!
//! With one shard (the default, `node.hub_shards = 1`) nothing here runs: [`HubTx`] is
//! the loop's own sender, [`Hub::owns`] is always true, there is no board, nothing is
//! published and no answer waits.

use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError, RwLock};

use bytes::Bytes;
use mqtt_codec::QoS;
use mqtt_core::{AppProperties, ClientId, SharedSubscriptionTable, SubscriptionTable};
use tokio::sync::{mpsc, oneshot};
use tracing::debug;

use super::lanes::AppendGate;
use super::{min_qos, AttachOutcome, DurableOutcome, Hub, HubCommand};

/// The most shards a node may run (`MQTTD_HUB_SHARDS`): the width of
/// [`super::forwarding::PendingPublish::shard_outstanding`]'s bits, a byte (four until
/// ADR 0093 Amendment 3).
pub const MAX_SHARDS: usize = 8;

/// ADR 0093 D3, the per-pair credit's default (`node.hub_handoff_inflight`): how many
/// gated hand-offs one shard may owe another an answer for before the origin stops
/// taking its publishers' commands. In ADR 0091 D6's form it is a time: at about 10 µs a
/// dispatch on the target, 16,384 hand-offs are some 0.16 s of its queue, a sixth of
/// the 1 s stall budget, so a hand-off's pending entry is answered long before the
/// bound would evict it; and by Little's law a round trip of 0.2 s lets 16,384 in flight
/// carry 80,000 crossing messages a second, above what one m6i.8xlarge pair deals across.
pub const DEFAULT_HANDOFF_INFLIGHT: u32 = 16_384;

/// ADR 0093 Amendment 4: how far apart a shard under constant churn spaces its routing
/// publications, in copies: after a copy that took `c`, the next waits until `9c` has
/// passed, so copying takes at most about a tenth of the loop's time. A copy is
/// proportional to the shard's own tables (`crates/mqtt-core/benches/routing_copy.rs`:
/// about 5 ms for 10,000 device subscriptions), so without the spacing a shard with a
/// large table that changes every batch would spend its time copying.
const PUBLISH_SPACING: u32 = 9;

/// ADR 0093 Amendment 4: the routing of the clients one shard owns, as that shard last
/// published it: their ordinary filters, and their `$share` memberships with each member's
/// presence. The other shards match their publishes against it and own nothing else about
/// those clients.
#[derive(Debug, Default)]
pub struct RoutingPartition {
    pub(super) table: SubscriptionTable,
    pub(super) shared: SharedSubscriptionTable,
    /// Whether the shard's last counted session scan was complete when this partition
    /// was built (stress seed 6). Completeness travels with the filters it describes,
    /// so shard 0 never advertises "complete" over a partition that lacks what the
    /// scan materialised. Default `false`: a shard that has not published is not
    /// known to be complete.
    pub(super) scans_complete: bool,
}

/// ADR 0093 Amendment 4: where the shards of one node publish their routing partitions.
///
/// A shard writes its own cell at the end of a dispatch batch in which its routing changed,
/// then bumps the version. A shard about to match a publish compares the version with the
/// one it last read and reloads the other cells only when it moved, so the common case is
/// one atomic load. A cell is replaced, never edited: a shard reading an old partition
/// keeps it whole until it reloads. A partition replaced in a cell or in a shard's view is
/// handed to the board's reaper thread, so freeing it, which costs about half what copying
/// it did, falls on no shard's loop and on no lock. The reaper's queue, one for the node,
/// holds [`REAPER_QUEUE`] partitions per shard of it: when it is full, the reaper is
/// behind and the shard frees the partition itself (`mqttd_hub_routing_free_inline_total`),
/// so memory holds at most that many old copies queued, and the one being freed.
#[derive(Debug)]
pub struct RoutingBoard {
    cells: Box<[RwLock<Arc<RoutingPartition>>]>,
    version: AtomicU64,
    /// Each shard's session count as of its last publication, for the node-wide
    /// `max_sessions` quota (ADR 0041 T4).
    sessions: Box<[AtomicUsize]>,
    reaper: std::sync::mpsc::SyncSender<Arc<RoutingPartition>>,
    /// ADR 0093 Amendment 5: one bit per shard, set once its interest is authoritative
    /// (its boot scan has landed). Shard 0 gossips the node's interest only with all set.
    authoritative: AtomicU32,
    /// One bit per shard, set while its routing view is settling: a takeover window, a
    /// session scan in flight, no complete scan yet. A publish on any shard can match a
    /// session that is still on its way to another.
    settling: AtomicU32,
    /// One bit per shard, set while its takeover is open: its window armed, or a scan
    /// it started still materialising sessions.
    takeover: AtomicU32,
    /// One bit per shard, set while it may hold a fresh subscription's retained window
    /// (#219): shard 0 sends a committed value only to those. Set before the
    /// subscription's replay reads the node's retained store, cleared at the sweep.
    windows: AtomicU32,
    /// A shard other than 0 stored a retained value with an expiry in the node's one
    /// store: shard 0, which reaps it, looks.
    retained_may_expire: std::sync::atomic::AtomicBool,
    /// Each shard's last value of each [`NodeGauge`].
    gauges: Box<[[AtomicUsize; NODE_GAUGES]]>,
    /// Each shard's inherited-session scans: the number of the latest started, and of
    /// the latest that landed complete under the ownership that held when it started.
    /// A forward held for a takeover waits for every shard's (ADR 0093 Amendment 5).
    scans: Box<[[AtomicU64; 2]]>,
}

/// The gauges a node reports as one figure over its shards (ADR 0093 Amendment 5): each
/// shard writes its own value and sets the gauge to the node's, so the series does not
/// flip between shards.
#[derive(Debug, Clone, Copy)]
pub(super) enum NodeGauge {
    Sessions,
    Subscriptions,
    Inflight,
    BacklogBytes,
    AppendLaneJobs,
    PendingPublishes,
    PendingBytes,
    ForwardsInFlight,
    RetainedTombstones,
    Quarantined,
    AwaitingSettle,
    HeldForUnreachable,
    // The largest over the shards, not the sum.
    BacklogBytesMax,
    UnsettledTakeover,
    UnsettledScan,
    UnsettledScanIncomplete,
    UnsettledInterest,
    UnsettledMesh,
}

/// How many [`NodeGauge`]s there are.
const NODE_GAUGES: usize = 18;
const _: () = assert!(NodeGauge::UnsettledMesh as usize + 1 == NODE_GAUGES);

impl NodeGauge {
    /// Whether the node's figure is the largest shard's rather than their sum.
    fn is_max(self) -> bool {
        matches!(
            self,
            Self::BacklogBytesMax
                | Self::UnsettledTakeover
                | Self::UnsettledScan
                | Self::UnsettledScanIncomplete
                | Self::UnsettledInterest
                | Self::UnsettledMesh
        )
    }
}

/// How many replaced partitions per shard of the node the reaper's one queue holds before
/// a shard frees one itself (ADR 0093 Amendment 4).
const REAPER_QUEUE: usize = 2;

impl RoutingBoard {
    /// A board for a node of `shards` shards, every partition empty, with its reaper
    /// thread, which ends with the board.
    ///
    /// # Panics
    ///
    /// When the reaper thread cannot be started, at the node's start.
    #[must_use]
    pub fn new(shards: usize) -> Arc<Self> {
        let (board, freed) = Self::unreaped(shards);
        std::thread::Builder::new()
            .name("mqttd-routing-reaper".to_string())
            .spawn(move || while freed.recv().is_ok() {})
            .expect("the routing reaper thread starts");
        board
    }

    /// A board whose reaper is the returned receiver, drained by whoever holds it.
    fn unreaped(shards: usize) -> (Arc<Self>, std::sync::mpsc::Receiver<Arc<RoutingPartition>>) {
        let (reaper, freed) =
            std::sync::mpsc::sync_channel::<Arc<RoutingPartition>>(REAPER_QUEUE * shards.max(1));
        let board = Arc::new(Self {
            cells: (0..shards).map(|_| RwLock::new(Arc::default())).collect(),
            version: AtomicU64::new(0),
            sessions: (0..shards).map(|_| AtomicUsize::new(0)).collect(),
            reaper,
            authoritative: AtomicU32::new(0),
            settling: AtomicU32::new(0),
            takeover: AtomicU32::new(0),
            windows: AtomicU32::new(0),
            retained_may_expire: std::sync::atomic::AtomicBool::new(false),
            gauges: (0..shards)
                .map(|_| std::array::from_fn(|_| AtomicUsize::new(0)))
                .collect(),
            scans: (0..shards)
                .map(|_| std::array::from_fn(|_| AtomicU64::new(0)))
                .collect(),
        });
        (board, freed)
    }

    /// Hand `partition` to the reaper. With the reaper's queue full, or the reaper gone, the
    /// caller lets go of it here; `false` says that this freed it (it held the last
    /// reference), so a shard loop paid for the free.
    fn reap(&self, partition: Arc<RoutingPartition>) -> bool {
        match self.reaper.try_send(partition) {
            Ok(()) => true,
            Err(
                std::sync::mpsc::TrySendError::Full(partition)
                | std::sync::mpsc::TrySendError::Disconnected(partition),
            ) => {
                // Two shards letting go of the same partition at once could both read a
                // count of two; `into_inner` hands it to exactly one of them, so the free
                // is counted once, on the loop that made it.
                match Arc::into_inner(partition) {
                    Some(last) => {
                        drop(last);
                        false
                    }
                    None => true,
                }
            }
        }
    }

    /// Publish shard `shard`'s partition; `false` when the one it replaced was freed here,
    /// the reaper being behind or gone.
    fn publish(&self, shard: usize, partition: RoutingPartition, sessions: usize) -> bool {
        let mut reaped = true;
        if let Some(cell) = self.cells.get(shard) {
            let old = std::mem::replace(
                &mut *cell.write().unwrap_or_else(PoisonError::into_inner),
                Arc::new(partition),
            );
            // Outside the lock, and off this loop unless the reaper is behind.
            reaped = self.reap(old);
        }
        if let Some(count) = self.sessions.get(shard) {
            count.store(sessions, Ordering::Relaxed);
        }
        // Release: a shard that reads the new version sees the cell it was bumped for.
        self.version.fetch_add(1, Ordering::Release);
        reaped
    }

    fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    fn partition(&self, shard: usize) -> Arc<RoutingPartition> {
        self.cells.get(shard).map_or_else(Arc::default, |cell| {
            cell.read().unwrap_or_else(PoisonError::into_inner).clone()
        })
    }

    /// Shard `shard`'s interest is authoritative (ADR 0093 Amendment 5).
    pub(super) fn mark_authoritative(&self, shard: usize) {
        self.authoritative.fetch_or(1 << shard, Ordering::Release);
    }

    /// Whether every shard's interest is authoritative.
    pub(super) fn all_authoritative(&self) -> bool {
        self.authoritative.load(Ordering::Acquire) == self.every_shard()
    }

    /// Record whether shard `shard`'s routing view is settling (ADR 0093 Amendment 5).
    pub(super) fn set_settling(&self, shard: usize, settling: bool) {
        if settling {
            self.settling.fetch_or(1 << shard, Ordering::Release);
        } else {
            self.settling.fetch_and(!(1 << shard), Ordering::Release);
        }
    }

    /// Whether a shard other than `shard` is settling.
    pub(super) fn others_settling(&self, shard: usize) -> bool {
        self.settling.load(Ordering::Acquire) & !(1 << shard) != 0
    }

    /// Record whether shard `shard`'s takeover is open (ADR 0093 Amendment 5).
    pub(super) fn set_takeover(&self, shard: usize, open: bool) {
        if open {
            self.takeover.fetch_or(1 << shard, Ordering::Release);
        } else {
            self.takeover.fetch_and(!(1 << shard), Ordering::Release);
        }
    }

    /// Whether a shard other than `shard` has its takeover open.
    pub(super) fn others_in_takeover(&self, shard: usize) -> bool {
        self.takeover.load(Ordering::Acquire) & !(1 << shard) != 0
    }

    /// Record shard `shard`'s value of `gauge` and return the node's (ADR 0093
    /// Amendment 5).
    fn node_gauge(&self, shard: usize, gauge: NodeGauge, own: usize) -> usize {
        let at = gauge as usize;
        if let Some(cells) = self.gauges.get(shard) {
            cells[at].store(own, Ordering::Relaxed);
        }
        let values = self
            .gauges
            .iter()
            .map(|cells| cells[at].load(Ordering::Relaxed));
        if gauge.is_max() {
            values.max().unwrap_or(own)
        } else {
            values.sum()
        }
    }

    /// Record whether shard `shard` may hold retained windows.
    fn set_windows(&self, shard: usize, open: bool) {
        if open {
            self.windows.fetch_or(1 << shard, Ordering::SeqCst);
        } else {
            self.windows.fetch_and(!(1 << shard), Ordering::SeqCst);
        }
    }

    /// Whether shard `shard` may hold retained windows.
    fn has_windows(&self, shard: usize) -> bool {
        self.windows.load(Ordering::SeqCst) & (1 << shard) != 0
    }

    /// Shard `shard` started scan number `n` (`at = 0`) or landed it complete (`at = 1`).
    fn note_scan(&self, shard: usize, at: usize, n: u64) {
        if let Some(cells) = self.scans.get(shard) {
            cells[at].fetch_max(n, Ordering::Release);
        }
    }

    /// The number of the latest scan every shard has started.
    fn scans_started(&self) -> Box<[u64]> {
        self.scans
            .iter()
            .map(|cells| cells[0].load(Ordering::Acquire))
            .collect()
    }

    /// Whether every shard but `shard` has landed a complete scan numbered above what it
    /// had started at `started`.
    fn others_landed_after(&self, shard: usize, started: &[u64]) -> bool {
        self.scans.iter().enumerate().all(|(k, cells)| {
            k == shard
                || started
                    .get(k)
                    .is_none_or(|before| cells[1].load(Ordering::Acquire) > *before)
        })
    }

    /// One bit for each of the node's shards.
    fn every_shard(&self) -> u32 {
        (1u32 << self.cells.len()) - 1
    }

    fn sessions_besides(&self, shard: usize) -> usize {
        self.sessions
            .iter()
            .enumerate()
            .filter(|(k, _)| *k != shard)
            .map(|(_, count)| count.load(Ordering::Relaxed))
            .sum()
    }
}

/// An answer that waits for its shard's next publication (ADR 0093 Amendment 4): the
/// connection writes the SUBACK, UNSUBACK or CONNACK it carries only once every shard
/// can match with the change it reports.
#[derive(Debug)]
pub(super) enum AfterPublish {
    Subscribe(oneshot::Sender<Vec<bool>>, Vec<bool>),
    Unsubscribe(oneshot::Sender<Vec<Option<QoS>>>, Vec<Option<QoS>>),
    Attach(oneshot::Sender<AttachOutcome>, AttachOutcome),
}

/// An [`AfterPublish`] waiting since `since`.
#[derive(Debug)]
pub(super) struct Waiting {
    since: std::time::Instant,
    answer: AfterPublish,
}

impl AfterPublish {
    /// A dropped receiver is a connection that has gone; the change stands either way.
    fn send(self) {
        match self {
            Self::Subscribe(tx, verdicts) => {
                let _ = tx.send(verdicts);
            }
            Self::Unsubscribe(tx, answer) => {
                let _ = tx.send(answer);
            }
            Self::Attach(tx, outcome) => {
                let _ = tx.send(outcome);
            }
        }
    }
}

/// The shard that owns `client`: its placement group (ADR 0007 §1), folded onto the
/// node's shards. Every shard and every connection computes the same answer from the
/// client id alone.
#[must_use]
pub fn shard_of(client: &str, shards: usize) -> usize {
    if shards <= 1 {
        return 0;
    }
    let group = mqtt_cluster::placement::group_of(client);
    let shards = u64::try_from(shards).unwrap_or(u64::MAX);
    usize::try_from(group % shards).unwrap_or(0)
}

/// Where a shard's tag sits in the ids it issues: the top bits of every publish id and
/// forward seq of a shard of more than one (`set_shards`).
const SHARD_TAG_SHIFT: u32 = 60;

/// The shard a peer's forwards are handled on (ADR 0093 Amendment 5): its node's place,
/// plus `lane`, the shard of that node that sent an acknowledged one. A retransmission
/// carries the same seq, so it reaches the window that saw the original, and one
/// publisher's forwards — all sent by one shard of its node — keep their order. One shard
/// handles all of a node's unacknowledged forwards.
#[must_use]
pub fn peer_shard(node: &mqtt_cluster::NodeId, lane: u64, shards: usize) -> usize {
    if shards <= 1 {
        return 0;
    }
    let base = mqtt_cluster::placement::group_of(&node.0);
    let shards = u64::try_from(shards).unwrap_or(u64::MAX);
    usize::try_from(base.wrapping_add(lane) % shards).unwrap_or(0)
}

/// The shard that sent a forward this node is answered for: its seq's tag
/// (`set_shards`). A tag past the last shard — a seq from a previous life of the node with
/// more shards, which nobody here waits for — goes to the last, which finds nothing.
pub(super) fn issuing_shard(seq: u64, shards: usize) -> usize {
    usize::try_from(seq >> SHARD_TAG_SHIFT).map_or(shards - 1, |s| s.min(shards - 1))
}

/// The sender connections and the rest of the node reach the hub by (ADR 0092 T5).
///
/// One shard: the loop's own channel, nothing in between. Several: one channel per
/// shard, and each command goes to the shard that owns the client it names — a
/// connection pins itself to its client's shard after CONNECT ([`HubTx::pin`]), so its
/// sends cost one branch more than the channel's. A command that names no client goes
/// to the first shard; one every shard must see is sent to each; one that carries an
/// answer every shard must give is joined.
#[derive(Clone, Debug)]
pub struct HubTx(Inner);

#[derive(Clone, Debug)]
enum Inner {
    One(mpsc::UnboundedSender<HubCommand>),
    Sharded(Arc<[mpsc::UnboundedSender<HubCommand>]>),
}

impl From<mpsc::UnboundedSender<HubCommand>> for HubTx {
    fn from(tx: mpsc::UnboundedSender<HubCommand>) -> Self {
        Self(Inner::One(tx))
    }
}

/// Where one command goes.
enum Target {
    Shard(usize),
    All,
    Join,
}

impl HubTx {
    /// The senders of every shard, in shard order. One is the plain sender.
    ///
    /// # Panics
    ///
    /// With no sender at all: a hub has at least one shard.
    #[must_use]
    pub fn sharded(mut shards: Vec<mpsc::UnboundedSender<HubCommand>>) -> Self {
        assert!(!shards.is_empty(), "a hub has at least one shard");
        if shards.len() == 1 {
            return Self(Inner::One(shards.remove(0)));
        }
        Self(Inner::Sharded(shards.into()))
    }

    /// How many shards this sender reaches.
    #[must_use]
    pub fn shards(&self) -> usize {
        match &self.0 {
            Inner::One(_) => 1,
            Inner::Sharded(s) => s.len(),
        }
    }

    /// The sender of `client`'s shard alone: what a connection uses once it knows who
    /// it is, so nothing on its message path routes.
    #[must_use]
    pub fn pin(&self, client: &ClientId) -> Self {
        match &self.0 {
            Inner::One(_) => self.clone(),
            Inner::Sharded(s) => Self(Inner::One(s[shard_of(&client.0, s.len())].clone())),
        }
    }

    /// The sender of shard `i` alone (the last shard for an `i` past the end).
    #[must_use]
    pub fn shard(&self, i: usize) -> Self {
        match &self.0 {
            Inner::One(_) => self.clone(),
            Inner::Sharded(s) => Self(Inner::One(s[i.min(s.len() - 1)].clone())),
        }
    }

    /// Whether the hub has gone: any shard's loop dropped its receiver.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        match &self.0 {
            Inner::One(tx) => tx.is_closed(),
            Inner::Sharded(s) => s.iter().any(mpsc::UnboundedSender::is_closed),
        }
    }

    /// Send one command to the shard that must dispatch it. Fails only when the hub is
    /// gone, as the channel's own `send` does.
    ///
    /// # Errors
    ///
    /// The command, when its shard's loop has gone.
    #[allow(clippy::result_large_err)] // the channel's own error: the command handed back
    pub fn send(&self, cmd: HubCommand) -> Result<(), mpsc::error::SendError<HubCommand>> {
        let shards = match &self.0 {
            Inner::One(tx) => return tx.send(cmd),
            Inner::Sharded(s) => s,
        };
        let target = match cmd.route() {
            Route::Client(client) => Target::Shard(shard_of(&client.0, shards.len())),
            Route::Peer(node, lane) => Target::Shard(peer_shard(node, lane, shards.len())),
            Route::Issuer(seq) => Target::Shard(issuing_shard(seq, shards.len())),
            Route::First => Target::Shard(0),
            Route::All => Target::All,
            Route::Join => Target::Join,
        };
        match target {
            Target::Shard(i) => shards[i].send(cmd),
            Target::All => {
                for tx in &shards[1..] {
                    match cmd.duplicate() {
                        Some(copy) => tx.send(copy)?,
                        None => break,
                    }
                }
                shards[0].send(cmd)
            }
            Target::Join => join(shards, cmd),
        }
    }
}

/// Send a command every shard must answer, and answer its sender once all have —
/// or never, when a shard's answer is lost, so a dead shard reads as a dead hub.
/// Without a runtime to wait on, the first shard answers alone.
#[allow(clippy::result_large_err)] // the channel's own error
fn join(
    shards: &[mpsc::UnboundedSender<HubCommand>],
    cmd: HubCommand,
) -> Result<(), mpsc::error::SendError<HubCommand>> {
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return shards[0].send(cmd);
    };
    match cmd {
        HubCommand::Ping { reply } => fan(
            &handle,
            shards,
            reply,
            |reply| HubCommand::Ping { reply },
            |_: Vec<()>| (),
        ),
        HubCommand::Flush { reply } => fan(
            &handle,
            shards,
            reply,
            |reply| HubCommand::Flush { reply },
            |_: Vec<()>| (),
        ),
        HubCommand::Drained { reply } => fan(
            &handle,
            shards,
            reply,
            |reply| HubCommand::Drained { reply },
            |evicted: Vec<u64>| evicted.iter().sum(),
        ),
        other => shards[0].send(other),
    }
}

#[allow(clippy::result_large_err)] // the channel's own error
fn fan<T, R>(
    handle: &tokio::runtime::Handle,
    shards: &[mpsc::UnboundedSender<HubCommand>],
    reply: oneshot::Sender<R>,
    make: impl Fn(oneshot::Sender<T>) -> HubCommand,
    fold: impl FnOnce(Vec<T>) -> R + Send + 'static,
) -> Result<(), mpsc::error::SendError<HubCommand>>
where
    T: Send + 'static,
    R: Send + 'static,
{
    let mut waits = Vec::with_capacity(shards.len());
    for tx in shards {
        let (t, r) = oneshot::channel();
        tx.send(make(t))?;
        waits.push(r);
    }
    handle.spawn(async move {
        let mut answers = Vec::with_capacity(waits.len());
        for w in waits {
            let Ok(v) = w.await else {
                // A shard that never answers: the sender's wait ends as a dropped
                // reply, which is what /livez takes as "not live".
                return;
            };
            answers.push(v);
        }
        let _ = reply.send(fold(answers));
    });
    Ok(())
}

/// Which shard a command belongs to.
enum Route<'a> {
    /// The shard that owns this client.
    Client(&'a ClientId),
    /// A peer's forward (ADR 0093 Amendment 5): its node, and the shard of that node
    /// that sent it (an acknowledged forward's seq says which; 0 for one that is not).
    Peer(&'a mqtt_cluster::NodeId, u64),
    /// The answer to a forward this node sent: the shard its seq names.
    Issuer(u64),
    /// The first shard: nothing about the command names a client.
    First,
    /// Every shard, each its own copy.
    All,
    /// Every shard, and one answer from all of them.
    Join,
}

impl HubCommand {
    fn route(&self) -> Route<'_> {
        match self {
            Self::Attach { client, .. }
            | Self::Subscribe { client, .. }
            | Self::Unsubscribe { client, .. }
            | Self::PubAck { client, .. }
            | Self::PubAcks { client, .. }
            | Self::PubRec { client, .. }
            | Self::PubComp { client, .. }
            | Self::Detach { client, .. }
            | Self::Evict { client, .. }
            | Self::Qos2OpDone { client, .. }
            | Self::ReplayPageDone { client, .. }
            | Self::PkidBlockReserved { client, .. }
            | Self::RemoteSharedDeliver { client, .. }
            | Self::RemoteSharedDeliverAcked { client, .. } => Route::Client(client),
            Self::RemotePublishAcked { node, seq, .. } => Route::Peer(node, seq >> SHARD_TAG_SHIFT),
            Self::RemotePublish { node, .. } => Route::Peer(node, 0),
            Self::RemotePublishAck { seq, .. } | Self::RemotePublishVerdict { seq, .. } => {
                Route::Issuer(*seq)
            }
            Self::SessionRecovered { pending, .. } => Route::Client(&pending.client),
            Self::AppendDone { job, .. } => Route::Client(&job.client),
            Self::Publish {
                publisher: Some(client),
                ..
            } => Route::Client(client),
            Self::PublishBatch(batch) => batch.original.route(),
            Self::RuleDerived(derived) => derived.publish.route(),
            Self::SetQuotas(_)
            | Self::SetBrownout { .. }
            | Self::AttachAuthorizer(_)
            | Self::AttachRules(_)
            | Self::SweepIdentities(_)
            | Self::Draining => Route::All,
            Self::Ping { .. } | Self::Flush { .. } | Self::Drained { .. } => Route::Join,
            #[cfg(test)]
            Self::Ordered(inner) => inner.route(),
            _ => Route::First,
        }
    }

    /// A copy of a command every shard must see; `None` for one that cannot be copied.
    fn duplicate(&self) -> Option<Self> {
        match self {
            Self::SetQuotas(q) => Some(Self::SetQuotas(*q)),
            Self::SetBrownout { axis, on } => Some(Self::SetBrownout {
                axis: *axis,
                on: *on,
            }),
            Self::AttachAuthorizer(w) => {
                Some(Self::AttachAuthorizer(super::AuthzWatch(w.0.clone())))
            }
            Self::AttachRules(r) => Some(Self::AttachRules(r.clone())),
            Self::SweepIdentities(p) => Some(Self::SweepIdentities(p.clone())),
            Self::Draining => Some(Self::Draining),
            _ => None,
        }
    }
}

/// One subscriber a publish was handed to its shard for.
#[derive(Debug)]
pub enum ShardTarget {
    /// An ordinary subscriber: its shard computes the delivery terms from the filters
    /// it holds for it, and skips it if it has unsubscribed since the match.
    Ordinary(ClientId),
    /// A `$share` member the origin's dealing chose, at the already-downgraded `QoS`.
    Shared {
        /// The chosen member.
        client: ClientId,
        /// `min(publish QoS, granted)`.
        qos: QoS,
        /// The group's cursor hash on the origin (`shared_cursor_hash`): which group to
        /// place the delivery with again if the member is gone (ADR 0093 Amendment 5).
        key_hash: u64,
        /// The members this delivery was already placed with, this one included when it
        /// is a re-placement: what a placement after this one must not try again, so two
        /// members gone in one routing gap are tried once each. Empty for a first deal.
        tried: Vec<(Option<mqtt_cluster::NodeId>, ClientId)>,
    },
    /// An ordinary subscriber a settle-window re-delivery found (ADR 0093 Amendment 5):
    /// delivered only if its session is offline, or was resumed since the publish was
    /// made, as the origin's own re-delivery chooses (#1011).
    Replay {
        /// The subscriber.
        client: ClientId,
        /// When the publish was made.
        since: tokio::time::Instant,
    },
}

impl ShardTarget {
    fn client(&self) -> &ClientId {
        match self {
            Self::Ordinary(c) | Self::Shared { client: c, .. } | Self::Replay { client: c, .. } => {
                c
            }
        }
    }
}

/// A publish matched on one shard, handed to another for the subscribers it owns
/// ([`HubCommand::ShardDeliver`]). Boxed in the command: once per cross-shard message,
/// and it must not size every queued command (#835).
#[derive(Debug)]
pub struct ShardDeliver {
    /// The shard the publish entered on, where its pending entry lives.
    pub origin: u8,
    /// The origin's pending publish, when the publisher waits for an acknowledgement,
    /// or (with [`HANDOFF_GATE`] set) the origin's gate for a peer's forward or a
    /// re-delivery (ADR 0093 Amendment 5): answered with one [`HubCommand::ShardDone`]
    /// once every delivery here has settled.
    /// `None` for a `QoS` 0 publish, a Will or a peer's unanswered forward.
    pub gate: Option<u64>,
    /// The publish a copy comes from when it is a peer's forward, as the forward named it
    /// (#784): recorded with every copy queued here, as the receiving shard records its
    /// own. `None` for this node's publishes, whose identity is the origin's pending id.
    pub from: Option<mqtt_storage::PublishOrigin>,
    /// A re-route or re-delivery (#784): a session already holding the publish is skipped.
    pub replay: bool,
    /// The broker's own `$SYS` message (ADR 0084): delivered to the sessions connected
    /// now, kept for none.
    pub live_only: bool,
    /// Destination topic.
    pub topic: String,
    /// Application payload.
    pub payload: Bytes,
    /// The publish `QoS` (each ordinary subscriber receives `min(qos, granted)`).
    pub qos: QoS,
    /// Whether the publish carried RETAIN (Retain As Published, #198).
    pub retain: bool,
    /// The publisher's Message Expiry Interval, in seconds.
    pub message_expiry: Option<u32>,
    /// The publisher's forwardable MQTT 5 application properties (ADR 0030).
    pub app: AppProperties,
    /// The subscribers this shard owns.
    pub targets: Vec<ShardTarget>,
    /// ADR 0093 D3: an ungated publish's ingress credit (ADR 0082 T3), released once
    /// this shard has dispatched it; a gated publish's stays on its pending entry until
    /// the last shard answers.
    pub credit: Option<crate::ingress::IngressPermit>,
}

/// The bit that marks a hand-off's gate as one of the origin's [`GateHandoff`]s rather
/// than a pending publish (ADR 0093 Amendment 5). Pending ids stay below it.
pub(super) const HANDOFF_GATE: u64 = 1 << 63;

/// What a hand-off gate answers (ADR 0093 Amendment 5).
#[derive(Debug, Clone)]
pub(super) enum HandoffFor {
    /// A peer's acknowledged forward: the peer is answered once every shard has.
    Peer {
        node: mqtt_cluster::NodeId,
        seq: u64,
    },
    /// A settle-window re-delivery of this shard's pending publish `id`: its
    /// acknowledgement waits for it, and a session it reached is the evidence a local
    /// one is.
    Redelivery { id: u64 },
}

/// How one publish's hand-offs are gated ([`Hub::flush_handoffs`]).
struct HandoffGate {
    /// The id the target answers: the pending publish's, or one of this shard's gates.
    id: Option<u64>,
    /// What one of this shard's gates answers, when `id` is one.
    what: Option<HandoffFor>,
    /// The publish a copy comes from, when not this node's own pending publish.
    from: Option<mqtt_storage::PublishOrigin>,
    /// A re-route or re-delivery (#784).
    replay: bool,
    /// The broker's own `$SYS` message.
    live_only: bool,
}

/// A hand-off gate this shard issued, and the shards that still owe their answer.
#[derive(Debug)]
pub(super) struct GateHandoff {
    what: HandoffFor,
    /// One bit per shard.
    outstanding: u8,
}

impl ShardDeliver {
    /// The gate its deliveries here are made under: answered to the origin when it waits,
    /// recorded under a peer's forward's identity when it is one (ADR 0093 Amendment 5),
    /// live-only for the broker's `$SYS`.
    fn append_gate(&self) -> AppendGate {
        match self.gate {
            _ if self.live_only => AppendGate::LiveOnly,
            Some(id) if id & HANDOFF_GATE != 0 => AppendGate::ShardPeer {
                origin: self.origin,
                id,
                from: self.from.clone(),
                replay: self.replay,
            },
            Some(id) => AppendGate::Shard {
                origin: self.origin,
                id,
            },
            None => AppendGate::None,
        }
    }
}

/// The hand-offs one shard owes another from one of its dispatch batches, sent as one
/// [`HubCommand::ShardDeliver`] at the batch's end (ADR 0093 D3): the target is woken
/// once per batch, not once per message.
#[derive(Debug)]
pub struct ShardBatch {
    /// The shard the publishes entered on.
    pub origin: u8,
    /// The publishes, in dispatch order.
    pub messages: Vec<ShardDeliver>,
}

/// One settled hand-off, answered to its origin in a [`HubCommand::ShardDone`].
#[derive(Debug, Clone)]
pub struct ShardAnswer {
    /// The pending publish on the origin shard.
    pub id: u64,
    /// What its deliveries on the answering shard came to.
    pub outcome: DurableOutcome,
    /// Whether a subscriber there took it (fan-out evidence, as a peer's `Reached`).
    pub reached: bool,
    /// The `$share` members it was dealt that were gone by the time it arrived. The
    /// origin places each delivery again (ADR 0093 Amendment 5), as a peer's member-gone
    /// answer is placed.
    pub gone: Vec<GoneMember>,
}

/// A `$share` member a hand-off was dealt to that was gone when it arrived
/// ([`ShardAnswer::gone`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GoneMember {
    /// The group's cursor hash on the origin.
    pub key_hash: u64,
    /// The member.
    pub client: ClientId,
    /// The delivery's `QoS`.
    pub qos: QoS,
    /// The members the delivery was already placed with (see [`ShardTarget::Shared`]).
    pub tried: Vec<(Option<mqtt_cluster::NodeId>, ClientId)>,
}

/// ADR 0093 D4, the second arm (`node.hub_handoff_wake = "remote"`): where a shard's
/// batches are left for it without waking it from the sender's worker — a wake issued
/// by a running task puts the woken task in that worker's LIFO slot, to run next on it
/// behind the sender, which is how the prototype's pair took turns on one worker — and
/// the mailman, a thread of the node's own, wakes it instead: a wake from outside the
/// runtime goes through its injection queue to an idle worker.
#[derive(Debug, Default)]
pub struct ShardMailbox {
    queue: std::sync::Mutex<Vec<HubCommand>>,
    notify: tokio::sync::Notify,
}

impl ShardMailbox {
    /// Leave a command for the shard, waking nobody.
    pub(super) fn post(&self, cmd: HubCommand) {
        self.queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(cmd);
    }

    /// Everything posted since the last take, in order.
    pub(super) fn take(&self) -> Vec<HubCommand> {
        let mut queue = self
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if queue.is_empty() {
            Vec::new()
        } else {
            std::mem::take(&mut *queue)
        }
    }
}

/// Wait until the mailman wakes shard `shard`'s mailbox; forever when there is none.
pub(super) async fn mailbox_wake(boxes: Option<&[ShardMailbox]>, shard: u8) {
    match boxes.and_then(|b| b.get(usize::from(shard))) {
        Some(mailbox) => mailbox.notify.notified().await,
        None => std::future::pending().await,
    }
}

/// Start the mailman: a thread that wakes shard `k` of `mailboxes` for every `k` sent
/// to it, and ends when every sender is gone.
///
/// # Panics
///
/// When the thread cannot be started, at the node's start.
#[must_use]
pub fn spawn_mailman(mailboxes: Arc<[ShardMailbox]>) -> std::sync::mpsc::Sender<u8> {
    let (tx, rx) = std::sync::mpsc::channel::<u8>();
    std::thread::Builder::new()
        .name("mqttd-hub-mailman".to_string())
        .spawn(move || {
            while let Ok(k) = rx.recv() {
                if let Some(mailbox) = mailboxes.get(usize::from(k)) {
                    mailbox.notify.notify_one();
                }
            }
        })
        .expect("the hub mailman thread starts");
    tx
}

/// The receiving shard's aggregate for one [`ShardDeliver`] (what
/// [`super::lanes::RemoteAppendGate`] is for a peer's forward): the appends and held
/// deliveries still unsettled before the origin can be answered.
#[derive(Debug)]
pub(super) struct ShardGate {
    /// The shard to answer.
    origin: u8,
    /// Obligations still unresolved.
    awaiting: usize,
    /// The composed outcome so far ([`DurableOutcome::and`] precedence).
    worst: DurableOutcome,
    /// Whether a subscriber here took the message.
    reached: bool,
    /// The `$share` members it was dealt that were gone.
    gone: Vec<GoneMember>,
}

impl Hub {
    /// Make this loop shard `shard` of `txs.len()`, with every shard's sender (its own
    /// included) for the hand-offs and the node's routing board (Amendment 4). One sender
    /// leaves the hub as it was.
    ///
    /// # Panics
    ///
    /// When `shard` is not an index into `txs`, or there are more than [`MAX_SHARDS`].
    pub fn set_shards(
        &mut self,
        shard: u8,
        txs: Vec<mpsc::UnboundedSender<HubCommand>>,
        board: &Arc<RoutingBoard>,
    ) {
        assert!(
            usize::from(shard) < txs.len() && txs.len() <= MAX_SHARDS,
            "shard {shard} of {} (at most {MAX_SHARDS})",
            txs.len()
        );
        self.shard = shard;
        self.shard_count = u8::try_from(txs.len()).expect("at most MAX_SHARDS");
        // ADR 0093 Amendment 4: with more than one shard, the node's board is where this
        // shard publishes its clients' routing and reads the others'.
        if txs.len() > 1 {
            self.routing_board = Some(board.clone());
            self.foreign_routing = (0..txs.len()).map(|_| Arc::default()).collect();
        }
        // ADR 0093 D3: one batch of hand-offs and one of answers per shard, and the
        // per-pair count of hand-offs still owed an answer.
        self.handoff_batches = (0..txs.len()).map(|_| Vec::new()).collect();
        self.shard_done_batches = (0..txs.len()).map(|_| Vec::new()).collect();
        self.handoff_inflight = vec![0; txs.len()];
        self.shard_txs = txs;
        if self.shard_count > 1 {
            // A publish's identity on the node is `(node, id)` (#784), recorded with
            // every copy a session queues: each shard issues from its own range, the
            // shard in the top bits, so two shards never mint the same id.
            let low = (1u64 << SHARD_TAG_SHIFT) - 1;
            let tag = u64::from(shard) << SHARD_TAG_SHIFT;
            self.publish_ids = (self.publish_ids & low) | tag;
            self.forward_seq = (self.forward_seq & low) | tag;
        }
    }

    /// ADR 0093 D3: the per-pair credit's cap (`node.hub_handoff_inflight`), see
    /// [`DEFAULT_HANDOFF_INFLIGHT`]. `0` means no cap.
    pub fn set_handoff_inflight_cap(&mut self, cap: u32) {
        self.handoff_inflight_cap = cap;
    }

    /// ADR 0093 Amendment 3: the queue depth from which this loop yields every
    /// [`super::HUB_YIELD_EVERY_DEEP`] commands (`node.hub_yield_deep`). `0` turns the
    /// rule off.
    pub fn set_hub_yield_deep(&mut self, deep: u32) {
        self.yield_deep = usize::try_from(deep).unwrap_or(usize::MAX);
    }

    /// Whether a target shard is at its hand-off cap, so this loop's data lane waits
    /// (ADR 0093 D3). Never with one shard or no cap.
    pub(super) fn handoff_gated(&self) -> bool {
        self.shard_count > 1
            && self.handoff_inflight_cap > 0
            && self
                .handoff_inflight
                .iter()
                .any(|&owed| owed >= self.handoff_inflight_cap)
    }

    /// ADR 0093 D4's second arm: every shard's mailbox and the mailman that wakes a shard
    /// for what was posted to it. Without this, a batch goes on the shard's channel and
    /// the wake is the sender's worker's.
    pub fn set_shard_mailboxes(
        &mut self,
        mailboxes: Arc<[ShardMailbox]>,
        mailman: std::sync::mpsc::Sender<u8>,
    ) {
        self.shard_mailboxes = Some(mailboxes);
        self.mailman = Some(mailman);
    }

    /// Which shard this loop is, and how many the node runs.
    #[must_use]
    pub fn shard(&self) -> (u8, u8) {
        (self.shard, self.shard_count)
    }

    /// Whether this shard owns `client`: its sessions, its in-flight state and its
    /// deliveries are here. Always, with one shard.
    #[inline]
    pub(super) fn owns(&self, client: &ClientId) -> bool {
        self.shard_count <= 1
            || shard_of(&client.0, usize::from(self.shard_count)) == usize::from(self.shard)
    }

    /// ADR 0093 Amendment 4: the routing of a client this shard owns changed (a filter,
    /// a `$share` membership, its presence). The shard publishes at the end of the batch.
    /// Nothing with one shard.
    pub(super) fn routing_changed(&mut self) {
        if self.routing_board.is_some() {
            self.routing_dirty = true;
        }
    }

    /// Send `answer`, or keep it until this shard has published the routing change it
    /// reports (ADR 0093 Amendment 4). Call [`routing_changed`](Self::routing_changed)
    /// first. With one shard, or with nothing unpublished, it goes now.
    pub(super) fn answer_after_publish(&mut self, answer: AfterPublish) {
        if self.routing_dirty {
            self.after_publish.push(Waiting {
                since: std::time::Instant::now(),
                answer,
            });
        } else {
            answer.send();
        }
    }

    /// The end of a dispatch batch (ADR 0093 Amendment 4): publish this shard's routing if
    /// it changed, then send the answers that waited for it. One publication a batch at
    /// most, however many changes the batch made, and under constant churn one in every
    /// [`PUBLISH_SPACING`] copies' worth of time: the answers wait for it meanwhile.
    /// `idle` (the loop is about to park, or a flush asks) publishes whatever the spacing.
    /// Nothing with one shard.
    pub(super) fn publish_routing(&mut self, idle: bool) {
        self.publish_settling();
        if self.routing_board.is_none() {
            return;
        }
        // ADR 0093 Amendment 5: the other shards' requests since the last batch, one
        // gossip of the node's interest for all of them.
        if std::mem::take(&mut self.gossip_due) {
            self.gossip_interest();
        }
        let Some(board) = &self.routing_board else {
            return;
        };
        // A change in the shard's scan completeness alone republishes too: shard 0
        // reads it from the partition (stress seed 6).
        if self.routing_dirty || self.partition_scans_complete != self.last_scan_complete {
            let spaced = self
                .routing_published_at
                .is_none_or(|at| at.elapsed() >= self.routing_copy_cost * PUBLISH_SPACING);
            if !idle && !spaced {
                return;
            }
            self.routing_dirty = false;
            self.partition_scans_complete = self.last_scan_complete;
            let started = std::time::Instant::now();
            let partition = RoutingPartition {
                table: self.table.clone(),
                shared: self.shared.clone(),
                scans_complete: self.last_scan_complete,
            };
            let reaped = board.publish(usize::from(self.shard), partition, self.session_count());
            let published = std::time::Instant::now();
            self.routing_copy_cost = published - started;
            self.routing_published_at = Some(published);
            if let Some(m) = &self.metrics {
                m.hub_routing_published(self.shard, self.routing_copy_cost.as_secs_f64());
                if !reaped {
                    m.hub_routing_freed_inline(self.shard, 1);
                }
            }
            #[cfg(test)]
            self.probe
                .routing_publications
                .fetch_add(1, Ordering::Relaxed);
        }
        for waiting in std::mem::take(&mut self.after_publish) {
            if let Some(m) = &self.metrics {
                m.hub_routing_answer_waited(self.shard, waiting.since.elapsed().as_secs_f64());
            }
            waiting.answer.send();
        }
        // ADR 0093 Amendment 5: shard 0 gossips the node's interest, and reads this shard's
        // change in what was just published.
        if self.gossip_owed {
            self.gossip_owed = false;
            if let Some(first) = self.shard_txs.first() {
                let _ = first.send(HubCommand::GossipInterest);
            }
        }
    }

    /// Tell the board whether this shard's routing view is settling, when that changed
    /// (ADR 0093 Amendment 5). Nothing with one shard.
    pub(super) fn publish_settling(&mut self) {
        let Some(board) = &self.routing_board else {
            return;
        };
        let settling = self.own_routing_settling();
        if settling != self.settling_published {
            board.set_settling(usize::from(self.shard), settling);
            self.settling_published = settling;
        }
        let takeover = self.takeover_reconcile_ticks > 0 || self.inherited_scan_inflight;
        if takeover != self.takeover_published {
            board.set_takeover(usize::from(self.shard), takeover);
            self.takeover_published = takeover;
        }
    }

    /// This shard's part of [`super::REHOME_CLOSES_PER_TICK`], the node's cap on the
    /// misplaced sessions closed a tick (ADR 0093 Amendment 5): an equal share, at least
    /// one. The whole cap with one shard.
    pub(super) fn rehome_closes_per_tick(&self) -> usize {
        (super::REHOME_CLOSES_PER_TICK / usize::from(self.shard_count.max(1))).max(1)
    }

    /// The node's figure of `gauge`, this shard's being `own`: its own with one shard
    /// (ADR 0093 Amendment 5).
    pub(super) fn node_gauge(&self, gauge: NodeGauge, own: usize) -> usize {
        self.routing_board.as_ref().map_or(own, |board| {
            board.node_gauge(usize::from(self.shard), gauge, own)
        })
    }

    /// As [`node_gauge`](Self::node_gauge) for a condition: true while any shard's is.
    pub(super) fn node_flag(&self, gauge: NodeGauge, own: bool) -> bool {
        self.node_gauge(gauge, usize::from(own)) > 0
    }

    /// This shard stored a retained value with an expiry: shard 0, which reaps the node's
    /// one store, is told on the board (ADR 0093 Amendment 5).
    pub(super) fn note_retained_may_expire(&mut self) {
        self.retained_may_expire = true;
        if let Some(board) = &self.routing_board {
            if self.shard != 0 {
                board
                    .retained_may_expire
                    .store(true, std::sync::atomic::Ordering::Release);
            }
        }
    }

    /// Whether another shard stored a retained value with an expiry since shard 0 last
    /// looked, clearing the flag. Never with one shard.
    pub(super) fn retained_may_expire_elsewhere(&self) -> bool {
        self.routing_board.as_ref().is_some_and(|board| {
            board
                .retained_may_expire
                .swap(false, std::sync::atomic::Ordering::AcqRel)
        })
    }

    /// This shard is about to open a fresh subscription's retained window (#219): the
    /// board says so before the subscription's replay reads the node's retained store, so
    /// a value shard 0 applies after that read is sent here (ADR 0093 Amendment 5).
    pub(super) fn note_retained_window_opening(&mut self) {
        if self.windows_published {
            return;
        }
        if let Some(board) = &self.routing_board {
            board.set_windows(usize::from(self.shard), true);
            self.windows_published = true;
        }
    }

    /// This shard's retained windows are all closed: shard 0 stops sending it values.
    pub(super) fn note_retained_windows_closed(&mut self) {
        if !self.windows_published || !self.retained_windows.is_empty() {
            return;
        }
        if let Some(board) = &self.routing_board {
            board.set_windows(usize::from(self.shard), false);
            self.windows_published = false;
        }
    }

    /// Whether shard `shard` may hold retained windows (ADR 0093 Amendment 5).
    pub(super) fn shard_has_retained_windows(&self, shard: usize) -> bool {
        self.routing_board
            .as_ref()
            .is_some_and(|board| board.has_windows(shard))
    }

    /// This shard started inherited-session scan `n` (`landed = false`), or landed it
    /// complete under the ownership that held when it started (ADR 0093 Amendment 5).
    pub(super) fn publish_scan(&self, n: u64, landed: bool) {
        if let Some(board) = &self.routing_board {
            board.note_scan(usize::from(self.shard), usize::from(landed), n);
        }
    }

    /// The scans every shard has started, for a forward held now: it is released once
    /// each shard has landed one started after (empty with one shard).
    pub(super) fn scans_started_everywhere(&self) -> Box<[u64]> {
        self.routing_board
            .as_ref()
            .map_or_else(|| Box::new([]) as Box<[u64]>, |board| board.scans_started())
    }

    /// Whether every other shard has landed a complete scan started after `started`
    /// ([`scans_started_everywhere`](Self::scans_started_everywhere)). Always with one
    /// shard.
    pub(super) fn others_scanned_since(&self, started: &[u64]) -> bool {
        self.routing_board
            .as_ref()
            .is_none_or(|board| board.others_landed_after(usize::from(self.shard), started))
    }

    /// Whether another shard's takeover is open (ADR 0093 Amendment 5): a session this
    /// shard's publishes match may still be on its way there. Never with one shard.
    pub(super) fn others_in_takeover(&self) -> bool {
        self.routing_board
            .as_ref()
            .is_some_and(|board| board.others_in_takeover(usize::from(self.shard)))
    }

    /// This shard's interest is authoritative: its boot scan landed (or the backstop ran
    /// out). With more than one shard the board says so for the node's gossip (ADR 0093
    /// Amendment 5).
    pub(super) fn note_interest_authoritative(&mut self) {
        self.interest_authoritative = true;
        if let Some(board) = &self.routing_board {
            board.mark_authoritative(usize::from(self.shard));
        }
    }

    /// Whether the node's interest is authoritative: this shard's, and every other
    /// shard's as the board says (ADR 0093 Amendment 5).
    pub(super) fn node_interest_authoritative(&self) -> bool {
        self.interest_authoritative
            && self
                .routing_board
                .as_ref()
                .is_none_or(|board| board.all_authoritative())
    }

    /// Whether every shard's last counted session scan was complete: this shard's, and
    /// every other shard's as its last published partition says (stress seed 6). Reads
    /// the partitions as last refreshed, so a caller pairing it with filters from the
    /// same refresh gets a flag that describes those filters.
    pub(super) fn scans_complete_as_read(&self) -> bool {
        let me = usize::from(self.shard);
        self.last_scan_complete
            && (self.routing_board.is_none()
                || self
                    .foreign_routing
                    .iter()
                    .enumerate()
                    .all(|(k, partition)| k == me || partition.scans_complete))
    }

    /// [`scans_complete_as_read`](Self::scans_complete_as_read) over a fresh read of
    /// the other shards' partitions.
    pub(super) fn node_scans_complete(&mut self) -> bool {
        self.refresh_foreign_routing();
        self.scans_complete_as_read()
    }

    /// Before a publish is matched (ADR 0093 Amendment 4): the other shards' routing as
    /// each last published it. One atomic load when nothing moved since the last call.
    pub(super) fn refresh_foreign_routing(&mut self) {
        let Some(board) = &self.routing_board else {
            return;
        };
        let version = board.version();
        if version == self.foreign_version {
            return;
        }
        self.foreign_version = version;
        let me = usize::from(self.shard);
        let mut inline = 0u64;
        for (k, slot) in self.foreign_routing.iter_mut().enumerate() {
            if k != me {
                let fresh = board.partition(k);
                if !Arc::ptr_eq(slot, &fresh) {
                    // Freed by the reaper, not by this shard's publish path, unless the
                    // reaper is behind.
                    if !board.reap(std::mem::replace(slot, fresh)) {
                        inline += 1;
                    }
                }
            }
        }
        if inline > 0 {
            if let Some(m) = &self.metrics {
                m.hub_routing_freed_inline(self.shard, inline);
            }
        }
    }

    /// The other shards' routing partitions (ADR 0093 Amendment 4), with each one's shard.
    /// Empty with one shard.
    pub(super) fn foreign_partitions(&self) -> impl Iterator<Item = (usize, &RoutingPartition)> {
        let me = usize::from(self.shard);
        self.foreign_routing
            .iter()
            .enumerate()
            .filter(move |(k, _)| *k != me)
            .map(|(k, partition)| (k, &**partition))
    }

    /// The node's session count for the `max_sessions` quota (ADR 0041 T4): this shard's,
    /// plus every other shard's as of its last publication.
    pub(super) fn node_session_count(&self) -> usize {
        self.session_count()
            + self
                .routing_board
                .as_ref()
                .map_or(0, |board| board.sessions_besides(usize::from(self.shard)))
    }

    /// A subscriber of the publish being dispatched that another shard owns.
    pub(super) fn hand_off(&mut self, target: ShardTarget) {
        self.handoff.push(target);
    }

    /// Put the subscribers collected by [`hand_off`](Self::hand_off) into their shards'
    /// batches — sent at the dispatch batch's end by
    /// [`flush_shard_batches`](Self::flush_shard_batches), ADR 0093 D3 — and owe the
    /// publisher's acknowledgement their answers when the publish is gated. A
    /// settle-window re-delivery hands off nothing: the other shard was told the
    /// publish once.
    #[allow(clippy::too_many_arguments)] // the publish's fields
    pub(super) fn flush_handoffs(
        &mut self,
        topic: &str,
        payload: &Bytes,
        qos: QoS,
        retain: bool,
        message_expiry: Option<u32>,
        app: &AppProperties,
        gate: &AppendGate,
    ) {
        if self.handoff.is_empty() {
            return;
        }
        let mut targets = std::mem::take(&mut self.handoff);
        let g = self.handoff_gate(gate);
        // Whom a gated publish's fan-out reached includes the sessions other shards hold,
        // so a re-delivery hands none of them a second copy (ADR 0093 Amendment 5).
        if let AppendGate::Pending(id) | AppendGate::Replay(id) = gate {
            let reached: Vec<ClientId> = targets
                .iter()
                .filter(|t| !matches!(t, ShardTarget::Shared { .. }))
                .map(|t| t.client().clone())
                .collect();
            self.pending_reached(*id, reached.into_iter());
        }
        let count = usize::from(self.shard_count);
        let me = usize::from(self.shard);
        for shard in (0..count).filter(|s| *s != me) {
            // Two shards: everything collected is the other shard's. More: its share.
            let batch = if count == 2 {
                std::mem::take(&mut targets)
            } else {
                let (mine, rest): (Vec<ShardTarget>, Vec<ShardTarget>) = targets
                    .into_iter()
                    .partition(|t| shard_of(&t.client().0, count) == shard);
                targets = rest;
                mine
            };
            if batch.is_empty() {
                continue;
            }
            let credit = self.owe_handoff_answer(&g, shard);
            if let Some(m) = &self.metrics {
                m.publish_forwarded("shard");
            }
            if let Some(pending) = self.handoff_batches.get_mut(shard) {
                pending.push(ShardDeliver {
                    origin: self.shard,
                    gate: g.id,
                    from: g.from.clone(),
                    replay: g.replay,
                    live_only: g.live_only,
                    topic: topic.to_string(),
                    payload: payload.clone(),
                    qos,
                    retain,
                    message_expiry,
                    app: app.clone(),
                    targets: batch,
                    credit,
                });
            }
        }
        if targets.capacity() > 0 && targets.is_empty() {
            self.handoff = targets;
        }
    }

    /// How a hand-off of a publish gated here by `gate` is gated (ADR 0093 Amendment 5).
    /// A peer's acknowledged forward is gated as a client's publish is — the peer is
    /// answered once every shard has stored its part — and its copies keep the forward's
    /// identity. A settle-window re-delivery reaches the sessions other shards
    /// materialised since the publish, as a replay of it (#784), under a gate of its own.
    /// A `$SYS` message stays live-only.
    fn handoff_gate(&mut self, gate: &AppendGate) -> HandoffGate {
        let plain = HandoffGate {
            id: None,
            what: None,
            from: None,
            replay: false,
            live_only: false,
        };
        match gate {
            AppendGate::Pending(id) => HandoffGate {
                id: Some(*id),
                ..plain
            },
            AppendGate::Replay(id) => HandoffGate {
                id: Some(self.next_handoff_gate()),
                what: Some(HandoffFor::Redelivery { id: *id }),
                from: Some(mqtt_storage::PublishOrigin {
                    node: self.node_id.0.clone(),
                    id: *id,
                }),
                replay: true,
                ..plain
            },
            AppendGate::Peer {
                node,
                seq,
                origin,
                replay,
            } => HandoffGate {
                id: Some(self.next_handoff_gate()),
                what: Some(HandoffFor::Peer {
                    node: node.clone(),
                    seq: *seq,
                }),
                from: origin.map(|id| mqtt_storage::PublishOrigin {
                    node: node.0.clone(),
                    id,
                }),
                replay: *replay,
                ..plain
            },
            AppendGate::LiveOnly => HandoffGate {
                live_only: true,
                ..plain
            },
            AppendGate::Shard { .. } | AppendGate::ShardPeer { .. } | AppendGate::None => plain,
        }
    }

    /// Shard `shard` is handed a part of a publish gated by `g`, and owes the answer.
    ///
    /// ADR 0093 D3: the publish's ingress credit travels with its hand-off — on the
    /// pending entry until the last shard answers when it is gated, inside the batch
    /// until the target has dispatched it when it is not (the credit returned) — so the
    /// pool is charged for the hand-off's lifetime, and a shard that answers late parks
    /// the publishers that feed it as a loop that dispatches late parks its own (ADR
    /// 0082).
    fn owe_handoff_answer(
        &mut self,
        g: &HandoffGate,
        shard: usize,
    ) -> Option<crate::ingress::IngressPermit> {
        let Some(id) = g.id else {
            return self.publish_credit.take();
        };
        if let Some(what) = &g.what {
            match what {
                HandoffFor::Peer { node, seq } => {
                    // One more answer the forward's verdict waits for, and no relaxed
                    // early answer (#399): the other shard has not yet taken it.
                    let gate = self
                        .remote_append_pending
                        .entry((node.clone(), *seq))
                        .or_insert(super::lanes::RemoteAppendGate {
                            awaiting: 0,
                            worst: DurableOutcome::Ok,
                            congested: false,
                            answered: false,
                            reached: false,
                            held: false,
                        });
                    gate.awaiting += 1;
                    gate.congested = true;
                }
                HandoffFor::Redelivery { id: pending } => {
                    if let Some(p) = self.pending_publishes.get_mut(*pending) {
                        p.redeliveries = p.redeliveries.saturating_add(1);
                    }
                }
            }
            self.gate_handoffs
                .entry(id)
                .or_insert_with(|| GateHandoff {
                    what: what.clone(),
                    outstanding: 0,
                })
                .outstanding |= 1 << shard;
        } else {
            if let Some(p) = self.pending_publishes.get_mut(id) {
                p.shard_outstanding |= 1 << shard;
            }
            if let Some(credit) = self.publish_credit.take() {
                self.pending_publishes.hold_credit(id, credit);
            }
        }
        // The per-pair credit: one more answer owed by `shard`.
        if let Some(owed) = self.handoff_inflight.get_mut(shard) {
            *owed = owed.saturating_add(1);
        }
        None
    }

    /// Send what this dispatch batch collected (ADR 0093 D3): one
    /// [`HubCommand::ShardDeliver`] per shard owed a hand-off and one
    /// [`HubCommand::ShardDone`] per origin owed answers, at the batch's end — so a
    /// shard is woken once per batch, not once per message. Nothing with one shard.
    pub(super) fn flush_shard_batches(&mut self) {
        if self.shard_count <= 1 {
            return;
        }
        for target in 0..usize::from(self.shard_count) {
            let messages = match self.handoff_batches.get_mut(target) {
                Some(batch) if !batch.is_empty() => std::mem::take(batch),
                _ => Vec::new(),
            };
            if !messages.is_empty() {
                let cmd = HubCommand::ShardDeliver(Box::new(ShardBatch {
                    origin: self.shard,
                    messages,
                }));
                self.send_to_shard(target, cmd);
            }
            let answers = match self.shard_done_batches.get_mut(target) {
                Some(batch) if !batch.is_empty() => std::mem::take(batch),
                _ => Vec::new(),
            };
            if !answers.is_empty() {
                let cmd = HubCommand::ShardDone {
                    shard: self.shard,
                    answers,
                };
                self.send_to_shard(target, cmd);
            }
        }
    }

    /// One command to shard `target`: on its channel, which wakes it from this worker,
    /// or into its mailbox with the mailman asked to wake it (ADR 0093 D4's second arm).
    fn send_to_shard(&self, target: usize, cmd: HubCommand) {
        if let (Some(boxes), Some(mailman)) = (&self.shard_mailboxes, &self.mailman) {
            if let Some(mailbox) = boxes.get(target) {
                mailbox.post(cmd);
                let _ = mailman.send(u8::try_from(target).unwrap_or(u8::MAX));
                return;
            }
        }
        if let Some(tx) = self.shard_txs.get(target) {
            let _ = tx.send(cmd);
        }
    }

    /// One batch of hand-offs from another shard (ADR 0093 D3): each publish delivered
    /// to the subscribers this shard owns, each answered when its deliveries settle.
    pub(super) fn dispatch_shard_batch(&mut self, b: ShardBatch) {
        for d in b.messages {
            self.dispatch_shard_deliver(d);
        }
    }

    /// Deliver a publish another shard matched to the subscribers this one owns, and
    /// answer the origin once every delivery has settled (gated) or not at all.
    pub(super) fn dispatch_shard_deliver(&mut self, d: ShardDeliver) {
        let gate = d.append_gate();
        let mut worst = DurableOutcome::Ok;
        let mut reached = false;
        let mut gone: Vec<GoneMember> = Vec::new();
        for target in d.targets {
            match target {
                ShardTarget::Ordinary(client) => {
                    if !self.owns(&client) {
                        continue;
                    }
                    let terms = self.delivery_terms(&client, &d.topic);
                    if !terms.matched {
                        // Unsubscribed since the origin matched (its mirror in flight).
                        continue;
                    }
                    let out = self.deliver_to_client(
                        &client,
                        &d.topic,
                        &d.payload,
                        min_qos(d.qos, terms.granted),
                        d.message_expiry,
                        &d.app,
                        d.retain && terms.retain_as_published,
                        &gate,
                    );
                    worst = worst.and(out);
                    reached = true;
                }
                ShardTarget::Replay { client, since } => {
                    if !self.owns(&client) {
                        continue;
                    }
                    let terms = self.delivery_terms(&client, &d.topic);
                    // Offline (an inherited session), or attached since the publish by
                    // resuming a session that existed before it: as the origin's own
                    // re-delivery chooses (#1011).
                    let owed = self
                        .online
                        .get(&client)
                        .is_none_or(|o| o.resumed && o.attached_at > since)
                        && !self.born_after(&client, since);
                    if !terms.matched || !owed {
                        continue;
                    }
                    let out = self.deliver_to_client(
                        &client,
                        &d.topic,
                        &d.payload,
                        min_qos(d.qos, terms.granted),
                        d.message_expiry,
                        &d.app,
                        false,
                        &gate,
                    );
                    worst = worst.and(out);
                    reached = true;
                }
                ShardTarget::Shared {
                    client,
                    qos,
                    key_hash,
                    tried,
                } => {
                    if !self.owns(&client) {
                        continue;
                    }
                    let delivered = self.deliver_to_present_client(
                        &client,
                        &d.topic,
                        &d.payload,
                        qos,
                        d.message_expiry,
                        &d.app,
                        false, // shared delivery clears RETAIN (#198)
                        &gate,
                    );
                    if let Some(out) = delivered {
                        worst = worst.and(out);
                        reached = true;
                    } else {
                        // The member left between the origin's dealing and this
                        // delivery (the origin dealt from routing this shard had not yet
                        // republished, Amendment 4): nothing was stored, and the
                        // publisher is not told it was (#973). A gated delivery goes
                        // back to the origin, which places it with another member of the
                        // group, as a peer's member-gone answer is (Amendment 5); an
                        // ungated one is dropped, counted.
                        debug!(member = %client.0, topic = %d.topic,
                               "shard hand-off to a member that is not here");
                        if d.gate.is_some() {
                            gone.push(GoneMember {
                                key_hash,
                                client,
                                qos,
                                tried,
                            });
                        } else if let Some(m) = &self.metrics {
                            m.publish_dropped("shard-member-gone");
                        }
                    }
                }
            }
        }
        if let Some(id) = d.gate {
            self.finish_shard_verdict(d.origin, id, worst, reached, gone);
        }
    }

    /// The hand-off's deliveries are all planned: answer the origin now when none owes
    /// an append or a held window, else when the last of those settles.
    fn finish_shard_verdict(
        &mut self,
        origin: u8,
        id: u64,
        sync: DurableOutcome,
        reached: bool,
        gone: Vec<GoneMember>,
    ) {
        if let Some(g) = self.shard_append_pending.get_mut(&id) {
            g.worst = g.worst.and(sync);
            g.reached |= reached;
            g.gone.extend(gone);
            return;
        }
        self.answer_shard(origin, id, sync, reached, gone);
    }

    /// One more obligation on the hand-off of the origin's publish `id`: a submitted
    /// append or a held delivery.
    pub(super) fn register_shard_gate(&mut self, origin: u8, id: u64) {
        let g = self.shard_append_pending.entry(id).or_insert(ShardGate {
            origin,
            awaiting: 0,
            worst: DurableOutcome::Ok,
            reached: false,
            gone: Vec::new(),
        });
        g.awaiting += 1;
    }

    /// One obligation on the hand-off of publish `id` ended with `out`; the origin is
    /// answered once the last one has.
    pub(super) fn settle_shard(&mut self, id: u64, out: DurableOutcome, reached: bool) {
        let Some(g) = self.shard_append_pending.get_mut(&id) else {
            return;
        };
        g.awaiting = g.awaiting.saturating_sub(1);
        g.worst = g.worst.and(out);
        g.reached |= reached;
        if g.awaiting == 0 {
            if let Some(g) = self.shard_append_pending.remove(&id) {
                self.answer_shard(g.origin, id, g.worst, g.reached, g.gone);
            }
        }
    }

    /// Answer the origin for one settled hand-off: queued for the batch's end
    /// ([`flush_shard_batches`](Self::flush_shard_batches)), one command per origin per
    /// batch (ADR 0093 D3).
    fn answer_shard(
        &mut self,
        origin: u8,
        id: u64,
        outcome: DurableOutcome,
        reached: bool,
        gone: Vec<GoneMember>,
    ) {
        if let Some(batch) = self.shard_done_batches.get_mut(usize::from(origin)) {
            batch.push(ShardAnswer {
                id,
                outcome,
                reached,
                gone,
            });
        }
    }

    /// Shard `shard` settled every delivery of pending publish `id` it was handed. A
    /// second answer for the same hand-off changes nothing.
    pub(super) fn shard_done(&mut self, shard: u8, answer: ShardAnswer) {
        let ShardAnswer {
            id,
            outcome,
            reached,
            gone,
        } = answer;
        let bit = 1u8 << shard.min(7);
        if id & HANDOFF_GATE != 0 {
            // No `$share` delivery travels under one of these gates (a peer's forward is
            // ordinary; a re-delivery replays ordinary subscribers). Were one ever to, a
            // member gone there must not read as stored: nothing places it again here.
            debug_assert!(gone.is_empty(), "a $share hand-off under a hand-off gate");
            let outcome = if gone.is_empty() {
                outcome
            } else {
                outcome.and(DurableOutcome::Failed)
            };
            self.gate_handoff_done(bit, shard, id, outcome, reached);
            return;
        }
        let Some(p) = self.pending_publishes.get_mut(id) else {
            return;
        };
        if p.shard_outstanding & bit == 0 {
            return;
        }
        p.shard_outstanding &= !bit;
        let last = p.shard_outstanding == 0;
        // The per-pair credit: one answer fewer owed by `shard`; the data lane may
        // move again (`next_command`).
        if let Some(owed) = self.handoff_inflight.get_mut(usize::from(shard)) {
            *owed = owed.saturating_sub(1);
        }
        if let DurableOutcome::Ok = outcome {
            p.stored = true;
            if reached {
                p.ack_awaits_settle = false;
            }
        }
        if last {
            // ADR 0093 D3: the last shard answered; the publish's credit returns to the
            // pool now, whatever else the entry still waits for.
            self.pending_publishes.release_credit(id);
        }
        // ADR 0093 Amendment 5: a `$share` member that left before the delivery reached it
        // is placed again by this shard's dealing — after this answer's own share is
        // settled above, so a placement with the same shard owes a new answer — and the
        // acknowledgement below waits for that placement.
        if matches!(outcome, DurableOutcome::Ok) {
            for member in gone {
                self.member_gone_elsewhere(id, member);
            }
        }
        match outcome {
            DurableOutcome::Ok => self.try_complete_pending(id),
            DurableOutcome::Failed => self.drop_pending(id),
            DurableOutcome::Refused(r) => self.refuse_pending(id, r),
        }
    }
}

impl Hub {
    /// The `$share` member that pending publish `id` was dealt to was gone from its shard
    /// when the delivery got there (ADR 0093 Amendment 5): the delivery is placed again,
    /// as a peer's member-gone answer is, never with a member it was already placed with.
    /// A group this shard no longer has a cursor for cannot be named, and the publish is
    /// withheld, counted.
    fn member_gone_elsewhere(&mut self, id: u64, gone: GoneMember) {
        let GoneMember {
            key_hash,
            client,
            qos,
            mut tried,
        } = gone;
        let Some(key) = self
            .shared_cursor
            .get(&key_hash)
            .map(|(key, _)| key.clone())
        else {
            if let Some(m) = &self.metrics {
                m.publish_dropped("shard-member-gone");
            }
            self.drop_pending(id);
            return;
        };
        debug!(publish = id, member = %client.0, "a $share member left its shard; placing again");
        if !tried.iter().any(|(n, c)| n.is_none() && *c == client) {
            tried.push((None, client.clone()));
        }
        self.reselect_shared(
            id,
            super::forwarding::ForwardObligation {
                node: self.node_id.clone(),
                kind: super::forwarding::ForwardKind::Shared {
                    key,
                    tried,
                    client,
                    qos,
                    sent: true,
                },
            },
            super::forwarding::Reselect::MemberGone,
        );
    }

    /// A fresh id for one of this shard's hand-off gates (ADR 0093 Amendment 5).
    fn next_handoff_gate(&mut self) -> u64 {
        self.gate_handoff_ids = self.gate_handoff_ids.wrapping_add(1);
        HANDOFF_GATE | (self.gate_handoff_ids & !HANDOFF_GATE)
    }

    /// Shard `shard` settled its part of a hand-off gate this shard issued (ADR 0093
    /// Amendment 5): a peer's forward is answered once every part has, and a pending
    /// publish's re-delivery counts as its other answers do.
    fn gate_handoff_done(
        &mut self,
        bit: u8,
        shard: u8,
        id: u64,
        out: DurableOutcome,
        reached: bool,
    ) {
        let Some(h) = self.gate_handoffs.get_mut(&id) else {
            return;
        };
        if h.outstanding & bit == 0 {
            return;
        }
        h.outstanding &= !bit;
        let what = h.what.clone();
        if h.outstanding == 0 {
            self.gate_handoffs.remove(&id);
        }
        // The per-pair credit, as for a client's publish.
        if let Some(owed) = self.handoff_inflight.get_mut(usize::from(shard)) {
            *owed = owed.saturating_sub(1);
        }
        match what {
            HandoffFor::Peer { node, seq } => self.settle_peer(&node, seq, out, reached),
            HandoffFor::Redelivery { id } => self.redelivery_answered(id, out, reached),
        }
    }
}

#[cfg(test)]
mod reaper_tests {
    use super::{RoutingBoard, RoutingPartition, REAPER_QUEUE};
    use std::sync::Arc;

    /// With the reaper's queue full, a replaced partition is freed by the shard that
    /// replaced it, at once, and the board says so; with room, it waits for the reaper
    /// (ADR 0093 Amendment 4).
    #[test]
    fn a_full_reaper_queue_frees_the_next_partition_where_it_was_replaced() {
        let shards = 2;
        let (board, queue) = RoutingBoard::unreaped(shards);
        let mut held = Vec::new();
        for _ in 0..REAPER_QUEUE * shards {
            let partition = Arc::new(RoutingPartition::default());
            held.push(Arc::downgrade(&partition));
            assert!(board.reap(partition), "queued while the reaper has room");
        }
        assert!(
            held.iter().all(|w| w.strong_count() == 1),
            "queued, not freed"
        );
        let last = Arc::new(RoutingPartition::default());
        let weak = Arc::downgrade(&last);
        assert!(!board.reap(last), "the queue is full");
        assert_eq!(weak.strong_count(), 0, "freed where it was replaced");
        // The receiver dropped, as a gone reaper's is, discards what it buffered.
        drop(queue);
        assert!(
            held.iter().all(|w| w.strong_count() == 0),
            "the reaper's queue frees the rest"
        );
    }

    /// A shard that frees a replaced partition itself, the reaper's queue being full, says so
    /// in `mqttd_hub_routing_free_inline_total` (ADR 0093 Amendment 4).
    #[test]
    fn a_shard_that_frees_a_partition_itself_counts_it() {
        let store: Arc<dyn mqtt_storage::SessionStore> =
            Arc::new(mqtt_storage::MemorySessionStore::new());
        let mut a =
            super::Hub::with_config(mqtt_cluster::NodeId("hub-test".into()), store.clone()).0;
        let b = super::Hub::with_config(mqtt_cluster::NodeId("hub-test".into()), store).0;
        let metrics = Arc::new(mqtt_observability::metrics::Metrics::new("reaper"));
        a.attach_metrics(metrics.clone());
        let (board, _queue) = RoutingBoard::unreaped(2);
        a.set_shards(0, vec![a.sender(), b.sender()], &board);
        let inline = || {
            metrics
                .render()
                .lines()
                .find(|l| l.starts_with("mqttd_hub_routing_free_inline_total{shard=\"0\"}"))
                .and_then(|l| l.rsplit(' ').next()?.parse::<u64>().ok())
                .unwrap_or(0)
        };
        // Each publication replaces the shard's cell; nobody else holds the old partition
        // (`b` is never given the board, so it keeps no copy), so once the queue is full
        // the publishing shard frees it.
        for _ in 0..REAPER_QUEUE * 2 {
            a.routing_changed();
            a.publish_routing(true);
        }
        assert_eq!(inline(), 0, "the queue still had room");
        a.routing_changed();
        a.publish_routing(true);
        assert_eq!(inline(), 1, "the next was freed by the shard");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client_in(shard: usize, shards: usize) -> ClientId {
        (0..10_000)
            .map(|i| ClientId(format!("c{i}").into()))
            .find(|c| shard_of(&c.0, shards) == shard)
            .expect("the hash spreads ids over both shards")
    }

    #[test]
    fn one_shard_owns_everything() {
        for id in ["a", "b", "device-0001", ""] {
            assert_eq!(shard_of(id, 1), 0);
            assert_eq!(shard_of(id, 0), 0);
        }
    }

    /// ADR 0093 Amendment 5: a peer's forward goes to the shard its node and sending shard
    /// pick, and a retransmission with it; the answer to a forward this node sent goes to
    /// the shard its seq names.
    #[test]
    fn a_peers_forward_and_an_answer_find_their_shards() {
        let (t0, mut r0) = mpsc::unbounded_channel();
        let (t1, mut r1) = mpsc::unbounded_channel();
        let tx = HubTx::sharded(vec![t0, t1]);
        let node = mqtt_cluster::NodeId("n".into());
        let answer = |seq| HubCommand::RemotePublishAck {
            node: node.clone(),
            seq,
            ok: true,
        };
        tx.send(answer((1 << 60) | 9)).unwrap();
        assert!(r0.try_recv().is_err());
        assert!(matches!(
            r1.try_recv(),
            Ok(HubCommand::RemotePublishAck { .. })
        ));
        tx.send(answer(9)).unwrap();
        assert!(matches!(
            r0.try_recv(),
            Ok(HubCommand::RemotePublishAck { .. })
        ));
        // A tag past the last shard, from a life of the node with more shards: the last.
        tx.send(answer((5 << 60) | 9)).unwrap();
        assert!(matches!(
            r1.try_recv(),
            Ok(HubCommand::RemotePublishAck { .. })
        ));
        let mut landed = Vec::new();
        for lane in 0..2u64 {
            for _ in 0..2 {
                tx.send(HubCommand::RemotePublishAcked {
                    node: node.clone(),
                    seq: (lane << 60) | 3,
                    topic: "t".into(),
                    payload: Bytes::new(),
                    qos: QoS::AtLeastOnce,
                    retain: false,
                    message_expiry: None,
                    app: AppProperties::default(),
                    origin: None,
                    replay: false,
                })
                .unwrap();
                let got = if r0.try_recv().is_ok() {
                    0
                } else {
                    assert!(r1.try_recv().is_ok());
                    1
                };
                assert_eq!(got, peer_shard(&node, lane, 2), "lane {lane}");
                landed.push(got);
            }
        }
        assert_eq!(
            landed[0], landed[1],
            "a retransmission lands with its original"
        );
        assert_ne!(
            landed[0], landed[2],
            "a node's two sending shards land on both"
        );
        tx.send(HubCommand::RemotePublish {
            node: node.clone(),
            topic: "t".into(),
            payload: Bytes::new(),
            qos: QoS::AtMostOnce,
            retain: false,
            message_expiry: None,
            app: AppProperties::default(),
            credit: None,
        })
        .unwrap();
        let got = usize::from(r0.try_recv().is_err());
        assert_eq!(
            got,
            peer_shard(&node, 0, 2),
            "an unacknowledged one: lane 0"
        );
    }

    #[test]
    fn a_client_keyed_command_goes_to_its_shard() {
        let (t0, mut r0) = mpsc::unbounded_channel();
        let (t1, mut r1) = mpsc::unbounded_channel();
        let tx = HubTx::sharded(vec![t0, t1]);
        assert_eq!(tx.shards(), 2);
        let on1 = client_in(1, 2);
        tx.send(HubCommand::PubAck {
            client: on1.clone(),
            pkid: 1,
            received: tokio::time::Instant::now(),
        })
        .unwrap();
        assert!(r0.try_recv().is_err());
        assert!(matches!(r1.try_recv(), Ok(HubCommand::PubAck { client, .. }) if client == on1));
        // Pinned: every send goes there, whatever the command names.
        let pinned = tx.pin(&on1);
        assert_eq!(pinned.shards(), 1);
        pinned
            .send(HubCommand::Publish {
                topic: "t".into(),
                payload: Bytes::new(),
                qos: QoS::AtMostOnce,
                retain: false,
                message_expiry: None,
                app: AppProperties::default(),
                done: None,
                v5: false,
                publisher: None,
                credit: None,
            })
            .unwrap();
        assert!(r0.try_recv().is_err());
        assert!(matches!(r1.try_recv(), Ok(HubCommand::Publish { .. })));
    }

    #[test]
    fn a_command_naming_no_client_goes_first_and_a_setting_goes_everywhere() {
        let (t0, mut r0) = mpsc::unbounded_channel();
        let (t1, mut r1) = mpsc::unbounded_channel();
        let tx = HubTx::sharded(vec![t0, t1]);
        tx.send(HubCommand::Draining).unwrap();
        assert!(matches!(r0.try_recv(), Ok(HubCommand::Draining)));
        assert!(matches!(r1.try_recv(), Ok(HubCommand::Draining)));
        tx.send(HubCommand::SetQuotas(super::super::Quotas::default()))
            .unwrap();
        assert!(matches!(r0.try_recv(), Ok(HubCommand::SetQuotas(_))));
        assert!(matches!(r1.try_recv(), Ok(HubCommand::SetQuotas(_))));
        tx.send(HubCommand::RelayClosed { id: 7 }).unwrap();
        assert!(matches!(
            r0.try_recv(),
            Ok(HubCommand::RelayClosed { id: 7 })
        ));
        assert!(r1.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_joined_command_is_answered_once_every_shard_has() {
        let (t0, mut r0) = mpsc::unbounded_channel();
        let (t1, mut r1) = mpsc::unbounded_channel();
        let tx = HubTx::sharded(vec![t0, t1]);
        let (reply, done) = oneshot::channel();
        tx.send(HubCommand::Drained { reply }).unwrap();
        let Ok(HubCommand::Drained { reply: a }) = r0.try_recv() else {
            panic!("shard 0 gets its barrier")
        };
        let Ok(HubCommand::Drained { reply: b }) = r1.try_recv() else {
            panic!("shard 1 gets its barrier")
        };
        a.send(2).unwrap();
        tokio::task::yield_now().await;
        b.send(3).unwrap();
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(5), done)
                .await
                .expect("answered")
                .unwrap(),
            5
        );
        // A shard that never answers leaves the sender's wait unanswered.
        let (reply, done) = oneshot::channel();
        tx.send(HubCommand::Ping { reply }).unwrap();
        let Ok(HubCommand::Ping { reply: a }) = r0.try_recv() else {
            panic!("shard 0 gets its ping")
        };
        let Ok(HubCommand::Ping { reply: b }) = r1.try_recv() else {
            panic!("shard 1 gets its ping")
        };
        a.send(()).unwrap();
        drop(b);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), done)
                .await
                .expect("the dropped answer closes the wait")
                .is_err()
        );
    }
}
