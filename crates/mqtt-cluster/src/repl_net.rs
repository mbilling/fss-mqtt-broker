//! Networked replication over the peer mesh — the real [`ReplicaTransport`]
//! ([ADR 0006](../../../docs/adr/0006-consensus-and-replication.md), workstream E
//! step 3b).
//!
//! Step 3a built [`ClusterLog`](crate::cluster_log::ClusterLog) over the
//! [`ReplicaTransport`](crate::cluster_log::ReplicaTransport) seam and proved the
//! durability contract with an in-process sim. This module realizes that seam over
//! the wire: the lease-holder ships [`PeerMessage::Replicate`] to each replica and
//! awaits a [`PeerMessage::ReplicateAck`], counting accepts toward quorum.
//!
//! The peer link is a single multiplexed stream per node pair (publishes, interest,
//! session proxies — and now replication), so this transport does not own a
//! connection. It is driven by three handles that map onto the existing mesh:
//!
//! - **outbound** — per replica, an `mpsc::Sender<PeerMessage>` into that peer's
//!   link (the same `tx` the hub registers on `PeerConnected`). [`deliver`] pushes
//!   a `Replicate` onto it.
//! - **ack routing** — when a `ReplicateAck` arrives inbound on a link, the link
//!   handler calls [`PeerReplicaTransport::complete_ack`], which wakes the pending
//!   [`deliver`].
//! - **disconnect** — when a link drops, the handler calls
//!   [`PeerReplicaTransport::fail_node`], failing that replica's in-flight requests
//!   (no quorum from a dead replica) instead of hanging on an ack that will never
//!   come.
//!
//! The follower side is just [`ReplicaState::apply`](crate::cluster_log::ReplicaState::apply)
//! — the link handler applies the op and replies with the ack. Wiring all three
//! handles into the live hub is the integration step (workstream E step 4); here
//! they are driven directly so the over-the-wire protocol, ack correlation, and
//! fencing are pinned by tests over real framed streams.

use crate::cluster_log::{CopyFacts, GroupListing, ReplOp, ReplicaTransport};
use crate::lease::Epoch;
use crate::lease_raft::GroupId;
use crate::peer::{PeerMessage, ReplicaEntryWire};
use crate::NodeId;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

/// Default timeout for a replication RPC (an append ack or a recovery read).
///
/// Bounds a **half-open** peer link — TCP still up but the peer wedged — so an
/// append cannot hang quorum, and a takeover recovery-read cannot hang serving a
/// session, waiting on a reply that will never come. On timeout the request
/// resolves exactly as a dropped link would (an append counts no ack; a read reads
/// unreachable) and its in-flight entry is reaped. `fail_node` still handles the
/// common case (a link that actually drops) faster; this is the backstop for a link
/// that stays up but stops answering.
pub(crate) const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(5);

/// The record-byte budget of one page of a paged recovery read (#758): well under
/// [`crate::peer::MAX_FRAME`] with room for the entries' framing, and small enough
/// that a page crosses a busy link inside the RPC timeout.
const READ_PAGE_BYTES: u32 = 4 * 1024 * 1024;

/// A leader-side [`ReplicaTransport`] that replicates over the peer mesh.
///
/// Holds, per replica, the outbound channel into that peer's link, and a table of
/// in-flight requests keyed by `req_id`. See the module docs for how the three
/// handles map onto the mesh.
#[derive(Debug)]
pub struct PeerReplicaTransport {
    inner: Mutex<Inner>,
    next_id: AtomicU64,
    /// How long to wait for a peer's reply before treating it as unreachable.
    rpc_timeout: Duration,
    /// About how many bytes of key text one page of a group listing may walk
    /// ([`READ_PAGE_BYTES`]; a test asks for less, to see several pages).
    listing_page_bytes: AtomicU32,
}

impl Inner {
    /// Give the link to `node` that is about to be registered its count.
    fn count(&mut self, node: &NodeId) {
        self.registered += 1;
        self.links.insert(node.clone(), self.registered);
    }
}

impl Default for PeerReplicaTransport {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Default)]
struct Inner {
    followers: HashMap<NodeId, mpsc::UnboundedSender<PeerMessage>>,
    /// The count each link got at its registration ([`ReplicaTransport::link`]),
    /// kept past the link's end: a link is there while `followers` has it. And the
    /// last count given.
    links: HashMap<NodeId, u64>,
    registered: u64,
    /// The peer-bus proto each link negotiated, where the caller said (#758): a
    /// link at [`crate::peer::PROTO_REPLICA_READ_PAGED`] or above reads in pages.
    protos: HashMap<NodeId, u32>,
    /// In-flight pages of paged recovery-reads (#758), keyed by `req_id`.
    pending_chunks: HashMap<u64, PendingChunk>,
    /// In-flight pages of reads that carry the copy's facts (ADR 0094), keyed by
    /// `req_id`.
    pending_vouched: HashMap<u64, PendingVouched>,
    /// In-flight pages of group listings (ADR 0094), keyed by `req_id`.
    pending_listings: HashMap<u64, PendingListing>,
    pending: HashMap<u64, Pending>,
    /// In-flight recovery-reads (workstream F), keyed by `req_id`.
    pending_reads: HashMap<u64, PendingRead>,
    /// In-flight key-discovery requests (ADR 0042 T9, exhibit ⑥), keyed by `req_id`.
    pending_keys: HashMap<u64, PendingKeys>,
}

#[derive(Debug)]
struct PendingKeys {
    node: NodeId,
    reply: oneshot::Sender<Vec<String>>,
}

#[derive(Debug)]
struct Pending {
    node: NodeId,
    ack: oneshot::Sender<bool>,
}

/// A recovery-read reply: the replica's truncation low-water, its completeness
/// verdict (ADR 0043 P1), and its stored entries.
type ReadReply = (u64, bool, Vec<ReplicaEntryWire>);

/// One page of a paged recovery-read: as [`ReadReply`], plus whether more remain.
type ChunkReply = (u64, bool, Vec<ReplicaEntryWire>, bool);

#[derive(Debug)]
struct PendingChunk {
    node: NodeId,
    reply: oneshot::Sender<ChunkReply>,
}

/// One page of a read that carries the copy's facts, as the wire gives it
/// ([`PeerMessage::ReplicaReadVouchedChunk`]).
#[derive(Debug)]
pub struct VouchedPage {
    /// The copy's truncation low-water for the key.
    pub watermark: u64,
    /// Whether the key is gap-free on the copy.
    pub gap_free: bool,
    /// The page's entries.
    pub entries: Vec<ReplicaEntryWire>,
    /// Whether entries remain above the page.
    pub more: bool,
    /// Whether the copy's store is filled.
    pub filled: bool,
    /// The start of the copy of the key's group.
    pub start: u64,
    /// The set the copy's caught-up stamp names; empty without one.
    pub stamp: Vec<String>,
}

#[derive(Debug)]
struct PendingVouched {
    node: NodeId,
    reply: oneshot::Sender<VouchedPage>,
}

/// One page of a group's keys with what it says of the copy, as the wire gives it
/// ([`PeerMessage::ReplicaGroupKeysReply`]).
#[derive(Debug)]
pub struct ListingPage {
    /// The page's keys, in key order.
    pub keys: Vec<String>,
    /// The cursor for the next page; none when the group has no more.
    pub next: Option<String>,
    /// Whether the copy's store is filled.
    pub filled: bool,
    /// The start of the copy of the group.
    pub start: u64,
    /// The set the copy's caught-up stamp names; empty without one.
    pub stamp: Vec<String>,
}

#[derive(Debug)]
struct PendingListing {
    node: NodeId,
    reply: oneshot::Sender<ListingPage>,
}

#[derive(Debug)]
struct PendingRead {
    node: NodeId,
    /// Resolves with the replica's `(watermark, complete, entries)`.
    reply: oneshot::Sender<ReadReply>,
}

impl PeerReplicaTransport {
    /// An empty transport with no replicas registered, using the default RPC
    /// timeout ([`DEFAULT_RPC_TIMEOUT`]).
    #[must_use]
    pub fn new() -> Self {
        Self::with_timeout(DEFAULT_RPC_TIMEOUT)
    }

    /// An empty transport whose RPCs (append acks, recovery reads) resolve to
    /// unreachable after `rpc_timeout` with no reply. Mainly for tests; production
    /// uses [`new`](Self::new).
    #[must_use]
    pub fn with_timeout(rpc_timeout: Duration) -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            next_id: AtomicU64::new(0),
            rpc_timeout,
            listing_page_bytes: AtomicU32::new(READ_PAGE_BYTES),
        }
    }

    /// Ask for group listings in pages of about `bytes` of key text: for a test that
    /// wants several pages of a few short keys.
    #[cfg(test)]
    pub(crate) fn set_listing_page_bytes(&self, bytes: u32) {
        self.listing_page_bytes.store(bytes, Ordering::Relaxed);
    }

    /// Register (or replace) the outbound link channel for a replica.
    ///
    /// `tx` is the sender into that peer's link — the same channel the hub holds
    /// for the node. Called when a peer link is (re)established.
    pub fn register(&self, node: NodeId, tx: mpsc::UnboundedSender<PeerMessage>) {
        let mut inner = self.lock();
        inner.protos.remove(&node);
        inner.count(&node);
        inner.followers.insert(node, tx);
    }

    /// [`register`](Self::register), recording the proto the link negotiated so
    /// recovery reads can be paged where the peer understands it (#758).
    pub fn register_with_proto(
        &self,
        node: NodeId,
        tx: mpsc::UnboundedSender<PeerMessage>,
        proto: u32,
    ) {
        let mut inner = self.lock();
        inner.protos.insert(node.clone(), proto);
        inner.count(&node);
        inner.followers.insert(node, tx);
    }

    /// Drop a replica and fail every request in flight to it.
    ///
    /// Called when the peer link drops: a dead replica cannot ack, so its pending
    /// appends resolve to "not accepted" rather than hanging.
    pub fn fail_node(&self, node: &NodeId) {
        let mut inner = self.lock();
        inner.followers.remove(node);
        let failed: Vec<u64> = inner
            .pending
            .iter()
            .filter(|(_, p)| p.node == *node)
            .map(|(id, _)| *id)
            .collect();
        for id in failed {
            if let Some(p) = inner.pending.remove(&id) {
                let _ = p.ack.send(false);
            }
        }
        // Fail in-flight recovery-reads to this replica too (dropping the sender
        // resolves the awaiting `read_replica` to `None`).
        let failed_reads: Vec<u64> = inner
            .pending_reads
            .iter()
            .filter(|(_, p)| p.node == *node)
            .map(|(id, _)| *id)
            .collect();
        for id in failed_reads {
            inner.pending_reads.remove(&id);
        }
        let failed_keys: Vec<u64> = inner
            .pending_keys
            .iter()
            .filter(|(_, p)| p.node == *node)
            .map(|(id, _)| *id)
            .collect();
        for id in failed_keys {
            inner.pending_keys.remove(&id);
        }
        inner.protos.remove(node);
        let failed_chunks: Vec<u64> = inner
            .pending_chunks
            .iter()
            .filter(|(_, p)| p.node == *node)
            .map(|(id, _)| *id)
            .collect();
        for id in failed_chunks {
            inner.pending_chunks.remove(&id);
        }
        (inner.pending_vouched).retain(|_, pending| pending.node != *node);
        (inner.pending_listings).retain(|_, pending| pending.node != *node);
    }

    /// Resolve a pending request with the replica's verdict.
    ///
    /// Called by the link handler when a [`PeerMessage::ReplicateAck`] arrives. An
    /// unknown `req_id` (already failed/timed out) is ignored.
    pub fn complete_ack(&self, req_id: u64, accepted: bool) {
        if let Some(p) = self.lock().pending.remove(&req_id) {
            let _ = p.ack.send(accepted);
        }
    }

    /// Resolve a pending recovery-read with the replica's watermark, completeness
    /// verdict (ADR 0043 P1), and entries.
    ///
    /// Called by the link handler when a [`PeerMessage::ReplicaReadReply`] arrives.
    pub fn complete_read(
        &self,
        req_id: u64,
        watermark: u64,
        complete: bool,
        entries: Vec<ReplicaEntryWire>,
    ) {
        if let Some(p) = self.lock().pending_reads.remove(&req_id) {
            let _ = p.reply.send((watermark, complete, entries));
        }
    }

    /// Resolve one page of a paged recovery-read (#758).
    ///
    /// Called by the link handler when a [`PeerMessage::ReplicaReadChunk`] arrives.
    pub fn complete_read_chunk(
        &self,
        req_id: u64,
        watermark: u64,
        complete: bool,
        entries: Vec<ReplicaEntryWire>,
        more: bool,
    ) {
        if let Some(p) = self.lock().pending_chunks.remove(&req_id) {
            let _ = p.reply.send((watermark, complete, entries, more));
        }
    }

    /// Resolve one page of a read that carries the copy's facts (ADR 0094).
    ///
    /// Called by the link handler when a [`PeerMessage::ReplicaReadVouchedChunk`]
    /// arrives.
    pub fn complete_read_vouched(&self, req_id: u64, page: VouchedPage) {
        if let Some(p) = self.lock().pending_vouched.remove(&req_id) {
            let _ = p.reply.send(page);
        }
    }

    /// Resolve one page of a group listing (ADR 0094).
    ///
    /// Called by the link handler when a [`PeerMessage::ReplicaGroupKeysReply`]
    /// arrives.
    pub fn complete_group_keys(&self, req_id: u64, page: ListingPage) {
        if let Some(p) = self.lock().pending_listings.remove(&req_id) {
            let _ = p.reply.send(page);
        }
    }

    /// Ask one page of a group listing, after the cursor `after`. As for a read with
    /// facts ([`read_vouched_page`](Self::read_vouched_page)), the link's sender, its
    /// protocol version and the pending page are taken under one lock, for every
    /// page.
    async fn group_keys_page(
        &self,
        replica: &NodeId,
        group: GroupId,
        after: &str,
    ) -> Option<ListingPage> {
        let req_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let mut inner = self.lock();
            let speaks = (inner.protos.get(replica))
                .is_some_and(|proto| *proto >= crate::peer::PROTO_AGREED_SETS);
            if !speaks {
                return None;
            }
            let tx = inner.followers.get(replica).cloned()?;
            let pending = PendingListing {
                node: replica.clone(),
                reply: reply_tx,
            };
            inner.pending_listings.insert(req_id, pending);
            let frame = PeerMessage::ReplicaGroupKeys {
                req_id,
                group,
                after: after.to_owned(),
                max_bytes: self.listing_page_bytes.load(Ordering::Relaxed),
            };
            if tx.send(frame).is_err() {
                inner.pending_listings.remove(&req_id);
                return None;
            }
        }
        let Ok(page) = tokio::time::timeout(self.rpc_timeout, reply_rx).await else {
            self.lock().pending_listings.remove(&req_id);
            return None;
        };
        page.ok()
    }

    /// Ask one page of a read that carries the copy's facts. The link's sender, its
    /// protocol version and the pending page are taken under ONE lock: a link that
    /// came back below [`crate::peer::PROTO_AGREED_SETS`] between two pages is sent
    /// nothing, where a check made once before the first page would send it a frame
    /// it ends the link on.
    async fn read_vouched_page(
        &self,
        replica: &NodeId,
        key: &str,
        after: u64,
    ) -> Option<VouchedPage> {
        let req_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let mut inner = self.lock();
            let speaks = (inner.protos.get(replica))
                .is_some_and(|proto| *proto >= crate::peer::PROTO_AGREED_SETS);
            if !speaks {
                return None;
            }
            let tx = inner.followers.get(replica).cloned()?;
            let pending = PendingVouched {
                node: replica.clone(),
                reply: reply_tx,
            };
            inner.pending_vouched.insert(req_id, pending);
            let frame = PeerMessage::ReplicaReadVouched {
                req_id,
                key: key.to_string(),
                after,
                max_bytes: READ_PAGE_BYTES,
            };
            if tx.send(frame).is_err() {
                inner.pending_vouched.remove(&req_id);
                return None;
            }
        }
        let Ok(page) = tokio::time::timeout(self.rpc_timeout, reply_rx).await else {
            self.lock().pending_vouched.remove(&req_id);
            return None;
        };
        page.ok()
    }

    /// Ask one page of `key` from `replica`, above offset `after`, of about
    /// `max_bytes` of records.
    async fn read_page(
        &self,
        replica: &NodeId,
        key: &str,
        after: u64,
        max_bytes: u32,
    ) -> Option<ChunkReply> {
        let req_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let mut inner = self.lock();
            let tx = inner.followers.get(replica).cloned()?;
            inner.pending_chunks.insert(
                req_id,
                PendingChunk {
                    node: replica.clone(),
                    reply: reply_tx,
                },
            );
            let frame = PeerMessage::ReplicaReadFrom {
                req_id,
                key: key.to_string(),
                after,
                max_bytes,
            };
            if tx.send(frame).is_err() {
                inner.pending_chunks.remove(&req_id);
                return None;
            }
        }
        let Ok(res) = tokio::time::timeout(self.rpc_timeout, reply_rx).await else {
            self.lock().pending_chunks.remove(&req_id);
            return None;
        };
        res.ok()
    }

    /// A recovery read assembled from pages (#758): each page bounded by the RPC
    /// timeout, the watermark the highest any page reported, complete only if every
    /// page was, and the entries every page returned above that watermark. All or
    /// nothing: a page that does not arrive (the replica crashed, the link dropped,
    /// the timeout fired), or one that claims more but brings nothing new, fails the
    /// whole read, exactly as an unreachable replica would. Recovery then counts it
    /// as unanswered and retries from the first page on its next attempt.
    async fn read_replica_paged(
        &self,
        replica: &NodeId,
        key: &str,
    ) -> Option<crate::cluster_log::ReplicaRead> {
        let mut after = 0;
        let mut watermark = 0;
        let mut complete = true;
        let mut entries: Vec<ReplicaEntryWire> = Vec::new();
        loop {
            let (wm, page_complete, page, more) =
                self.read_page(replica, key, after, READ_PAGE_BYTES).await?;
            watermark = watermark.max(wm);
            complete &= page_complete;
            let progressed = page.last().is_some_and(|e| e.offset > after);
            for entry in page {
                if entry.offset > after {
                    after = entry.offset;
                    entries.push(entry);
                }
            }
            if !more {
                break;
            }
            // "More remain" but nothing new arrived: the replica is not answering
            // the read it was asked. Returning what came so far would hand the
            // merge a copy short of its tail as if it were whole, so the read
            // fails like an unreachable replica, and recovery retries it.
            if !progressed {
                return None;
            }
        }
        entries.retain(|e| e.offset > watermark);
        Some(crate::cluster_log::ReplicaRead {
            watermark,
            complete,
            entries: entries
                .into_iter()
                .map(|e| crate::cluster_log::EpochEntry {
                    epoch: e.epoch,
                    seq: e.seq,
                    offset: e.offset,
                    record: e.record,
                })
                .collect(),
        })
    }

    /// Whether `replica` holds an entry of `key` above offset `after`, for a copy that
    /// holds a truncation mark there and no entry (the catch-up sweep, ADR 0043 P1).
    /// One entry of a page from there on a link that pages reads (#758), the whole
    /// read on one that does not. `None`: no link, or no answer in time.
    pub async fn holds_above(&self, replica: &NodeId, key: &str, after: u64) -> Option<bool> {
        let paged = self
            .lock()
            .protos
            .get(replica)
            .is_some_and(|p| *p >= crate::peer::PROTO_REPLICA_READ_PAGED);
        if paged {
            // A page holds at least one entry when any remain, whatever its budget.
            let (_, _, page, _) = self.read_page(replica, key, after, 1).await?;
            return Some(page.iter().any(|entry| entry.offset > after));
        }
        let read = self.read_replica(replica, key).await?;
        Some(read.entries.iter().any(|entry| entry.offset > after))
    }

    /// Ask `owner` to re-commit `key`'s committed log (ADR 0043 P1) — the
    /// catch-up request a hollow replica sends. Fire-and-forget; a no-op toward
    /// a peer with no live link — the sweep retries.
    pub fn request_catch_up(&self, owner: &NodeId, key: &str) {
        if let Some(tx) = self.lock().followers.get(owner) {
            let _ = tx.send(PeerMessage::ReplicaCatchUp {
                key: key.to_string(),
            });
        }
    }

    /// Ask `owner` to re-commit `key`'s committed log to `target` (ADR 0043 P3) —
    /// the decommission drain's hand-off request for a post-departure replica-set
    /// member the owner's fan-out does not reach yet. Fire-and-forget; a no-op
    /// toward a peer with no live link — the drain re-verifies and re-asks.
    pub fn request_catch_up_to(&self, owner: &NodeId, key: &str, target: &NodeId) {
        if let Some(tx) = self.lock().followers.get(owner) {
            let _ = tx.send(PeerMessage::ReplicaCatchUpTo {
                key: key.to_string(),
                target: target.0.clone(),
            });
        }
    }

    /// Resolve a pending key-discovery request with the replica's local key set.
    ///
    /// Called by the link handler when a [`PeerMessage::ReplicaKeysReply`] arrives.
    pub fn complete_keys(&self, req_id: u64, keys: Vec<String>) {
        if let Some(p) = self.lock().pending_keys.remove(&req_id) {
            let _ = p.reply.send(keys);
        }
    }

    /// The peers currently registered on this transport (a live link each) — the
    /// catch-up sweep's discovery targets (ADR 0043 P1).
    #[must_use]
    pub fn connected(&self) -> Vec<NodeId> {
        self.lock().followers.keys().cloned().collect()
    }

    /// Ask one connected replica for its local key set (ADR 0042 T9, exhibit ⑥;
    /// public for the ADR 0043 P1 catch-up sweep, which must know **which** member
    /// answered — a group is stamped caught-up only once every other member of its
    /// replica set has been heard).
    pub async fn keys_of(&self, replica: &NodeId) -> Option<Vec<String>> {
        let req_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let mut inner = self.lock();
            let Some(tx) = inner.followers.get(replica).cloned() else {
                return None; // replica not connected
            };
            inner.pending_keys.insert(
                req_id,
                PendingKeys {
                    node: replica.clone(),
                    reply: reply_tx,
                },
            );
            if tx.send(PeerMessage::ReplicaKeys { req_id }).is_err() {
                inner.pending_keys.remove(&req_id);
                return None;
            }
        }
        let Ok(res) = tokio::time::timeout(self.rpc_timeout, reply_rx).await else {
            self.lock().pending_keys.remove(&req_id);
            return None;
        };
        res.ok()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[async_trait]
impl ReplicaTransport for PeerReplicaTransport {
    fn linked(&self, replica: &NodeId) -> bool {
        self.lock().followers.contains_key(replica)
    }

    fn link(&self, replica: &NodeId) -> Option<u64> {
        let inner = self.lock();
        (inner.followers.contains_key(replica))
            .then(|| inner.links.get(replica).copied().unwrap_or(0))
    }

    /// No for a replica whose link is up below the version that carries the read
    /// with facts ([`read_vouched_page`](Self::read_vouched_page) sends it nothing).
    fn reads_facts(&self, replica: &NodeId) -> bool {
        let inner = self.lock();
        let below =
            (inner.protos.get(replica)).is_none_or(|proto| *proto < crate::peer::PROTO_AGREED_SETS);
        !(inner.followers.contains_key(replica) && below)
    }

    /// A group's keys with the copy's facts, assembled from pages: all or nothing, as
    /// a read with facts is. Each page is asked for after the `next` of the one
    /// before, and a page may hold no key and still say that more follow. A `next`
    /// that does not lie after the cursor it was asked with fails the listing whole:
    /// it would never end. A key that does not lie after that cursor is not taken.
    /// What the pages say of the copy is taken at its least ([`CopyFacts::least`]).
    async fn list_group(&self, replica: &NodeId, group: GroupId) -> Option<GroupListing> {
        let mut after = String::new();
        let mut keys: Vec<String> = Vec::new();
        let mut facts: Option<CopyFacts> = None;
        loop {
            let page = self.group_keys_page(replica, group, &after).await?;
            let said = CopyFacts {
                filled: page.filled,
                start: page.start,
                stamp: page.stamp.into_iter().map(NodeId).collect(),
            };
            facts = Some(match facts {
                None => said,
                Some(seen) => seen.least(said),
            });
            keys.extend(page.keys.into_iter().filter(|key| *key > after));
            match page.next {
                None => break,
                Some(next) if next > after => after = next,
                Some(_) => return None,
            }
        }
        let facts = facts.unwrap_or_default();
        Some(GroupListing { keys, facts })
    }

    /// A read with the copy's facts, assembled from pages as a paged recovery read
    /// is ([`read_replica_paged`](Self::read_replica_paged)): all or nothing. What
    /// the pages say of the copy is taken at its least: filled and gap-free only if
    /// every page said so, the highest start, and a stamp only if every page named
    /// the same set. A copy that changed between two pages vouches for no more than
    /// it did at either.
    async fn read_vouched(
        &self,
        replica: &NodeId,
        key: &str,
    ) -> Option<crate::cluster_log::VouchedRead> {
        let mut after = 0;
        let mut entries: Vec<ReplicaEntryWire> = Vec::new();
        let mut read = crate::cluster_log::ReplicaRead {
            complete: true,
            ..Default::default()
        };
        let mut facts: Option<CopyFacts> = None;
        loop {
            let page = self.read_vouched_page(replica, key, after).await?;
            read.watermark = read.watermark.max(page.watermark);
            read.complete &= page.gap_free;
            let said = CopyFacts {
                filled: page.filled,
                start: page.start,
                stamp: page.stamp.into_iter().map(NodeId).collect(),
            };
            facts = Some(match facts {
                None => said,
                Some(seen) => seen.least(said),
            });
            let progressed = page.entries.last().is_some_and(|e| e.offset > after);
            for entry in page.entries {
                if entry.offset > after {
                    after = entry.offset;
                    entries.push(entry);
                }
            }
            if !page.more {
                break;
            }
            // "More remain" and nothing new: the read fails whole, as a paged
            // recovery read does.
            if !progressed {
                return None;
            }
        }
        entries.retain(|e| e.offset > read.watermark);
        read.entries = entries
            .into_iter()
            .map(|e| crate::cluster_log::EpochEntry {
                epoch: e.epoch,
                seq: e.seq,
                offset: e.offset,
                record: e.record,
            })
            .collect();
        Some(crate::cluster_log::VouchedRead {
            read,
            facts: facts?,
        })
    }

    async fn deliver(&self, replica: &NodeId, epoch: Epoch, op: &ReplOp) -> bool {
        let req_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (ack_tx, ack_rx) = oneshot::channel();
        let frame = PeerMessage::Replicate {
            req_id,
            epoch,
            op: op.clone(),
            queued: crate::peer::Queued::sampled(),
        };

        let sent = std::time::Instant::now();
        {
            let mut inner = self.lock();
            // Clone the sender so we hold no borrow of `inner` across the insert.
            let Some(tx) = inner.followers.get(replica).cloned() else {
                tracing::debug!(replica = %replica.0, "replicate: follower not registered");
                return false; // replica not connected → no ack toward quorum
            };
            // Register the pending request before sending, so a concurrent
            // fail_node/complete_ack can never race ahead of it.
            inner.pending.insert(
                req_id,
                Pending {
                    node: replica.clone(),
                    ack: ack_tx,
                },
            );
            if tx.send(frame).is_err() {
                // Link gone between register and send: drop the pending entry.
                inner.pending.remove(&req_id);
                return false;
            }
            tracing::debug!(replica = %replica.0, req_id, "replicate: queued to link");
        }

        // Resolved by complete_ack (the replica replied) or fail_node (link
        // dropped); a closed channel also reads as "not accepted". A wedged but
        // still-connected replica is bounded by the RPC timeout, after which the
        // pending entry is reaped and the append counts no ack toward quorum.
        let Ok(res) = tokio::time::timeout(self.rpc_timeout, ack_rx).await else {
            tracing::debug!(replica = %replica.0, req_id, "replicate: ack timed out");
            self.lock().pending.remove(&req_id);
            return false;
        };
        let accepted = res.unwrap_or(false);
        if accepted {
            crate::stage_timing::record(crate::stage_timing::Stage::ReplicateRtt, sent.elapsed());
        }
        accepted
    }

    async fn read_replica(
        &self,
        replica: &NodeId,
        key: &str,
    ) -> Option<crate::cluster_log::ReplicaRead> {
        // A link that pages reads in pages: a log over MAX_FRAME cannot be read
        // in one frame at all (#758).
        let paged = self
            .lock()
            .protos
            .get(replica)
            .is_some_and(|p| *p >= crate::peer::PROTO_REPLICA_READ_PAGED);
        if paged {
            return self.read_replica_paged(replica, key).await;
        }
        let req_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let mut inner = self.lock();
            let Some(tx) = inner.followers.get(replica).cloned() else {
                return None; // replica not connected
            };
            inner.pending_reads.insert(
                req_id,
                PendingRead {
                    node: replica.clone(),
                    reply: reply_tx,
                },
            );
            let frame = PeerMessage::ReplicaRead {
                req_id,
                key: key.to_string(),
            };
            if tx.send(frame).is_err() {
                inner.pending_reads.remove(&req_id);
                return None;
            }
        }
        // Bounded like deliver: a wedged replica must not hang a takeover recovery.
        let Ok(res) = tokio::time::timeout(self.rpc_timeout, reply_rx).await else {
            self.lock().pending_reads.remove(&req_id);
            return None;
        };
        let (watermark, complete, entries) = res.ok()?;
        Some(crate::cluster_log::ReplicaRead {
            watermark,
            complete,
            entries: entries
                .into_iter()
                .map(|e| crate::cluster_log::EpochEntry {
                    epoch: e.epoch,
                    seq: e.seq,
                    offset: e.offset,
                    record: e.record,
                })
                .collect(),
        })
    }

    async fn list_remote_keys(&self) -> Vec<String> {
        // Ask every connected replica for its key set and union the answers
        // (ADR 0042 T9, exhibit ⑥). Best-effort: an unreachable replica
        // contributes nothing. Sequential is fine — this runs on the off-loop
        // takeover scan, the mesh is small, and each ask is bounded by the RPC
        // timeout.
        let replicas: Vec<NodeId> = self.lock().followers.keys().cloned().collect();
        let mut keys: Vec<String> = Vec::new();
        for replica in replicas {
            if let Some(mut k) = self.keys_of(&replica).await {
                keys.append(&mut k);
            }
        }
        keys.sort_unstable();
        keys.dedup();
        keys
    }
}

#[cfg(test)]
mod tests {
    use super::PeerReplicaTransport;
    use crate::cluster_log::{ReplOp, ReplicaState, ReplicaTransport};
    use crate::peer::{self, PeerMessage};
    use crate::NodeId;
    use bytes::BytesMut;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
    use tokio::sync::mpsc;

    fn n(s: &str) -> NodeId {
        NodeId(s.to_string())
    }

    fn append(key: &str, offset: u64) -> ReplOp {
        ReplOp::Append {
            key: key.to_string(),
            offset,
            seq: offset,
            record: b"payload".to_vec(),
        }
    }

    /// Spawn the **leader side** pumps for one replica link over `leader_io`:
    /// drain `out_rx` (what `deliver` pushes) to the wire, and route inbound
    /// `ReplicateAck`s back into the transport. Mirrors what the hub does on a link.
    fn spawn_leader_link(
        transport: Arc<PeerReplicaTransport>,
        leader_io: DuplexStream,
        mut out_rx: mpsc::UnboundedReceiver<PeerMessage>,
    ) {
        let (mut rh, mut wh) = tokio::io::split(leader_io);
        // writer: out_rx -> wire
        tokio::spawn(async move {
            while let Some(msg) = out_rx.recv().await {
                let mut bytes = Vec::new();
                peer::encode(&msg, &mut bytes).unwrap();
                if wh.write_all(&bytes).await.is_err() {
                    break;
                }
            }
        });
        // reader: wire -> complete_ack
        tokio::spawn(async move {
            let mut buf = BytesMut::new();
            loop {
                match read_frame(&mut rh, &mut buf).await {
                    Some(PeerMessage::ReplicateAck {
                        req_id, accepted, ..
                    }) => {
                        transport.complete_ack(req_id, accepted);
                    }
                    Some(_) => {}
                    None => break,
                }
            }
        });
    }

    /// Spawn the **follower side** over `follower_io`: apply each `Replicate` to a
    /// shared `ReplicaState` and reply with a `ReplicateAck`. Mirrors the hub's
    /// inbound replication handler.
    fn spawn_follower_link(state: Arc<Mutex<ReplicaState>>, follower_io: DuplexStream) {
        let (mut rh, mut wh) = tokio::io::split(follower_io);
        tokio::spawn(async move {
            let mut buf = BytesMut::new();
            while let Some(msg) = read_frame(&mut rh, &mut buf).await {
                if let PeerMessage::Replicate {
                    req_id, epoch, op, ..
                } = msg
                {
                    let accepted = state.lock().unwrap().apply(epoch, &op);
                    let mut bytes = Vec::new();
                    peer::encode(
                        &PeerMessage::ReplicateAck {
                            req_id,
                            accepted,
                            queued: crate::peer::Queued::default(),
                        },
                        &mut bytes,
                    )
                    .unwrap();
                    if wh.write_all(&bytes).await.is_err() {
                        break;
                    }
                }
            }
        });
    }

    async fn read_frame(
        rh: &mut (impl tokio::io::AsyncRead + Unpin),
        buf: &mut BytesMut,
    ) -> Option<PeerMessage> {
        loop {
            if let Ok(Some(msg)) = peer::decode(buf) {
                return Some(msg);
            }
            let n = rh.read_buf(buf).await.ok()?;
            if n == 0 {
                return None;
            }
        }
    }

    /// Connect a leader transport to one follower replica over a duplex link and
    /// return the transport, the follower's shared state, and the follower id.
    fn wired() -> (Arc<PeerReplicaTransport>, Arc<Mutex<ReplicaState>>, NodeId) {
        let transport = Arc::new(PeerReplicaTransport::new());
        let follower = n("b");
        let state = Arc::new(Mutex::new(ReplicaState::new()));
        let (leader_io, follower_io) = tokio::io::duplex(64 * 1024);
        let (out_tx, out_rx) = mpsc::unbounded_channel();
        transport.register(follower.clone(), out_tx);
        spawn_leader_link(transport.clone(), leader_io, out_rx);
        spawn_follower_link(state.clone(), follower_io);
        (transport, state, follower)
    }

    #[tokio::test]
    async fn deliver_round_trips_and_applies_on_the_follower() {
        let (transport, state, b) = wired();
        assert!(transport.deliver(&b, 1, &append("c", 1)).await);
        assert!(transport.deliver(&b, 1, &append("c", 2)).await);
        // The follower stored both, over the wire.
        let offsets: Vec<u64> = state
            .lock()
            .unwrap()
            .entries("c")
            .into_iter()
            .map(|e| e.offset)
            .collect();
        assert_eq!(offsets, vec![1, 2]);
    }

    /// A stale-epoch op is rejected by the follower; the ack carries `accepted=false`
    /// and `deliver` reports it — fencing, over the wire.
    #[tokio::test]
    async fn stale_epoch_is_fenced_over_the_wire() {
        let (transport, state, b) = wired();
        // Follower advances to epoch 5 first.
        assert!(transport.deliver(&b, 5, &append("c", 1)).await);
        // A delivery at epoch 4 is fenced.
        assert!(!transport.deliver(&b, 4, &append("c", 2)).await);
        assert_eq!(state.lock().unwrap().fence_for_key("c"), 5);
    }

    /// Delivering to a replica that was never registered fails immediately (no ack
    /// to await) — an unreachable replica contributes nothing to quorum.
    #[tokio::test]
    async fn deliver_to_unknown_replica_is_false() {
        let transport = PeerReplicaTransport::new();
        assert!(!transport.deliver(&n("ghost"), 1, &append("c", 1)).await);
    }

    /// A replica whose link is up but **wedged** (it never answers) does not hang an
    /// append forever: the RPC timeout resolves the deliver to "not accepted" and
    /// reaps the in-flight entry, so the append can fall short of quorum and retry.
    #[tokio::test]
    async fn deliver_times_out_on_a_wedged_replica() {
        let transport = Arc::new(PeerReplicaTransport::with_timeout(Duration::from_millis(
            50,
        )));
        let b = n("b");
        // Registered (so the send succeeds) but never serviced — no ack ever comes.
        let (out_tx, _out_rx) = mpsc::unbounded_channel();
        transport.register(b.clone(), out_tx);
        assert!(!transport.deliver(&b, 1, &append("c", 1)).await);
    }

    /// Likewise a recovery-read against a wedged replica times out to `None` rather
    /// than hanging a takeover.
    #[tokio::test]
    async fn read_replica_times_out_on_a_wedged_replica() {
        let transport = Arc::new(PeerReplicaTransport::with_timeout(Duration::from_millis(
            50,
        )));
        let b = n("b");
        let (out_tx, _out_rx) = mpsc::unbounded_channel();
        transport.register(b.clone(), out_tx);
        assert!(transport.read_replica(&b, "k").await.is_none());
    }

    /// #758: a replica whose log is larger than one peer frame can carry is read in
    /// pages over a proto-10 link, and the assembled read is exactly the replica's
    /// (every entry above its watermark, in order, with its tags). A proto-9 link
    /// still gets the one-frame read.
    #[tokio::test]
    async fn a_log_larger_than_a_frame_is_read_in_pages() {
        use crate::cluster_log::{ReplOp, ReplicaState};
        let transport = Arc::new(PeerReplicaTransport::new());
        let b = n("b");
        // 12 records of 1 MiB: three 4 MiB pages, and over `MAX_FRAME` in total.
        let state = Arc::new(Mutex::new(ReplicaState::new()));
        {
            let mut r = state.lock().unwrap();
            for off in 1..=12u64 {
                assert!(r.apply(
                    2,
                    &ReplOp::Append {
                        key: "q/big".into(),
                        offset: off,
                        seq: off,
                        record: vec![u8::try_from(off).unwrap(); 1 << 20],
                    }
                ));
            }
            assert!(r.apply(
                2,
                &ReplOp::Truncate {
                    key: "q/big".into(),
                    up_to: 2
                }
            ));
        }
        let (tx, mut rx) = mpsc::unbounded_channel();
        transport.register_with_proto(b.clone(), tx, crate::peer::PROTO_REPLICA_READ_PAGED);
        let server = {
            let transport = transport.clone();
            let state = state.clone();
            tokio::spawn(async move {
                let mut pages = 0;
                let mut legacy = 0;
                while let Some(msg) = rx.recv().await {
                    match msg {
                        PeerMessage::ReplicaReadFrom {
                            req_id,
                            key,
                            after,
                            max_bytes,
                        } => {
                            pages += 1;
                            let r = state.lock().unwrap();
                            let wm = r.watermark(&key);
                            let (page, more) =
                                r.epoch_entries_page(&key, after.max(wm), max_bytes as usize);
                            let entries = page
                                .into_iter()
                                .map(|e| crate::peer::ReplicaEntryWire {
                                    offset: e.offset,
                                    epoch: e.epoch,
                                    seq: e.seq,
                                    record: e.record,
                                })
                                .collect();
                            transport.complete_read_chunk(req_id, wm, true, entries, more);
                        }
                        PeerMessage::ReplicaRead { req_id, .. } => {
                            legacy += 1;
                            transport.complete_read(req_id, 0, true, Vec::new());
                        }
                        _ => {}
                    }
                }
                (pages, legacy)
            })
        };

        let read = transport.read_replica(&b, "q/big").await.expect("read");
        assert_eq!(read.watermark, 2);
        assert!(read.complete);
        assert_eq!(
            read.entries.iter().map(|e| e.offset).collect::<Vec<_>>(),
            (3..=12).collect::<Vec<_>>(),
            "every entry above the watermark, in order"
        );
        assert!(read
            .entries
            .iter()
            .all(|e| e.epoch == 2 && e.seq == e.offset));
        assert!(read
            .entries
            .iter()
            .all(|e| e.record == vec![u8::try_from(e.offset).unwrap(); 1 << 20]));

        // The same replica behind a proto-9 link: the one-frame read.
        let (tx9, rx9) = mpsc::unbounded_channel();
        drop(rx9);
        transport.register(b.clone(), tx9);
        assert!(
            transport.read_replica(&b, "q/big").await.is_none(),
            "legacy path, no server"
        );
        transport.fail_node(&b);
        let (pages, legacy) = server.await.unwrap();
        assert_eq!(
            (pages, legacy),
            (3, 0),
            "three pages over the proto-10 link"
        );
    }

    /// #758: a paged read is all or nothing. A replica that stops answering after
    /// the first page, or claims more but sends nothing new, fails the whole read:
    /// the pages that did arrive are never returned as if they were the replica's
    /// whole copy.
    #[tokio::test]
    async fn a_paged_read_that_stops_short_fails_whole() {
        for stall in [true, false] {
            let transport = Arc::new(PeerReplicaTransport::with_timeout(Duration::from_millis(
                100,
            )));
            let b = n("b");
            let (tx, mut rx) = mpsc::unbounded_channel();
            transport.register_with_proto(b.clone(), tx, crate::peer::PROTO_REPLICA_READ_PAGED);
            let server = {
                let transport = transport.clone();
                tokio::spawn(async move {
                    let mut pages = 0;
                    while let Some(msg) = rx.recv().await {
                        if let PeerMessage::ReplicaReadFrom { req_id, after, .. } = msg {
                            pages += 1;
                            if pages == 1 {
                                // One real entry, and "more remain".
                                let entry = crate::peer::ReplicaEntryWire {
                                    offset: after + 1,
                                    epoch: 1,
                                    seq: 1,
                                    record: b"m".to_vec(),
                                };
                                transport.complete_read_chunk(req_id, 0, true, vec![entry], true);
                            } else if !stall {
                                // "More remain" again, but nothing new.
                                transport.complete_read_chunk(req_id, 0, true, Vec::new(), true);
                            }
                            // stall: never answer the second page (a crashed replica).
                        }
                    }
                })
            };
            assert!(
                transport.read_replica(&b, "q/k").await.is_none(),
                "a read that stops short must fail whole (stall={stall})"
            );
            transport.fail_node(&b);
            server.abort();
        }
    }

    /// A replica that holds offsets 4 and 5 of "q/k" above a mark of 3, nothing of
    /// "q/none", and of "q/low" only what is at or below the offset asked about. It
    /// answers for no other key. `asked` gets each page request's offset and budget.
    fn serve_offsets(
        transport: Arc<PeerReplicaTransport>,
        mut rx: mpsc::UnboundedReceiver<PeerMessage>,
        asked: Arc<Mutex<Vec<(u64, u32)>>>,
    ) -> tokio::task::JoinHandle<()> {
        let entry = |offset| crate::peer::ReplicaEntryWire {
            offset,
            epoch: 1,
            seq: offset,
            record: b"m".to_vec(),
        };
        tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                match msg {
                    PeerMessage::ReplicaReadFrom {
                        req_id,
                        key,
                        after,
                        max_bytes,
                    } => {
                        asked.lock().unwrap().push((after, max_bytes));
                        let held: Vec<_> = [4, 5].into_iter().filter(|o| *o > after).collect();
                        let page: Vec<_> = held.iter().take(1).map(|o| entry(*o)).collect();
                        match key.as_str() {
                            "q/k" => {
                                let more = held.len() > 1;
                                transport.complete_read_chunk(req_id, 3, true, page, more);
                            }
                            "q/none" => {
                                transport.complete_read_chunk(req_id, 0, true, Vec::new(), false);
                            }
                            // Not what was asked for: an entry at the offset.
                            "q/low" => {
                                let low = vec![entry(after)];
                                transport.complete_read_chunk(req_id, 0, true, low, false);
                            }
                            _ => {}
                        }
                    }
                    PeerMessage::ReplicaRead { req_id, key } => {
                        let held = match key.as_str() {
                            "q/k" => Some((3, vec![entry(4), entry(5)])),
                            "q/none" => Some((0, Vec::new())),
                            "q/low" => Some((0, vec![entry(2), entry(3)])),
                            _ => None,
                        };
                        if let Some((mark, entries)) = held {
                            transport.complete_read(req_id, mark, true, entries);
                        }
                    }
                    _ => {}
                }
            }
        })
    }

    /// Whether a replica holds an entry above an offset: one entry of a page from
    /// there on a link that pages reads, the whole read on one that does not, and no
    /// answer where there is no link or the replica does not reply.
    #[tokio::test]
    async fn what_a_replica_holds_above_an_offset_is_asked_by_one_small_page() {
        for paged in [true, false] {
            let transport = Arc::new(PeerReplicaTransport::with_timeout(Duration::from_millis(
                100,
            )));
            let b = n("b");
            let (tx, rx) = mpsc::unbounded_channel();
            if paged {
                transport.register_with_proto(b.clone(), tx, crate::peer::PROTO_REPLICA_READ_PAGED);
            } else {
                transport.register(b.clone(), tx);
            }
            let asked = Arc::new(Mutex::new(Vec::new()));
            let server = serve_offsets(transport.clone(), rx, asked.clone());
            let cases = [
                (&b, "q/k", 3, Some(true)),
                (&b, "q/k", 4, Some(true)),
                (&b, "q/k", 5, Some(false)),
                (&b, "q/none", 3, Some(false)),
                (&b, "q/low", 3, Some(false)),
                // A key the replica does not answer for, and a node with no link.
                (&b, "q/silent", 3, None),
                (&n("c"), "q/k", 3, None),
            ];
            for (node, key, above, holds) in cases {
                let said = transport.holds_above(node, key, above).await;
                assert_eq!(said, holds, "{key} above {above}, paged={paged}");
            }
            if paged {
                // From the offset asked about, and one entry's worth.
                let asked = asked.lock().unwrap().clone();
                assert_eq!(asked, [(3, 1), (4, 1), (5, 1), (3, 1), (3, 1), (3, 1)]);
            }
            transport.fail_node(&b);
            server.abort();
        }
    }

    /// A page of a group listing, with what it says of the copy.
    fn listing_page(
        keys: &[&str],
        next: Option<&str>,
        says: (bool, u64, &[&str]),
    ) -> super::ListingPage {
        let (filled, start, stamp) = says;
        super::ListingPage {
            keys: keys.iter().map(|key| (*key).to_owned()).collect(),
            next: next.map(str::to_owned),
            filled,
            start,
            stamp: stamp.iter().map(|n| (*n).to_owned()).collect(),
        }
    }

    type Listed = Option<crate::cluster_log::GroupListing>;

    /// A listing of group 3 from a replica on a link at 17, answered page by page
    /// with `pages`: the cursors it asked with, and what it gave.
    async fn listed(pages: Vec<super::ListingPage>) -> (Vec<String>, Listed) {
        let transport = Arc::new(PeerReplicaTransport::with_timeout(Duration::from_secs(30)));
        let b = n("b");
        let (tx, mut rx) = mpsc::unbounded_channel();
        transport.register_with_proto(b.clone(), tx, crate::peer::PROTO_AGREED_SETS);
        let listing = {
            let (transport, b) = (transport.clone(), b.clone());
            tokio::spawn(async move { transport.list_group(&b, 3).await })
        };
        let mut asked = Vec::new();
        for page in pages {
            let Some(PeerMessage::ReplicaGroupKeys {
                req_id,
                group,
                after,
                ..
            }) = rx.recv().await
            else {
                panic!("a page was not asked for");
            };
            assert_eq!(group, 3);
            asked.push(after);
            transport.complete_group_keys(req_id, page);
        }
        let listing = listing.await.unwrap();
        assert!(rx.try_recv().is_err(), "a page more was asked for");
        (asked, listing)
    }

    /// A link below proto 17 is never sent a group listing: a build that does not
    /// know the frame ends the link on it. The listing is "no answer" at once, and
    /// nothing is on the channel.
    #[tokio::test]
    async fn a_link_below_17_is_never_sent_a_group_listing() {
        for proto in [None, Some(crate::peer::PROTO_MAX)] {
            let transport = PeerReplicaTransport::with_timeout(Duration::from_secs(30));
            let b = n("b");
            let (tx, mut rx) = mpsc::unbounded_channel();
            match proto {
                None => transport.register(b.clone(), tx),
                Some(proto) => transport.register_with_proto(b.clone(), tx, proto),
            }
            let started = std::time::Instant::now();
            assert!(transport.list_group(&b, 3).await.is_none(), "{proto:?}");
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "it waited for an answer"
            );
            assert!(rx.try_recv().is_err(), "{proto:?}: a frame went out");
        }
    }

    /// The link's version is looked at for every page of a listing, with the sender
    /// the page is asked on. The first page is answered; then the link goes down and
    /// comes back below 17. The second page is not asked for, and the listing is "no
    /// answer".
    #[tokio::test]
    async fn a_listing_whose_link_came_back_below_17_stops() {
        let transport = Arc::new(PeerReplicaTransport::with_timeout(Duration::from_secs(30)));
        let b = n("b");
        let (tx, mut rx) = mpsc::unbounded_channel();
        transport.register_with_proto(b.clone(), tx, crate::peer::PROTO_AGREED_SETS);
        let listing = {
            let (transport, b) = (transport.clone(), b.clone());
            tokio::spawn(async move { transport.list_group(&b, 3).await })
        };
        let Some(PeerMessage::ReplicaGroupKeys { req_id, .. }) = rx.recv().await else {
            panic!("the first page was not asked for");
        };
        // No turn is given up between these three: the listing wakes with its first
        // page in hand and the link already back at the older version.
        let page = listing_page(&["q/a"], Some("q/a"), (true, 0, &[]));
        transport.complete_group_keys(req_id, page);
        transport.fail_node(&b);
        let (tx, mut again) = mpsc::unbounded_channel();
        transport.register_with_proto(b.clone(), tx, crate::peer::PROTO_MAX);
        assert!(listing.await.unwrap().is_none());
        assert!(
            again.try_recv().is_err(),
            "the link below 17 was sent a page"
        );
    }

    /// A group listing fails with its link, at once.
    #[tokio::test]
    async fn a_group_listing_fails_with_its_link() {
        let transport = Arc::new(PeerReplicaTransport::with_timeout(Duration::from_secs(30)));
        let b = n("b");
        let (tx, mut rx) = mpsc::unbounded_channel();
        transport.register_with_proto(b.clone(), tx, crate::peer::PROTO_AGREED_SETS);
        let listing = {
            let (transport, b) = (transport.clone(), b.clone());
            tokio::spawn(async move { transport.list_group(&b, 3).await })
        };
        assert!(rx.recv().await.is_some());
        let started = std::time::Instant::now();
        transport.fail_node(&b);
        assert!(listing.await.unwrap().is_none());
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "it waited out the timeout"
        );
    }

    /// A page without a key is followed by the next: a page walks rows that are no
    /// keys too, and says where it stopped. Each page is asked for after the `next`
    /// of the one before, the first after nothing. A key that does not lie after the
    /// cursor its page was asked with is not taken.
    #[tokio::test]
    async fn a_page_without_a_key_is_followed_by_the_next() {
        let says = (true, 2, &["a", "b"][..]);
        let pages = vec![
            listing_page(&["q/a"], Some("q/a"), says),
            listing_page(&[], Some("q/b"), says),
            listing_page(&["q/a", "q/c", "q/d"], None, says),
        ];
        let (asked, listing) = listed(pages).await;
        assert_eq!(asked, ["", "q/a", "q/b"]);
        let listing = listing.expect("a listing");
        assert_eq!(listing.keys, ["q/a", "q/c", "q/d"]);
        assert_eq!((listing.facts.filled, listing.facts.start), (true, 2));
        assert_eq!(listing.facts.stamp, [n("a"), n("b")].into_iter().collect());
    }

    /// What the pages of a listing say of the copy is taken at its least: a copy that
    /// was emptied between two pages vouches for no more than it did at either.
    #[tokio::test]
    async fn a_group_listing_takes_what_its_pages_say_of_the_copy_at_its_least() {
        let pages = vec![
            listing_page(&["q/a"], Some("q/a"), (true, 2, &["a", "b"])),
            listing_page(&[], None, (false, 5, &["a"])),
        ];
        let (_, listing) = listed(pages).await;
        let facts = listing.expect("a listing").facts;
        assert_eq!((facts.filled, facts.start), (false, 5));
        assert!(facts.stamp.is_empty(), "{:?}", facts.stamp);
    }

    /// A cursor that does not move fails the listing whole, where it would never
    /// end: a `next` that is the cursor the page was asked with, one before it, and
    /// an empty one on the first page.
    #[tokio::test]
    async fn a_cursor_that_does_not_move_fails_the_listing() {
        let says = (true, 0, &[][..]);
        let first = || listing_page(&["q/b"], Some("q/b"), says);
        for stuck in ["q/b", "q/a"] {
            let pages = vec![first(), listing_page(&["q/c"], Some(stuck), says)];
            let (asked, listing) = listed(pages).await;
            assert_eq!(asked, ["", "q/b"]);
            assert!(listing.is_none(), "a next of {stuck} after q/b");
        }
        let (_, listing) = listed(vec![listing_page(&[], Some(""), says)]).await;
        assert!(listing.is_none(), "an empty next on the first page");
    }

    /// A page of a read that carries the copy's facts, with what it says of the copy.
    fn vouched_page(
        offsets: &[u64],
        more: bool,
        says: (bool, bool, u64, &[&str]),
    ) -> super::VouchedPage {
        let (gap_free, filled, start, stamp) = says;
        super::VouchedPage {
            watermark: 0,
            gap_free,
            entries: offsets
                .iter()
                .map(|offset| crate::peer::ReplicaEntryWire {
                    offset: *offset,
                    epoch: 1,
                    seq: *offset,
                    record: b"m".to_vec(),
                })
                .collect(),
            more,
            filled,
            start,
            stamp: stamp.iter().map(|n| (*n).to_owned()).collect(),
        }
    }

    /// A link below proto 17 is never sent the read that carries a copy's facts: a
    /// build that does not know the frame ends the link on it. The read is "no
    /// answer" at once, and nothing is on the channel.
    #[tokio::test]
    async fn a_link_below_17_is_never_sent_a_vouched_read() {
        for proto in [None, Some(crate::peer::PROTO_MAX)] {
            let transport = PeerReplicaTransport::with_timeout(Duration::from_secs(30));
            let b = n("b");
            let (tx, mut rx) = mpsc::unbounded_channel();
            match proto {
                None => transport.register(b.clone(), tx),
                Some(proto) => transport.register_with_proto(b.clone(), tx, proto),
            }
            let started = std::time::Instant::now();
            assert!(
                transport.read_vouched(&b, "q/k").await.is_none(),
                "{proto:?}"
            );
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "it waited for an answer"
            );
            assert!(rx.try_recv().is_err(), "{proto:?}: a frame went out");
        }
    }

    /// Whether a read with facts can be asked of a replica goes by its link as it
    /// stands: no for a link below 17, also one registered without a version; yes for
    /// one at 17; and a replica with no link is not ruled out, before or after one.
    #[tokio::test]
    async fn a_link_below_17_cannot_be_asked_for_the_facts() {
        let transport = PeerReplicaTransport::with_timeout(Duration::from_secs(1));
        let b = n("b");
        assert!(transport.reads_facts(&b), "no link yet");
        let below = crate::peer::PROTO_AGREED_SETS - 1;
        let (tx, _rx) = mpsc::unbounded_channel();
        transport.register_with_proto(b.clone(), tx, below);
        assert!(!transport.reads_facts(&b), "a link at {below}");
        let (tx, _rx_at) = mpsc::unbounded_channel();
        transport.register_with_proto(b.clone(), tx, crate::peer::PROTO_AGREED_SETS);
        assert!(transport.reads_facts(&b), "a link at 17");
        let (tx, _rx_plain) = mpsc::unbounded_channel();
        transport.register(b.clone(), tx);
        assert!(!transport.reads_facts(&b), "a link without a version");
        transport.fail_node(&b);
        assert!(transport.reads_facts(&b), "the link is gone");
    }

    /// Every registration of a link gets a count of its own, so that whoever keeps
    /// what a node said can tell that the link it heard the node over was put
    /// aside for a new one, also where it never saw the link gone: the hub
    /// registers a new link over the old without failing the node first. A node
    /// without a link has no count, and another node's registration leaves a
    /// link's count as it is.
    #[test]
    fn a_link_registered_anew_has_another_count() {
        let transport = PeerReplicaTransport::with_timeout(Duration::from_secs(1));
        let (b, c) = (n("b"), n("c"));
        assert_eq!(transport.link(&b), None);
        let (tx, _rx) = mpsc::unbounded_channel();
        transport.register(b.clone(), tx);
        let first = transport.link(&b).expect("a link");
        let (tx, _rx_c) = mpsc::unbounded_channel();
        transport.register_with_proto(c.clone(), tx, crate::peer::PROTO_AGREED_SETS);
        assert_eq!(transport.link(&b), Some(first));
        assert!(transport.link(&c).is_some_and(|count| count != first));
        let (tx, _rx_anew) = mpsc::unbounded_channel();
        transport.register_with_proto(b.clone(), tx, crate::peer::PROTO_AGREED_SETS);
        let second = transport.link(&b).expect("a link");
        assert_ne!(second, first);
        transport.fail_node(&b);
        assert_eq!(transport.link(&b), None);
        assert!(!transport.linked(&b));
        let (tx, _rx_back) = mpsc::unbounded_channel();
        transport.register(b.clone(), tx);
        let third = transport.link(&b).expect("a link");
        assert!(third != first && third != second);
    }

    /// The link's version is looked at for every page, with the sender it is sent
    /// on. A link that went down after the first page and came back below 17 is sent
    /// no second page, and the read is "no answer".
    #[tokio::test]
    async fn a_vouched_read_whose_link_came_back_below_17_stops() {
        let transport = Arc::new(PeerReplicaTransport::with_timeout(Duration::from_secs(30)));
        let b = n("b");
        let (tx, mut rx) = mpsc::unbounded_channel();
        transport.register_with_proto(b.clone(), tx, crate::peer::PROTO_AGREED_SETS);
        let read = {
            let (transport, b) = (transport.clone(), b.clone());
            tokio::spawn(async move { transport.read_vouched(&b, "q/k").await })
        };
        let Some(PeerMessage::ReplicaReadVouched { req_id, after, .. }) = rx.recv().await else {
            panic!("the first page was not asked for");
        };
        assert_eq!(after, 0);
        // The link goes down and comes back at the older version, and only then does
        // the first page's answer arrive: late, for a request that has failed.
        transport.fail_node(&b);
        let (tx, mut again) = mpsc::unbounded_channel();
        transport.register_with_proto(b.clone(), tx, crate::peer::PROTO_MAX);
        transport.complete_read_vouched(req_id, vouched_page(&[1], true, (true, true, 0, &[])));
        assert!(read.await.unwrap().is_none());
        assert!(
            again.try_recv().is_err(),
            "the link below 17 was sent a page"
        );
    }

    /// A read that carries a copy's facts fails with its link, at once, and a page
    /// that says more remain and brings nothing new fails it whole.
    #[tokio::test]
    async fn a_vouched_read_fails_with_its_link() {
        let transport = Arc::new(PeerReplicaTransport::with_timeout(Duration::from_secs(30)));
        let b = n("b");
        let (tx, mut rx) = mpsc::unbounded_channel();
        transport.register_with_proto(b.clone(), tx, crate::peer::PROTO_AGREED_SETS);
        let spawn_read = |transport: &Arc<PeerReplicaTransport>| {
            let (transport, b) = (transport.clone(), b.clone());
            tokio::spawn(async move { transport.read_vouched(&b, "q/k").await })
        };
        let read = spawn_read(&transport);
        assert!(rx.recv().await.is_some());
        let started = std::time::Instant::now();
        transport.fail_node(&b);
        assert!(read.await.unwrap().is_none());
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "it waited out the timeout"
        );

        let (tx, mut rx) = mpsc::unbounded_channel();
        transport.register_with_proto(b.clone(), tx, crate::peer::PROTO_AGREED_SETS);
        let read = spawn_read(&transport);
        for _ in 0..2 {
            let Some(PeerMessage::ReplicaReadVouched { req_id, .. }) = rx.recv().await else {
                panic!("a page was not asked for");
            };
            let page = vouched_page(&[1], true, (true, true, 0, &[]));
            transport.complete_read_vouched(req_id, page);
        }
        assert!(
            read.await.unwrap().is_none(),
            "a page that brought nothing new"
        );
    }

    /// What the pages of one read say of the copy is taken at its least. A copy can
    /// change between two pages: it vouches for no more than it did at either.
    #[tokio::test]
    async fn a_vouched_read_takes_what_its_pages_say_of_the_copy_at_its_least() {
        type Says<'a> = (bool, bool, u64, &'a [&'a str]);
        let whole: Says = (true, true, 5, &["a", "b"]);
        let gappy: Says = (false, true, 5, &["a", "b"]);
        let unfilled: Says = (true, false, 5, &["a", "b"]);
        let later: Says = (true, true, 9, &["a", "b"]);
        let other: Says = (true, true, 5, &["a"]);
        let cases: [(Says, Says, Says); 9] = [
            (whole, whole, whole),
            (whole, gappy, gappy),
            (gappy, whole, gappy),
            (whole, unfilled, unfilled),
            (unfilled, whole, unfilled),
            // Emptied in between: the start went up. It does not come down again.
            (whole, later, later),
            (later, whole, later),
            // Another stamp on one page: no stamp.
            (whole, other, (true, true, 5, &[])),
            (other, whole, (true, true, 5, &[])),
        ];
        for (first, second, expected) in cases {
            let transport = Arc::new(PeerReplicaTransport::with_timeout(Duration::from_secs(30)));
            let b = n("b");
            let (tx, mut rx) = mpsc::unbounded_channel();
            transport.register_with_proto(b.clone(), tx, crate::peer::PROTO_AGREED_SETS);
            let read = {
                let (transport, b) = (transport.clone(), b.clone());
                tokio::spawn(async move { transport.read_vouched(&b, "q/k").await })
            };
            let mut asked = Vec::new();
            for (offsets, more, says) in [(&[1, 2][..], true, first), (&[3][..], false, second)] {
                let Some(PeerMessage::ReplicaReadVouched {
                    req_id, after, key, ..
                }) = rx.recv().await
                else {
                    panic!("a page was not asked for");
                };
                assert_eq!(key, "q/k");
                asked.push(after);
                transport.complete_read_vouched(req_id, vouched_page(offsets, more, says));
            }
            assert_eq!(
                asked,
                [0, 2],
                "each page from the last offset of the one before"
            );
            let got = read.await.unwrap().expect("a read");
            let offsets: Vec<u64> = got.read.entries.iter().map(|e| e.offset).collect();
            assert_eq!(offsets, [1, 2, 3]);
            let stamp: Vec<&str> = got.facts.stamp.iter().map(|n| n.0.as_str()).collect();
            let said = (
                got.read.complete,
                got.facts.filled,
                got.facts.start,
                &stamp[..],
            );
            assert_eq!(said, expected, "{first:?} then {second:?}");
        }
    }

    /// Catch-up requests (ADR 0043 P1/P3) reach a connected owner's link and
    /// silently no-op toward a disconnected one — the callers (sweep, drain)
    /// retry, so "no link yet" must be pending, never an error.
    #[tokio::test]
    async fn catch_up_requests_reach_the_owner_link() {
        let transport = PeerReplicaTransport::new();
        let (owner_tx, mut owner_rx) = mpsc::unbounded_channel();
        transport.register(n("owner"), owner_tx);

        transport.request_catch_up(&n("ghost"), "q/c"); // not connected: no-op
        transport.request_catch_up_to(&n("ghost"), "q/c", &n("x"));
        transport.request_catch_up(&n("owner"), "q/c");
        transport.request_catch_up_to(&n("owner"), "q/c", &n("x"));

        assert!(matches!(
            owner_rx.try_recv(),
            Ok(PeerMessage::ReplicaCatchUp { key }) if key == "q/c"
        ));
        assert!(
            matches!(owner_rx.try_recv(), Ok(PeerMessage::ReplicaCatchUpTo { target, .. }) if target == "x"),
            "the targeted request reaches the owner"
        );
        assert!(owner_rx.try_recv().is_err(), "nothing for the ghost leaked");
    }

    /// If a replica's link drops with a request in flight, `fail_node` resolves it
    /// to `false` rather than hanging forever.
    #[tokio::test]
    async fn fail_node_resolves_in_flight_requests() {
        let transport = Arc::new(PeerReplicaTransport::new());
        let b = n("b");
        // Register a follower whose receiver we keep alive (so the send succeeds)
        // but never service — no acks are ever produced.
        let (out_tx, _out_rx) = mpsc::unbounded_channel();
        transport.register(b.clone(), out_tx);

        let t2 = transport.clone();
        let b2 = b.clone();
        let handle = tokio::spawn(async move { t2.deliver(&b2, 1, &append("c", 1)).await });
        // Yield so the spawned deliver runs up to its await point, registering the
        // pending request (deliver inserts pending before awaiting). Then the link
        // "drops": fail_node must resolve the in-flight request rather than hang.
        tokio::task::yield_now().await;
        transport.fail_node(&b);
        assert!(
            !handle.await.unwrap(),
            "in-flight request fails on disconnect"
        );
    }
}
