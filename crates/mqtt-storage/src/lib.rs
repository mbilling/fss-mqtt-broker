//! Pluggable persistence boundaries for broker state.
//!
//! These traits are the seam that lets the broker run with an in-memory backend
//! on a single node, an embedded durable store, or a replicated cluster backend —
//! without the core knowing which. Keeping them narrow is what preserves
//! **linear scalability**: nothing here implies a global lock or coordinator.
//!
//! The [`SessionStore`] interface is **incremental** (`enqueue` / `pending` /
//! `ack`) rather than load-whole / save-whole. This matches the clustered design
//! in [ADR 0001](../../../docs/adr/0001-session-durability.md): the durable,
//! quorum-replicated write is the per-message `enqueue`; acknowledgements truncate
//! the queue lazily and may replicate asynchronously. Building the single-node
//! store against this same shape means the broker needs no second refactor when
//! the clustered backend lands.

use async_trait::async_trait;
use mqtt_core::{ClientId, Message, Subscription};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex};

pub mod app_props;
pub mod data_dir;
pub mod logged;
pub mod open;
pub mod persistent_log;
pub mod persistent_retained;
pub mod repl;
pub mod retained_log;
pub mod schema;

/// A monotonically increasing position within a single session's queue log.
///
/// Offsets are per-session. In a clustered backend the offset is assigned by the
/// session's replicated log; here it is a simple counter.
pub type Offset = u64;

/// One outbound QoS-2 delivery in flight across a crash (ADR 0057): the packet id the
/// subscriber knows it by, the durable offset of its message, and whether its PUBREC has
/// been seen (which decides PUBLISH+DUP versus PUBREL on resume).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutboundInflight {
    pub packet_id: u16,
    pub offset: Offset,
    pub pubrec_seen: bool,
}

/// Errors from a storage backend.
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    /// The requested session does not exist.
    #[error("not found")]
    NotFound,
    /// The backend cannot answer authoritatively *right now*, but the condition is
    /// **transient and self-healing**: the ownership lease is being reassigned, or a
    /// replication quorum is momentarily unreachable (ADR 0017). The caller must treat
    /// this as "not ready, retry" — never as "no session" — because a real, recoverable
    /// session may be on the other side of it. Distinct from [`Self::Backend`], which is
    /// a terminal failure.
    #[error("storage temporarily unavailable: {0}")]
    Unavailable(String),
    /// This node does not currently own the session's group — its ownership lease sits
    /// elsewhere. **Transient** (a reassignment in flight); a specialization of
    /// [`Self::Unavailable`] kept distinct so callers can observe the cause (ADR 0020).
    #[error("not the owning node for this group")]
    NotOwner,
    /// A replication quorum was momentarily unreachable, so the durable append/read
    /// could not be made safely. **Transient**; a specialization of [`Self::Unavailable`]
    /// kept distinct so callers can observe the cause (ADR 0020).
    #[error("no replication quorum")]
    NoQuorum,
    /// A backend-specific, **terminal** failure (I/O, serialization, engine error, ...).
    #[error("storage backend error: {0}")]
    Backend(String),
}

impl StorageError {
    /// Whether this error is a transient, retry-able condition (the lease in flux or a
    /// quorum momentarily unreachable — `Unavailable`/`NotOwner`/`NoQuorum`) rather than
    /// a terminal failure. The durable attach path retries on these (ADR 0017).
    #[must_use]
    pub fn is_transient(&self) -> bool {
        matches!(self, Self::Unavailable(_) | Self::NotOwner | Self::NoQuorum)
    }
}

/// The cluster-wide identity of one publish (issue #784): the node that accepted it
/// from its publisher, and that node's id for it.
///
/// Recorded with a queued copy so a REPLAY of the same publish — a takeover
/// window's re-delivery or re-route — can tell that a session already holds it,
/// typically because the node that died had stored it there before the session
/// moved. The id is unique per node across restarts (each process starts its id
/// space at a random point), so two lives of one node never collide in practice.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PublishOrigin {
    /// The node that accepted the publish.
    pub node: String,
    /// That node's id for the publish.
    pub id: u64,
}

/// A queued message together with the offset it was assigned on `enqueue`.
#[derive(Debug, Clone)]
pub struct QueuedMessage {
    /// The log offset assigned to this message.
    pub offset: Offset,
    /// The message payload and metadata.
    pub message: Message,
    /// Absolute expiry deadline in Unix epoch seconds (MQTT 5.0 Message Expiry
    /// Interval), or `None` for no expiry. A message past its deadline is dropped on
    /// replay rather than delivered (ADR 0009 §3).
    pub expiry_at: Option<u64>,
    /// The publish this copy came from, when the enqueue recorded one (issue #784).
    /// `None` for records written without it — by an older build, or by a path that
    /// has no publish identity (a Will, a spilled backlog).
    pub origin: Option<PublishOrigin>,
}

/// What a session's offline queue does when it is full (ADR 0001 §6 — a
/// dead-but-persistent client must not grow a queue without bound).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OverflowPolicy {
    /// Evict the oldest queued message(s) to make room for the new one
    /// (freshest-wins — the default; matches common broker behaviour and keeps
    /// the latest state available on reconnect).
    #[default]
    DropOldest,
    /// Keep the queue intact and drop the newly-arriving message.
    RejectNewest,
}

/// Per-session offline-queue bounds. A message-count cap (not a byte cap) is the
/// standard MQTT broker lever and the granularity a clustered backend shards on.
#[derive(Debug, Clone, Copy)]
pub struct QueueLimits {
    /// Maximum messages retained per session before `overflow` applies. Treated
    /// as at least 1.
    pub max_messages: usize,
    /// What happens to the message that would exceed `max_messages`.
    pub overflow: OverflowPolicy,
}

impl Default for QueueLimits {
    fn default() -> Self {
        // Bounded by default (anti-OOM) but generous enough not to surprise
        // legitimate large offline queues; operators tune it down.
        Self {
            max_messages: 100_000,
            overflow: OverflowPolicy::DropOldest,
        }
    }
}

/// The outcome of [`SessionStore::enqueue`]: whether the message was stored, and
/// what the queue cap cost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Enqueued {
    /// Stored at `offset`. `evicted` oldest messages were dropped to stay within
    /// the cap (0 unless the drop-oldest policy fired).
    Stored {
        /// The offset assigned to the stored message.
        offset: Offset,
        /// How many oldest messages were evicted to make room.
        evicted: u64,
    },
    /// The queue was full and the reject-newest policy dropped this message.
    Rejected,
}

/// The durability wait of a two-phase enqueue (ADR 0075): resolves to what
/// [`SessionStore::enqueue_with_expiry`] would have returned, once the append
/// is durable per its tier. `'static` by construction — it captures no borrow
/// of the store — so a session lane may hold several in flight while
/// continuing to submit in order.
pub struct PendingEnqueue(
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Enqueued, StorageError>> + Send>>,
);

impl std::fmt::Debug for PendingEnqueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PendingEnqueue")
    }
}

impl PendingEnqueue {
    /// An already-resolved pending — the one-shot (default) backend shape.
    #[must_use]
    pub fn ready(result: Result<Enqueued, StorageError>) -> Self {
        Self(Box::pin(std::future::ready(result)))
    }

    /// Wrap a future as the durability wait.
    #[must_use]
    pub fn new(
        fut: impl std::future::Future<Output = Result<Enqueued, StorageError>> + Send + 'static,
    ) -> Self {
        Self(Box::pin(fut))
    }

    /// The result, if already resolved — one poll with a no-op waker. The
    /// eager (default) backends resolve at construction, and a driver that
    /// completes those inline instead of scheduling a task for them keeps the
    /// non-pipelined paths byte-for-byte on their old timing (ADR 0075).
    pub fn try_ready(&mut self) -> Option<Result<Enqueued, StorageError>> {
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        match std::future::Future::poll(std::pin::Pin::new(self), &mut cx) {
            std::task::Poll::Ready(r) => Some(r),
            std::task::Poll::Pending => None,
        }
    }
}

impl std::future::Future for PendingEnqueue {
    type Output = Result<Enqueued, StorageError>;
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.0.as_mut().poll(cx)
    }
}

/// What the inbound QoS-2 dedup window already knew about a packet id
/// ([`SessionStore::record_received`]).
///
/// Three states, not two, and the third is the point (issue #238). MQTT's exactly-once
/// guarantee [MQTT-4.3.3-2] is a promise about flows the broker ACKNOWLEDGED: a client
/// whose PUBLISH earned no PUBREC MUST resend it [MQTT-4.4.0-1], and answering that
/// mandatory resend from the window would fabricate a success PUBREC for a message
/// nothing stored. Erasing the record instead re-fans-out a flow whose first attempt may
/// already have stored or delivered copies. So the window remembers the
/// ACKNOWLEDGEMENT — stable, one bit, version-free — rather than the reason for the
/// refusal, which is transient (brownout lifts) and would leak a growing enum into the
/// on-disk schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboundSighting {
    /// Never seen before. The record has just been written, held-but-unacknowledged.
    Fresh,
    /// Held, and its PUBREC was never released: the broker saw this id, attempted a
    /// fan-out and told the client NOTHING. Treat the resend exactly like a first
    /// sighting — re-decide it — except that no new record is written.
    HeldUnacked,
    /// Held, and its PUBREC WAS released. The only state that may answer a DUP with a
    /// plain success PUBREC and no fan-out, because it is the only state in which the
    /// exactly-once promise was ever made.
    HeldAcked,
}

/// Outcome of [`claim_session`](SessionStore::claim_session): whether the connecting
/// identity may use this client id's persistent session ([ADR 0031]).
///
/// [ADR 0031]: ../../../docs/adr/0031-session-identity-binding.md
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionClaim {
    /// The identity owns the session and may resume/take it over: a fresh session was
    /// created for it (`present = false`), or an existing session is owned by the same
    /// identity — or a legacy record carrying no owner, which adopts it (`present = true`).
    Granted {
        /// Mirrors [`ensure_session`](SessionStore::ensure_session): `true` if a session
        /// already existed (drives the CONNACK `session_present` flag).
        present: bool,
    },
    /// The persistent session already belongs to a **different** identity; the connect must
    /// be rejected — the claimant may not resume, take over, or inherit it.
    Denied {
        /// The stable subject of the identity that currently owns the session (for audit).
        owner: String,
    },
}

/// Durable storage for MQTT persistent sessions.
///
/// Implementations must be safe to shard by [`ClientId`]. The durability contract
/// is: once [`enqueue`](SessionStore::enqueue) returns `Ok`, the message survives
/// the failure of a single node (in a replicated backend), and a producer's
/// QoS≥1 PUBACK may be released. See [ADR 0001].
///
/// [ADR 0001]: ../../../docs/adr/0001-session-durability.md
/// The result of enumerating every stored session
/// ([`SessionStore::all_sessions`]): the sessions readable now, and whether the
/// scan saw everything (`complete = false` means at least one key was skipped
/// for a *transient* reason — retry the scan rather than treating the view as
/// the whole truth).
#[derive(Debug)]
pub struct SessionScan {
    /// Each readable session.
    pub sessions: Vec<ScannedSession>,
    /// Whether every stored key was either read or cleanly foreign.
    pub complete: bool,
    /// The sessions that made it incomplete, each with its error, at most
    /// [`SessionScan::UNREAD_KEPT`] of them (issue #1049): what an operator needs to
    /// see why a node's scans never complete.
    pub unread: Vec<(ClientId, String)>,
    /// How many sessions the scan could not read in all, `unread` holding the first.
    pub unread_total: usize,
}

impl SessionScan {
    /// How many unread sessions a scan names.
    pub const UNREAD_KEPT: usize = 16;

    /// A complete scan over `sessions`.
    #[must_use]
    pub fn complete(sessions: Vec<ScannedSession>) -> Self {
        Self {
            sessions,
            complete: true,
            unread: Vec::new(),
            unread_total: 0,
        }
    }
}

/// One stored session as [`SessionStore::all_sessions`] reads it: what a new owner needs
/// to materialise it and to expire it on time (ADR 0009 §3, ADR 0042 T9).
#[derive(Debug, Clone)]
pub struct ScannedSession {
    /// The session's client id.
    pub client: ClientId,
    /// The persisted subscription set.
    pub subscriptions: Vec<Subscription>,
    /// The absolute expiry deadline (Unix epoch seconds), written when the session's
    /// last connection detached; `None` while connected, for a never-expiring session,
    /// and for a connection that ended without a detach (a crash, a refused write).
    pub expiry_at: Option<u64>,
    /// The Session Expiry Interval of the session's last connection, in seconds
    /// (`u32::MAX` = never expires), or `None` when the record predates the field
    /// (written by 1.2.0 or earlier) — issue #1118. It is what lets a new owner expire a
    /// session that carries no deadline.
    pub expiry_interval: Option<u32>,
}

impl ScannedSession {
    /// A session with no recorded expiry interval.
    #[must_use]
    pub fn new(client: ClientId, subscriptions: Vec<Subscription>, expiry_at: Option<u64>) -> Self {
        Self {
            client,
            subscriptions,
            expiry_at,
            expiry_interval: None,
        }
    }
}

/// One session's WHOLE durable state, read for an online backup
/// ([ADR 0062](../../../docs/adr/0062-online-backup-and-restore.md)).
///
/// Everything a restore needs to reconstruct the session through the ordinary store API:
/// the owner binding (ADR 0031), subscriptions, the absolute expiry deadline (ADR 0009 §3),
/// the packet-id high-water (ADR 0007 T9), the inbound QoS-2 dedup window **with its
/// acknowledged bit** (issue #238), the outbound QoS-2 in-flight window with `pubrec_seen`
/// (ADR 0057), and the offline queue.
///
/// `epoch` / `high_offset` are the `(epoch, offset)` token pair the repo already uses to
/// order retained convergence (ADR 0037), stamped here as the **audit position** of this
/// record: the lease epoch a write to the session's queue would commit under at read time,
/// and the highest live queue offset the read saw. They are what makes one session's cut
/// citable, and what lets an import resolve the same client id appearing in two nodes'
/// exports (highest token wins).
#[derive(Debug, Clone)]
pub struct SessionExport {
    /// The session's client id.
    pub client: ClientId,
    /// The identity bound to the session (ADR 0031), or `None` for a legacy record.
    pub owner: Option<String>,
    /// The persisted subscription set.
    pub subscriptions: Vec<Subscription>,
    /// The absolute expiry deadline (Unix epoch seconds), or `None`.
    pub session_expiry_at: Option<u64>,
    /// The outbound packet-id high-water (0 = none allocated yet).
    pub last_packet_id: u16,
    /// The inbound QoS-2 dedup window: `(packet id, PUBREC released)` — the three-state
    /// distinction of [`InboundSighting`], flattened to the one bit that is durable.
    pub received_qos2: Vec<(u16, bool)>,
    /// The outbound QoS-2 deliveries in flight, with the queue offset each refers to.
    pub outbound_qos2: Vec<OutboundInflight>,
    /// The offline queue, in offset order.
    pub queue: Vec<QueuedMessage>,
    /// The lease epoch this record's queue would commit under (0 on backends with no
    /// lease plane).
    pub epoch: u64,
    /// The highest live queue offset seen (0 for an empty queue).
    pub high_offset: Offset,
}

/// The result of [`SessionStore::export_sessions`]: the sessions this node could read,
/// the ones it cleanly could not, and whether anything was missed for a *transient*
/// reason.
///
/// The three fields are the honesty of the whole backup. `not_owned` names the client ids
/// this node enumerated but whose values live on another node — the input to the import's
/// cross-file coverage check, which is what turns "run the export on every node" from an
/// instruction into a verified precondition. `complete = false` means at least one key
/// could not be read *yet* (no quorum mid-recovery): the caller must FAIL the backup, not
/// publish a file that silently omits sessions.
#[derive(Debug, Default)]
pub struct SessionExportScan {
    /// Every session read in full.
    pub sessions: Vec<SessionExport>,
    /// Client ids enumerated but owned elsewhere (a clean skip — another node's export
    /// holds them).
    pub not_owned: Vec<ClientId>,
    /// Whether every enumerated key was either read or cleanly foreign.
    pub complete: bool,
}

#[async_trait]
pub trait SessionStore: Send + Sync + std::fmt::Debug {
    /// Ensure a persistent session record exists for `client`.
    ///
    /// Returns `true` if a session already existed (used to set the CONNACK
    /// `session_present` flag), `false` if a fresh one was created.
    async fn ensure_session(&self, client: &ClientId) -> Result<bool, StorageError>;

    /// Replace the stored subscription set for a client.
    async fn set_subscriptions(
        &self,
        client: &ClientId,
        subscriptions: &[Subscription],
    ) -> Result<(), StorageError>;

    /// Load a client's stored subscriptions (empty if none / no session).
    async fn subscriptions(&self, client: &ClientId) -> Result<Vec<Subscription>, StorageError>;

    /// Append a message to the client's offline queue with no expiry. Convenience
    /// over [`enqueue_with_expiry`](Self::enqueue_with_expiry).
    async fn enqueue(
        &self,
        client: &ClientId,
        message: &Message,
    ) -> Result<Enqueued, StorageError> {
        self.enqueue_with_expiry(client, message, None).await
    }

    /// Append a message with an optional absolute expiry deadline (Unix epoch
    /// seconds — the MQTT 5.0 Message Expiry Interval applied to receipt time).
    ///
    /// This is the **durability-critical** write. A clustered backend
    /// quorum-replicates before returning; the producer's QoS≥1 PUBACK should be
    /// gated on it. The returned [`Enqueued`] reports whether the per-session
    /// queue cap evicted older messages or rejected this one (ADR 0001 §6). A
    /// message past its deadline is dropped on replay, not delivered (ADR 0009 §3).
    async fn enqueue_with_expiry(
        &self,
        client: &ClientId,
        message: &Message,
        expiry_at: Option<u64>,
    ) -> Result<Enqueued, StorageError>;

    /// Two-phase [`enqueue_with_expiry`](Self::enqueue_with_expiry) (ADR 0075):
    /// the call is the ordered SUBMIT — queue-cap policy, tier selection and
    /// offset assignment happen before it returns — and the returned
    /// [`PendingEnqueue`] resolves once the append is durable per its tier.
    /// A session's submits must be made in delivery order; the waits may then
    /// overlap, which is what lets a publisher's whole window replicate
    /// concurrently instead of one round trip at a time.
    ///
    /// The default performs the whole enqueue eagerly and returns an
    /// already-resolved pending — non-clustered backends stay exactly as
    /// before.
    async fn submit_enqueue_with_expiry(
        &self,
        client: &ClientId,
        message: &Message,
        expiry_at: Option<u64>,
    ) -> PendingEnqueue {
        PendingEnqueue::ready(self.enqueue_with_expiry(client, message, expiry_at).await)
    }

    /// [`enqueue_with_expiry`](Self::enqueue_with_expiry), recording which publish the
    /// copy came from (issue #784) so a later replay can recognise it with
    /// [`holds_origin`](Self::holds_origin). The default ignores `origin`: a backend
    /// that cannot record it makes a replay append a (`QoS` 1-legal) duplicate, never
    /// lose a message.
    async fn enqueue_tagged(
        &self,
        client: &ClientId,
        message: &Message,
        expiry_at: Option<u64>,
        origin: Option<&PublishOrigin>,
    ) -> Result<Enqueued, StorageError> {
        let _ = origin;
        self.enqueue_with_expiry(client, message, expiry_at).await
    }

    /// [`submit_enqueue_with_expiry`](Self::submit_enqueue_with_expiry), recording the
    /// publish's origin as [`enqueue_tagged`](Self::enqueue_tagged) does.
    async fn submit_enqueue_tagged(
        &self,
        client: &ClientId,
        message: &Message,
        expiry_at: Option<u64>,
        origin: Option<&PublishOrigin>,
    ) -> PendingEnqueue {
        match origin {
            // Nothing to record: keep the backend's own (possibly pipelined) submit.
            None => {
                self.submit_enqueue_with_expiry(client, message, expiry_at)
                    .await
            }
            // Eager, through `enqueue_tagged`, so a backend that records origins
            // only there still records this one.
            Some(_) => PendingEnqueue::ready(
                self.enqueue_tagged(client, message, expiry_at, origin)
                    .await,
            ),
        }
    }

    /// Whether `client`'s queue already holds a copy of the publish `origin` names
    /// (issue #784). Asked only by a REPLAY — a takeover window's re-delivery or
    /// re-route — never on a first delivery, so its O(queue) read stays off the
    /// message path. A record written without an origin never matches.
    async fn holds_origin(
        &self,
        client: &ClientId,
        origin: &PublishOrigin,
    ) -> Result<bool, StorageError> {
        const PAGE: usize = 1024;
        let mut after = 0;
        loop {
            let page = self.pending(client, after, PAGE).await?;
            if page.iter().any(|m| m.origin.as_ref() == Some(origin)) {
                return Ok(true);
            }
            match page.last() {
                Some(last) if page.len() == PAGE => after = last.offset,
                _ => return Ok(false),
            }
        }
    }

    /// Replay undelivered messages with offset strictly greater than `after`, up
    /// to `limit` items, in offset order. Used on reconnect / takeover.
    ///
    /// Pass `after = 0` to start from the beginning of the retained log.
    async fn pending(
        &self,
        client: &ClientId,
        after: Offset,
        limit: usize,
    ) -> Result<Vec<QueuedMessage>, StorageError>;

    /// Acknowledge delivery up to and including `up_to`, permitting the log to be
    /// truncated. Local-first; may replicate asynchronously. Redelivery of
    /// not-yet-truncated messages after a failover is spec-legal for `QoS` 1.
    async fn ack(&self, client: &ClientId, up_to: Offset) -> Result<(), StorageError>;

    /// Retire a prefix at the backend's full durability contract before clearing a
    /// `QoS` 2 outbound ID. Unlike `ack`, success must survive an owner loss; a quorum
    /// backend must commit the truncate to a write quorum. Unsupported backends fail
    /// closed rather than silently substituting the `QoS` 1 best-effort operation.
    async fn ack_durable(&self, _client: &ClientId, _up_to: Offset) -> Result<(), StorageError> {
        Err(StorageError::Backend(
            "durable queue retirement is unsupported".into(),
        ))
    }

    /// Record a sighting of an inbound QoS-2 PUBLISH with `packet_id`, and report what
    /// the exactly-once dedup window already knew about it.
    ///
    /// The window remembers TWO facts per id: that the id is held, and whether its
    /// PUBREC was ever released (see [`Self::ack_received`]). One bit, not the reason —
    /// see [`InboundSighting`] for why the distinction is the whole of issue #238's
    /// `QoS` 2 half.
    ///
    /// This is **replicated session state**: surviving failover is what keeps
    /// exactly-once holding across an owner change (ADR 0001 §5, ADR 0006 §4).
    async fn record_received(
        &self,
        client: &ClientId,
        packet_id: u16,
    ) -> Result<InboundSighting, StorageError>;

    /// Mark `packet_id`'s PUBREC as released, so a later DUP of that id may be
    /// answered from the window instead of being fanned out again.
    ///
    /// MUST be durable BEFORE the success PUBREC reaches the wire — the write-before-send
    /// rule of ADR 0057 / #124. A crash in the PUBREC→PUBREL window that lost the acked
    /// bit would make the post-failover resend re-fan-out, which is the very duplicate
    /// this records against.
    async fn ack_received(&self, client: &ClientId, packet_id: u16) -> Result<(), StorageError>;

    /// Clear `packet_id` from the QoS-2 dedup window once its PUBREL completes (or the
    /// flow ends at a v5 PUBREC ≥ 0x80, which frees the id by spec).
    async fn clear_received(&self, client: &ClientId, packet_id: u16) -> Result<(), StorageError>;

    /// The QoS-2 packet ids currently held — acknowledged or not — ascending, for
    /// resume / takeover reconciliation.
    async fn received(&self, client: &ClientId) -> Result<Vec<u16>, StorageError>;

    /// Record an OUTBOUND QoS-2 delivery going in flight under `packet_id`, carrying the
    /// durable queue offset of its message (ADR 0057). Written when the id is allocated,
    /// BEFORE the PUBLISH reaches the wire — the same write-before-send ordering as #124,
    /// because state recorded after the send is state a crash can orphan.
    ///
    /// This is the outbound mirror of [`Self::record_received`]: without it the message
    /// survives a broker crash (#124) but its packet id does not, the replay allocates a
    /// fresh id, the subscriber's dedup window cannot match it, and exactly-once quietly
    /// degrades to at-least-once across a restart. `QoS` 1 deliveries are deliberately NOT
    /// recorded — a fresh-id `DUP` redelivery is what at-least-once means.
    async fn record_outbound(
        &self,
        client: &ClientId,
        packet_id: u16,
        offset: Offset,
    ) -> Result<(), StorageError>;

    /// Advance `packet_id` to the released phase on PUBREC: the subscriber has the
    /// message, only the PUBREL/PUBCOMP exchange remains. After a crash, an entry in this
    /// phase resumes with PUBREL under the original id — never a second PUBLISH.
    async fn advance_outbound(&self, client: &ClientId, packet_id: u16)
        -> Result<(), StorageError>;

    /// Clear `packet_id` once its PUBCOMP arrives — the exactly-once handshake is done.
    async fn clear_outbound(&self, client: &ClientId, packet_id: u16) -> Result<(), StorageError>;

    /// The outbound QoS-2 deliveries currently in flight, ascending by packet id — read
    /// at session restore to resume each handshake mid-phrase.
    async fn outbound(&self, client: &ClientId) -> Result<Vec<OutboundInflight>, StorageError>;

    /// Allocate the next outbound packet id (`1..=65535`, wrapping, never `0`),
    /// persisting the advance so ids do not collide with still-in-flight ones after
    /// a failover.
    async fn next_packet_id(&self, client: &ClientId) -> Result<u16, StorageError>;

    /// Durably reserve a **block** of `count` outbound packet ids in one write, returning
    /// the base (the high-water *before* the reservation): the reserved ids are
    /// `base+1 ..= base+count` (mod 2¹⁶). The caller hands them out from memory and reserves
    /// the next block when the current one is spent — so a new owner, after a takeover,
    /// resumes past the prior owner's reserved high-water instead of restarting from 1 and
    /// colliding with a still-unacked id (ADR 0007 T9). Block reservation keeps the durable
    /// write off the per-message hot path.
    ///
    /// Reserves **only against an existing (persistent) session** — a `None` metadata record
    /// returns base `0` (in-memory allocation), so a clean session never materialises durable
    /// state. Default: `0` (non-durable stores / stubs).
    async fn reserve_packet_ids(
        &self,
        _client: &ClientId,
        _count: u16,
    ) -> Result<u16, StorageError> {
        Ok(0)
    }

    /// Remove the session and its queue entirely (clean start / session expiry).
    async fn remove(&self, client: &ClientId) -> Result<(), StorageError>;

    /// Persist the session's **absolute** MQTT 5.0 expiry deadline (Unix epoch seconds) —
    /// the wall-clock time a disconnected session should be discarded — or clear it
    /// (`None`) while the client is connected or for a never-expiring session (ADR 0009
    /// §3). Persisting it lets a new owner expire the session at the right time after a
    /// takeover rather than restarting the clock. Default: a no-op (stores without durable
    /// metadata, e.g. test stubs).
    async fn set_session_expiry(
        &self,
        _client: &ClientId,
        _deadline: Option<u64>,
    ) -> Result<(), StorageError> {
        Ok(())
    }

    /// [`set_session_expiry`](Self::set_session_expiry), recording in the same write the
    /// session's Session Expiry **interval** in seconds (`u32::MAX` = never expires).
    ///
    /// The deadline exists only once a connection detached; the interval is written at
    /// connect, so a session whose connection ended WITHOUT a detach (a crash while
    /// connected, a deadline write the store refused) still tells its next owner how long
    /// to keep it (issue #1118). Default: the deadline alone (stores without durable
    /// metadata, and wrappers that forward only `set_session_expiry`).
    async fn set_session_lifetime(
        &self,
        client: &ClientId,
        interval: u32,
        deadline: Option<u64>,
    ) -> Result<(), StorageError> {
        let _ = interval;
        self.set_session_expiry(client, deadline).await
    }

    /// Every session this store currently holds with a persisted expiry deadline, as
    /// `(client, deadline epoch secs)`. A new owner reads this after a takeover to
    /// schedule the expiry sweep for sessions it inherited (ADR 0009 §3). Default: empty.
    async fn expiring_sessions(&self) -> Result<Vec<(ClientId, u64)>, StorageError> {
        Ok(Vec::new())
    }

    /// Every session this store currently holds, with its persisted subscriptions and
    /// expiry deadline. A new owner reads this after a takeover to **materialize**
    /// inherited sessions into its routing table before their clients re-attach
    /// (ADR 0042 T9, exhibit ⑥) — without it, a publish arriving between the takeover
    /// and the first re-attach routes to nothing and is lost despite being acked.
    ///
    /// The scan also reports whether it is **complete** ([`SessionScan::complete`]):
    /// a replicated store skips a key whose group cannot be read *yet* (no quorum
    /// mid-recovery), and the caller must know its view may be missing sessions —
    /// an interest snapshot gossiped from an incomplete view erases knowledge peers
    /// still need (0043-P4 exhibit ②: the fast-restart void ack). A clean skip of a
    /// key owned by another node does NOT make the scan incomplete.
    ///
    /// Off the hot path. Default: empty and complete (stores without durable metadata).
    async fn all_sessions(&self) -> Result<SessionScan, StorageError> {
        Ok(SessionScan::complete(Vec::new()))
    }

    /// Ensure a persistent session for `client` and bind/verify its **owning identity** in
    /// one atomic step ([ADR 0031]). `owner` is the connecting principal's stable subject
    /// (the mTLS CN, username, or token subject; the shared `"anonymous"` principal under
    /// `allow_anonymous`).
    ///
    /// - No session yet → create it, record `owner`, return [`SessionClaim::Granted`] with
    ///   `present = false`.
    /// - Session exists owned by `owner` (or a legacy record with no recorded owner, which
    ///   adopts it) → `Granted { present: true }`.
    /// - Session exists owned by a *different* identity → [`SessionClaim::Denied`].
    ///
    /// This is the secure-by-default takeover/resume guard: it must be atomic so two racing
    /// principals cannot both believe they own a freshly-created session. The default
    /// implementation (stores without durable owner metadata — single-tenant/test stubs)
    /// delegates to [`ensure_session`](Self::ensure_session) and always grants, preserving
    /// pre-0031 behavior.
    ///
    /// [ADR 0031]: ../../../docs/adr/0031-session-identity-binding.md
    async fn claim_session(
        &self,
        client: &ClientId,
        _owner: &str,
    ) -> Result<SessionClaim, StorageError> {
        Ok(SessionClaim::Granted {
            present: self.ensure_session(client).await?,
        })
    }

    /// Read one session's whole durable state for an online backup (ADR 0062), or `None`
    /// if no session record exists.
    ///
    /// **The ordered-read contract, which is part of this trait's promise and not an
    /// implementation detail.** A session's durable state lives in two independent places
    /// (the queue and the metadata snapshot), so two reads are two instants and skew
    /// between them is unavoidable. An implementation MUST read the **queue first and the
    /// metadata second**, so the metadata is never OLDER than the queue. Every possible
    /// interleaving then resolves to a spec-legal outcome: a message acked and truncated
    /// between the two reads is redelivered (legal at `QoS` 1, suppressed at `QoS` 2 by
    /// the newer dedup window), and `last_packet_id` is always ≥ any id the queued
    /// messages could have used, so a restore can never reuse an id that is still live.
    /// The opposite order produces exactly those two corruptions.
    ///
    /// # Errors
    /// [`StorageError::NotOwner`] when the session's group is owned elsewhere (a clean
    /// skip — that node's export holds it); the transient/terminal errors of the backend
    /// otherwise. The default refuses: see [`Self::export_sessions`].
    async fn export_session(
        &self,
        _client: &ClientId,
    ) -> Result<Option<SessionExport>, StorageError> {
        Err(StorageError::Backend(
            "this session store does not support export".to_string(),
        ))
    }

    /// Every session this node can read, for an online backup (ADR 0062).
    ///
    /// Deliberately **no lossy default**: a store that cannot surface a session's owner
    /// and packet-id high-water must REFUSE rather than produce a file that looks like a
    /// backup and is not. A non-durable store has nothing to back up, and answering with
    /// an empty scan would let an operator schedule backups of nothing and never learn.
    ///
    /// # Errors
    /// [`StorageError::Backend`] on a store with no durable metadata (the default);
    /// otherwise the backend's own errors. A per-key transient failure does not error —
    /// it clears [`SessionExportScan::complete`], and the caller must fail the run.
    async fn export_sessions(&self) -> Result<SessionExportScan, StorageError> {
        Err(StorageError::Backend(
            "this session store does not support export".to_string(),
        ))
    }
}

/// Stores retained messages keyed by topic.
#[async_trait]
pub trait RetainedStore: Send + Sync + std::fmt::Debug {
    /// Set the retained message for a topic, or clear it if the payload is empty
    /// (per MQTT semantics, a zero-length retained PUBLISH deletes the retained
    /// message for that topic).
    async fn set(&self, message: &Message) -> Result<(), StorageError>;

    /// Return all retained messages whose topic matches the given filter.
    async fn matching(&self, filter: &str) -> Result<Vec<Message>, StorageError>;

    /// Return every retained message (including `$`-rooted topics), for the
    /// cross-node retained snapshot a peer sends on link-up (ADR 0014 §3).
    async fn all(&self) -> Result<Vec<Message>, StorageError>;

    /// The number of retained messages currently held, for the retained-message
    /// gauge (ADR 0020). The default materializes [`all`](Self::all); stores that
    /// can count without cloning every message should override it.
    async fn count(&self) -> Result<usize, StorageError> {
        Ok(self.all().await?.len())
    }

    /// Whether a retained message is held for this EXACT topic.
    ///
    /// A concrete topic, never a filter — this is the O(1) map question the retained
    /// QUOTA check asks at the cap ("would storing this GROW the set, or merely
    /// overwrite a topic we already hold?", ADR 0041 T4), which used to be answered
    /// by [`matching`](Self::matching) walking every retained message to return the
    /// one that could ever be equal. The default preserves exactly that answer for
    /// stores that cannot do better; both in-tree backends override it with a single
    /// hash lookup.
    async fn contains(&self, topic: &str) -> Result<bool, StorageError> {
        Ok(self.matching(topic).await?.iter().any(|m| m.topic == topic))
    }
}

// ---------------------------------------------------------------------------
// In-memory single-node implementations.
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
struct SessionEntry {
    subscriptions: Vec<Subscription>,
    queue: VecDeque<QueuedMessage>,
    next_offset: Offset,
    /// QoS-2 inbound packet ids received but not yet PUBREL-completed (dedup).
    received_qos2: BTreeSet<u16>,
    /// The SUBSET of `received_qos2` whose PUBREC was never released (issue #238).
    /// Mirrors the on-disk shape in `logged.rs` so the two implementations cannot drift.
    unacked_qos2: BTreeSet<u16>,
    /// Outbound QoS-2 in-flight: packet id → (queue offset, PUBREC seen). ADR 0057.
    outbound_qos2: BTreeMap<u16, (Offset, bool)>,
    /// Last outbound packet id allocated (0 = none yet).
    last_packet_id: u16,
    /// Absolute expiry deadline (Unix epoch secs) for a disconnected session, or `None`
    /// while connected / never-expiring (ADR 0009 §3).
    session_expiry_at: Option<u64>,
    /// The Session Expiry Interval of the last connection (issue #1118), as on disk.
    session_expiry_interval: Option<u32>,
    /// The authenticated identity that owns this session (ADR 0031). `None` only for a
    /// legacy entry created before owner binding; the next claim adopts it.
    owner: Option<String>,
}

/// A non-durable, single-process [`SessionStore`] backed by in-memory maps.
///
/// Suitable for single-node operation and tests. It satisfies the interface the
/// clustered backend will implement, but offers no cross-node durability: all
/// state is lost when the process exits.
#[derive(Debug, Default)]
pub struct MemorySessionStore {
    sessions: Mutex<HashMap<ClientId, SessionEntry>>,
    limits: QueueLimits,
}

impl MemorySessionStore {
    /// Create an empty store with default (bounded) queue limits.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Create an empty store with explicit per-session queue limits.
    #[must_use]
    pub fn with_limits(limits: QueueLimits) -> Self {
        Self {
            sessions: Mutex::new(HashMap::new()),
            limits,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<ClientId, SessionEntry>> {
        // A poisoned lock means another thread panicked while holding it; recover
        // the guard rather than propagating the panic, since session state is not
        // left in a torn state by our short critical sections.
        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[async_trait]
impl SessionStore for MemorySessionStore {
    async fn ensure_session(&self, client: &ClientId) -> Result<bool, StorageError> {
        let mut map = self.lock();
        let existed = map.contains_key(client);
        map.entry(client.clone()).or_default();
        Ok(existed)
    }

    async fn claim_session(
        &self,
        client: &ClientId,
        owner: &str,
    ) -> Result<SessionClaim, StorageError> {
        let mut map = self.lock();
        match map.get_mut(client) {
            None => {
                // Fresh session: create it and record the claiming owner.
                map.entry(client.clone()).or_default().owner = Some(owner.to_string());
                Ok(SessionClaim::Granted { present: false })
            }
            Some(entry) => match &entry.owner {
                // Legacy entry with no recorded owner adopts the claimant.
                None => {
                    entry.owner = Some(owner.to_string());
                    Ok(SessionClaim::Granted { present: true })
                }
                Some(existing) if existing == owner => Ok(SessionClaim::Granted { present: true }),
                Some(existing) => Ok(SessionClaim::Denied {
                    owner: existing.clone(),
                }),
            },
        }
    }

    async fn set_subscriptions(
        &self,
        client: &ClientId,
        subscriptions: &[Subscription],
    ) -> Result<(), StorageError> {
        let mut map = self.lock();
        map.entry(client.clone()).or_default().subscriptions = subscriptions.to_vec();
        Ok(())
    }

    async fn subscriptions(&self, client: &ClientId) -> Result<Vec<Subscription>, StorageError> {
        Ok(self
            .lock()
            .get(client)
            .map(|e| e.subscriptions.clone())
            .unwrap_or_default())
    }

    async fn enqueue_with_expiry(
        &self,
        client: &ClientId,
        message: &Message,
        expiry_at: Option<u64>,
    ) -> Result<Enqueued, StorageError> {
        self.enqueue_tagged(client, message, expiry_at, None).await
    }

    async fn enqueue_tagged(
        &self,
        client: &ClientId,
        message: &Message,
        expiry_at: Option<u64>,
        origin: Option<&PublishOrigin>,
    ) -> Result<Enqueued, StorageError> {
        let cap = self.limits.max_messages.max(1);
        let mut map = self.lock();
        let entry = map.entry(client.clone()).or_default();

        // Reject-newest: a full queue drops the arriving message, preserving the
        // offsets and order already present.
        if entry.queue.len() >= cap && self.limits.overflow == OverflowPolicy::RejectNewest {
            return Ok(Enqueued::Rejected);
        }
        // Drop-oldest: evict from the front until there is room for one more.
        // Offsets stay monotonic (next_offset never goes backwards), so `pending`
        // and `ack` remain correct across eviction.
        let mut evicted = 0u64;
        while entry.queue.len() >= cap {
            if entry.queue.pop_front().is_none() {
                break;
            }
            evicted += 1;
        }

        // Offsets are 1-based so that `0` is a valid "nothing yet" sentinel for
        // both `after` (pending) and `up_to` (ack).
        entry.next_offset += 1;
        let offset = entry.next_offset;
        entry.queue.push_back(QueuedMessage {
            offset,
            message: message.clone(),
            expiry_at,
            origin: origin.cloned(),
        });
        Ok(Enqueued::Stored { offset, evicted })
    }

    async fn pending(
        &self,
        client: &ClientId,
        after: Offset,
        limit: usize,
    ) -> Result<Vec<QueuedMessage>, StorageError> {
        // The queue is in offset order: `enqueue` appends a rising offset and eviction and
        // `ack` pop the front. So a page starts at a binary search, not a scan of the
        // whole queue, which a replay reading it a page at a time would repeat for every
        // page (0041-T19).
        Ok(self
            .lock()
            .get(client)
            .map(|e| {
                let start = e.queue.partition_point(|m| m.offset <= after);
                e.queue.range(start..).take(limit).cloned().collect()
            })
            .unwrap_or_default())
    }

    async fn ack(&self, client: &ClientId, up_to: Offset) -> Result<(), StorageError> {
        let mut map = self.lock();
        let entry = map.get_mut(client).ok_or(StorageError::NotFound)?;
        while entry.queue.front().is_some_and(|m| m.offset <= up_to) {
            entry.queue.pop_front();
        }
        Ok(())
    }

    async fn record_received(
        &self,
        client: &ClientId,
        packet_id: u16,
    ) -> Result<InboundSighting, StorageError> {
        let mut map = self.lock();
        let entry = map.entry(client.clone()).or_default();
        if entry.received_qos2.insert(packet_id) {
            entry.unacked_qos2.insert(packet_id);
            return Ok(InboundSighting::Fresh);
        }
        Ok(if entry.unacked_qos2.contains(&packet_id) {
            InboundSighting::HeldUnacked
        } else {
            InboundSighting::HeldAcked
        })
    }

    async fn ack_received(&self, client: &ClientId, packet_id: u16) -> Result<(), StorageError> {
        if let Some(entry) = self.lock().get_mut(client) {
            entry.unacked_qos2.remove(&packet_id);
        }
        Ok(())
    }

    async fn clear_received(&self, client: &ClientId, packet_id: u16) -> Result<(), StorageError> {
        if let Some(entry) = self.lock().get_mut(client) {
            entry.received_qos2.remove(&packet_id);
            entry.unacked_qos2.remove(&packet_id);
        }
        Ok(())
    }

    async fn received(&self, client: &ClientId) -> Result<Vec<u16>, StorageError> {
        Ok(self
            .lock()
            .get(client)
            .map(|e| e.received_qos2.iter().copied().collect())
            .unwrap_or_default())
    }

    async fn ack_durable(&self, client: &ClientId, up_to: Offset) -> Result<(), StorageError> {
        self.ack(client, up_to).await
    }

    async fn record_outbound(
        &self,
        client: &ClientId,
        packet_id: u16,
        offset: Offset,
    ) -> Result<(), StorageError> {
        self.lock()
            .entry(client.clone())
            .or_default()
            .outbound_qos2
            .insert(packet_id, (offset, false));
        Ok(())
    }

    async fn advance_outbound(
        &self,
        client: &ClientId,
        packet_id: u16,
    ) -> Result<(), StorageError> {
        if let Some(entry) = self.lock().get_mut(client) {
            if let Some(slot) = entry.outbound_qos2.get_mut(&packet_id) {
                slot.1 = true;
            }
        }
        Ok(())
    }

    async fn clear_outbound(&self, client: &ClientId, packet_id: u16) -> Result<(), StorageError> {
        if let Some(entry) = self.lock().get_mut(client) {
            entry.outbound_qos2.remove(&packet_id);
        }
        Ok(())
    }

    async fn outbound(&self, client: &ClientId) -> Result<Vec<OutboundInflight>, StorageError> {
        Ok(self
            .lock()
            .get(client)
            .map(|e| {
                e.outbound_qos2
                    .iter()
                    .map(|(&packet_id, &(offset, pubrec_seen))| OutboundInflight {
                        packet_id,
                        offset,
                        pubrec_seen,
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn next_packet_id(&self, client: &ClientId) -> Result<u16, StorageError> {
        let mut map = self.lock();
        let entry = map.entry(client.clone()).or_default();
        // 1..=65535, wrapping, never 0.
        entry.last_packet_id = if entry.last_packet_id == u16::MAX {
            1
        } else {
            entry.last_packet_id + 1
        };
        Ok(entry.last_packet_id)
    }

    async fn remove(&self, client: &ClientId) -> Result<(), StorageError> {
        self.lock().remove(client);
        Ok(())
    }

    async fn set_session_expiry(
        &self,
        client: &ClientId,
        deadline: Option<u64>,
    ) -> Result<(), StorageError> {
        // Only record a deadline against an existing session; nothing to expire otherwise.
        if let Some(entry) = self.lock().get_mut(client) {
            entry.session_expiry_at = deadline;
        }
        Ok(())
    }

    async fn set_session_lifetime(
        &self,
        client: &ClientId,
        interval: u32,
        deadline: Option<u64>,
    ) -> Result<(), StorageError> {
        if let Some(entry) = self.lock().get_mut(client) {
            entry.session_expiry_at = deadline;
            entry.session_expiry_interval = Some(interval);
        }
        Ok(())
    }

    async fn expiring_sessions(&self) -> Result<Vec<(ClientId, u64)>, StorageError> {
        Ok(self
            .lock()
            .iter()
            .filter_map(|(c, e)| e.session_expiry_at.map(|d| (c.clone(), d)))
            .collect())
    }

    async fn all_sessions(&self) -> Result<SessionScan, StorageError> {
        Ok(SessionScan::complete(
            self.lock()
                .iter()
                .map(|(c, e)| ScannedSession {
                    client: c.clone(),
                    subscriptions: e.subscriptions.clone(),
                    expiry_at: e.session_expiry_at,
                    expiry_interval: e.session_expiry_interval,
                })
                .collect(),
        ))
    }

    async fn reserve_packet_ids(&self, client: &ClientId, count: u16) -> Result<u16, StorageError> {
        // Only an existing session reserves; a missing one gets base 0 (in-memory).
        let mut map = self.lock();
        let Some(entry) = map.get_mut(client) else {
            return Ok(0);
        };
        let base = entry.last_packet_id;
        entry.last_packet_id = base.wrapping_add(count);
        Ok(base)
    }
}

// ---------------------------------------------------------------------------
// The retained set and its match index (issue #445's shape, mirrored).
// ---------------------------------------------------------------------------

/// The canonical allocation of a retained TOPIC: shared by the backing map's key
/// and the index's terminal, so indexing a topic costs a refcount, not a copy.
type TopicKey = Arc<str>;

/// One topic level in the retained match index. `+` and `#` are ordinary keys here
/// — a *topic* level spelled `+` is a literal — because in this index the wildcards
/// live in the FILTER being walked, never in the indexed strings.
#[derive(Debug, Default)]
struct RetainedNode {
    children: HashMap<String, RetainedNode>,
    /// Set when a retained topic ends at this node: **the same allocation** the
    /// backing map is keyed by.
    terminal: Option<TopicKey>,
}

impl Drop for RetainedNode {
    /// Dismantle the subtree iteratively. Node depth tracks the (client-supplied)
    /// topic length, so the derived recursive drop of nested `HashMap`s would
    /// otherwise overflow the stack and abort the broker when a deep topic's path
    /// is pruned or the store is torn down — the same hazard the insert, match, and
    /// remove walks avoid by staying iterative. Copied in shape from
    /// `mqtt_core::subscriptions`' `TrieNode`, for exactly the same reason.
    fn drop(&mut self) {
        let mut stack: Vec<RetainedNode> = self.children.drain().map(|(_, n)| n).collect();
        while let Some(mut node) = stack.pop() {
            stack.extend(node.children.drain().map(|(_, n)| n));
            // `node` now has no children; its own drop recurses no further.
        }
    }
}

/// A trie over retained TOPICS — the mirror of the subscription trie in
/// `mqtt_core::subscriptions`.
///
/// There, indexed FILTERS are walked against an incoming topic; here, indexed
/// TOPICS are walked against an incoming filter, because on the subscribe path it
/// is the filter that carries the wildcards. `+` descends into every child at that
/// level; `#` collects the whole subtree from the current node down, that node's
/// own terminal included (`a/#` matches `a`); a literal is one hash lookup. So a
/// SUBSCRIBE costs O(filter depth × branching it actually visits + matches)
/// instead of one `topic_matches` call per retained message in the broker.
///
/// Derived, never authoritative: [`RetainedState`] owns both this and the map they
/// index, behind one lock, and is the only writer of either.
#[derive(Debug, Default)]
struct RetainedIndex {
    root: RetainedNode,
}

impl RetainedIndex {
    /// Index `topic`, sharing the caller's allocation rather than copying it.
    fn insert(&mut self, topic: &TopicKey) {
        let mut node = &mut self.root;
        for level in topic.split('/') {
            node = node.children.entry(level.to_string()).or_default();
        }
        node.terminal = Some(TopicKey::clone(topic));
    }

    /// Drop `topic`'s terminal and prune the trailing chain of nodes it leaves
    /// empty. Two iterative passes, as in `subscriptions::trie_remove`: depth tracks
    /// the topic's level count, which is client-controlled input, so recursion here
    /// would let one deep retained PUBLISH overflow the stack and abort the broker.
    fn remove(&mut self, topic: &str) {
        let levels: Vec<&str> = topic.split('/').collect();
        // Pass 1 (immutable): confirm the path exists and find the deepest node on
        // it that OUTLIVES the removal — one holding its own terminal or a second
        // child once this topic's leaf is gone. The root always outlives it.
        let mut node = &self.root;
        let mut cut = 0usize; // index, on the path, of the deepest surviving node
        for (depth, level) in levels.iter().enumerate() {
            let Some(child) = node.children.get(*level) else {
                return; // topic not indexed — nothing to remove
            };
            if depth == 0 || node.terminal.is_some() || node.children.len() > 1 {
                cut = depth;
            }
            node = child;
        }
        // `node` is the leaf (index `levels.len()`); it outlives the removal iff it
        // still has children once we drop this terminal.
        if !node.children.is_empty() {
            cut = levels.len();
        }
        // Pass 2 (mutable): clear the terminal if the leaf survives, else detach the
        // whole dead chain at the surviving node — one child removal drops it all.
        let mut node = &mut self.root;
        if cut == levels.len() {
            for level in &levels {
                node = node
                    .children
                    .get_mut(*level)
                    .expect("path verified in pass 1");
            }
            node.terminal = None;
        } else {
            for level in &levels[..cut] {
                node = node
                    .children
                    .get_mut(*level)
                    .expect("path verified in pass 1");
            }
            node.children.remove(levels[cut]);
        }
    }

    /// Every indexed topic matching `filter`, via one walk of the FILTER's levels.
    /// The callback fires in unspecified order and at most once per topic (a topic
    /// is one trie path, and each `(node, depth)` frame is reachable once).
    ///
    /// Agrees with [`mqtt_core::topic_matches`] pair for pair — pinned by an
    /// equivalence corpus in this module's tests — including its two edges: `#`
    /// matches from its parent level down and makes any later filter level
    /// unreachable, and a filter opening with a wildcard never reaches a `$`-rooted
    /// topic [MQTT-4.7.2-1], at the FIRST level only.
    fn for_each_match<'a>(&'a self, filter: &str, mut cb: impl FnMut(&'a TopicKey)) {
        let levels: Vec<&str> = filter.split('/').collect();
        // Exactly `topic_matches`' own test, on the filter's first character: a
        // literal first level starting with `+`/`#` can only equal a topic level
        // starting with the same character, which is never `$`-rooted, so the two
        // spellings of the rule cannot disagree.
        let skip_dollar = matches!(filter.chars().next(), Some('+' | '#'));
        // Iterative: recursion depth would otherwise track filter depth, which is
        // client-controlled input.
        let mut stack: Vec<(&RetainedNode, usize, bool)> = vec![(&self.root, 0, skip_dollar)];
        while let Some((node, depth, at_root)) = stack.pop() {
            if depth == levels.len() {
                // Filter exhausted: only a topic ending exactly here matches.
                if let Some(topic) = &node.terminal {
                    cb(topic);
                }
                continue;
            }
            match levels[depth] {
                // `#` matches this level and every level below it — and
                // `topic_matches` returns AT the `#`, so any remaining filter levels
                // are unreachable and the entire subtree matches, this node's own
                // terminal included ("a/#" matches "a").
                "#" => {
                    let mut subtree = vec![(node, at_root)];
                    while let Some((n, root_frame)) = subtree.pop() {
                        if let Some(topic) = &n.terminal {
                            cb(topic);
                        }
                        for (level, child) in &n.children {
                            if root_frame && level.starts_with('$') {
                                continue;
                            }
                            subtree.push((child, false));
                        }
                    }
                }
                // `+` matches exactly one level, whatever it spells (`+`, `#` and
                // the empty level included) — but a level must EXIST, which is what
                // descending into a child means.
                "+" => {
                    for (level, child) in &node.children {
                        if at_root && level.starts_with('$') {
                            continue;
                        }
                        stack.push((child, depth + 1, false));
                    }
                }
                // A literal level: one hash lookup. `at_root` is irrelevant here —
                // a literal can only reach the identically-spelled topic level.
                level => {
                    if let Some(child) = node.children.get(level) {
                        stack.push((child, depth + 1, false));
                    }
                }
            }
        }
    }
}

/// The retained set behind ONE lock: `by_topic` is the authority (`all`, `count`,
/// `contains` read it), and `index` is a derived match index over the same topics.
/// Every mutation goes through [`insert`](Self::insert) / [`remove`](Self::remove),
/// which move both together, so the two cannot disagree about which topics exist —
/// the property that lets `matching` trust the index and never fall back to a scan.
///
/// Shared by both in-tree backends: the persistent store rebuilds one of these from
/// disk on `open`, which is why a reopened database indexes exactly what it holds.
#[derive(Debug, Default)]
pub(crate) struct RetainedState {
    by_topic: HashMap<TopicKey, Message>,
    index: RetainedIndex,
}

impl RetainedState {
    /// Store `message` under `topic` (overwriting any current value), indexing the
    /// topic if it is new. The only insert path: `set` and the persistent store's
    /// reload both come through here, so no caller can add a topic the index misses.
    pub(crate) fn insert(&mut self, topic: &str, message: Message) {
        if let Some(slot) = self.by_topic.get_mut(topic) {
            *slot = message; // already indexed; the index keys on the topic only
        } else {
            let key: TopicKey = TopicKey::from(topic);
            self.index.insert(&key);
            self.by_topic.insert(key, message);
        }
    }

    /// Drop `topic`'s retained message and its index entry.
    pub(crate) fn remove(&mut self, topic: &str) {
        if self.by_topic.remove(topic).is_some() {
            self.index.remove(topic);
        }
    }

    /// Apply one [`RetainedStore::set`]: an empty payload clears the topic (MQTT
    /// zero-length retained-PUBLISH semantics), anything else stores it.
    pub(crate) fn set(&mut self, message: &Message) {
        if message.payload.is_empty() {
            self.remove(&message.topic);
        } else {
            self.insert(&message.topic, message.clone());
        }
    }

    /// Every retained message whose topic matches `filter`.
    pub(crate) fn matching(&self, filter: &str) -> Vec<Message> {
        // The fast path, and the common one: a filter with no wildcard CHARACTER
        // anywhere matches the one topic spelled exactly like it and nothing else
        // (the `$` rule needs a leading wildcard to bite, and level-by-level
        // equality at equal depth is string equality). One hash lookup.
        if !filter.contains('+') && !filter.contains('#') {
            return self.by_topic.get(filter).cloned().into_iter().collect();
        }
        let mut out = Vec::new();
        self.index.for_each_match(filter, |topic| {
            if let Some(m) = self.by_topic.get(topic) {
                out.push(m.clone());
            }
        });
        out
    }

    /// Whether an exact topic is retained. One hash lookup.
    pub(crate) fn contains(&self, topic: &str) -> bool {
        self.by_topic.contains_key(topic)
    }

    /// Every retained message.
    pub(crate) fn all(&self) -> Vec<Message> {
        self.by_topic.values().cloned().collect()
    }

    /// How many topics are retained.
    pub(crate) fn len(&self) -> usize {
        self.by_topic.len()
    }
}

/// A non-durable, single-process [`RetainedStore`].
#[derive(Debug, Default)]
pub struct MemoryRetainedStore {
    state: Mutex<RetainedState>,
}

impl MemoryRetainedStore {
    /// Create an empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, RetainedState> {
        // A poisoned lock means another thread panicked while holding it; recover
        // the guard rather than propagating the panic — the map and its index are
        // moved together under this lock, so neither is left torn.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[async_trait]
impl RetainedStore for MemoryRetainedStore {
    async fn set(&self, message: &Message) -> Result<(), StorageError> {
        self.lock().set(message);
        Ok(())
    }

    async fn matching(&self, filter: &str) -> Result<Vec<Message>, StorageError> {
        Ok(self.lock().matching(filter))
    }

    async fn all(&self) -> Result<Vec<Message>, StorageError> {
        Ok(self.lock().all())
    }

    async fn count(&self) -> Result<usize, StorageError> {
        Ok(self.lock().len())
    }

    async fn contains(&self, topic: &str) -> Result<bool, StorageError> {
        Ok(self.lock().contains(topic))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Enqueued, InboundSighting, MemoryRetainedStore, MemorySessionStore, Offset, OverflowPolicy,
        QueueLimits, QueuedMessage, RetainedStore, SessionClaim, SessionStore, StorageError,
    };
    use async_trait::async_trait;
    use bytes::Bytes;
    use mqtt_core::{topic_matches, ClientId, Message, QoS};

    fn cid(s: &str) -> ClientId {
        ClientId(s.into())
    }

    /// Offset of a `Stored` outcome; panics on `Rejected` (the tests that expect
    /// rejection assert it explicitly).
    fn offset_of(e: Enqueued) -> Offset {
        match e {
            Enqueued::Stored { offset, .. } => offset,
            Enqueued::Rejected => panic!("unexpected reject"),
        }
    }

    /// Current queue offsets for a client (oldest first).
    async fn offsets(store: &MemorySessionStore, c: &ClientId) -> Vec<Offset> {
        store
            .pending(c, 0, usize::MAX)
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.offset)
            .collect()
    }

    fn msg(topic: &str, payload: &'static [u8]) -> Message {
        Message::new(
            topic.to_string(),
            bytes::Bytes::from_static(payload),
            QoS::AtLeastOnce,
            false,
        )
    }

    #[tokio::test]
    async fn enqueue_assigns_monotonic_offsets_and_replays() {
        let store = MemorySessionStore::new();
        let c = cid("client");
        assert!(!store.ensure_session(&c).await.unwrap(), "fresh session");
        assert!(store.ensure_session(&c).await.unwrap(), "now it exists");

        let o0 = offset_of(store.enqueue(&c, &msg("a", b"0")).await.unwrap());
        let o1 = offset_of(store.enqueue(&c, &msg("a", b"1")).await.unwrap());
        let o2 = offset_of(store.enqueue(&c, &msg("a", b"2")).await.unwrap());
        assert_eq!((o0, o1, o2), (1, 2, 3));

        let all = store.pending(&c, 0, 100).await.unwrap();
        assert_eq!(all.len(), 3);

        // Replay only what's after o0.
        let after_first = store.pending(&c, o0, 100).await.unwrap();
        assert_eq!(after_first.len(), 2);
        assert_eq!(after_first[0].offset, 2);

        // Limit is honored.
        assert_eq!(store.pending(&c, 0, 2).await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn claim_session_binds_then_guards_the_owner() {
        let store = MemorySessionStore::new();
        let c = cid("client");

        // First claim creates the session and records the owner.
        assert_eq!(
            store.claim_session(&c, "alice").await.unwrap(),
            SessionClaim::Granted { present: false }
        );
        // The owner reclaims it (present).
        assert_eq!(
            store.claim_session(&c, "alice").await.unwrap(),
            SessionClaim::Granted { present: true }
        );
        // A different identity is denied, and told who owns it (for audit).
        assert_eq!(
            store.claim_session(&c, "mallory").await.unwrap(),
            SessionClaim::Denied {
                owner: "alice".to_string()
            }
        );
    }

    #[tokio::test]
    async fn a_legacy_session_without_an_owner_adopts_its_next_claimant() {
        let store = MemorySessionStore::new();
        let c = cid("client");
        // A session created before owner binding (no owner recorded).
        assert!(!store.ensure_session(&c).await.unwrap());
        // The next claim adopts the claimant as owner...
        assert_eq!(
            store.claim_session(&c, "alice").await.unwrap(),
            SessionClaim::Granted { present: true }
        );
        // ...and thereafter guards against a different identity.
        assert_eq!(
            store.claim_session(&c, "mallory").await.unwrap(),
            SessionClaim::Denied {
                owner: "alice".to_string()
            }
        );
    }

    #[tokio::test]
    async fn ack_truncates_the_log() {
        let store = MemorySessionStore::new();
        let c = cid("client");
        store.ensure_session(&c).await.unwrap();
        for i in 0..5u8 {
            let o = offset_of(store.enqueue(&c, &msg("a", b"x")).await.unwrap());
            assert_eq!(u64::from(i) + 1, o); // 1-based: 1..=5
        }
        store.ack(&c, 2).await.unwrap(); // ack offsets 1,2
        let remaining = store.pending(&c, 0, 100).await.unwrap();
        assert_eq!(remaining.len(), 3); // 3,4,5 remain
        assert_eq!(remaining[0].offset, 3);
    }

    /// Re-delivering an ack (or a stale, already-truncated offset) must be a
    /// no-op — failovers replay acks, and a panic or over-truncation here would
    /// lose messages.
    #[tokio::test]
    async fn ack_is_idempotent_and_ignores_stale_offsets() {
        let store = MemorySessionStore::new();
        let c = cid("client");
        store.ensure_session(&c).await.unwrap();
        for _ in 0..3 {
            store.enqueue(&c, &msg("a", b"x")).await.unwrap();
        }
        store.ack(&c, 2).await.unwrap();
        store.ack(&c, 2).await.unwrap(); // repeat
        store.ack(&c, 1).await.unwrap(); // stale
        let remaining = store.pending(&c, 0, 100).await.unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].offset, 3);
    }

    /// Walking the queue page by page (the reconnect-replay pattern) visits
    /// every message exactly once, in offset order.
    #[tokio::test]
    async fn pending_pages_through_the_log_in_offset_order() {
        let store = MemorySessionStore::new();
        let c = cid("client");
        store.ensure_session(&c).await.unwrap();
        for _ in 0..5 {
            store.enqueue(&c, &msg("a", b"x")).await.unwrap();
        }
        let mut seen = Vec::new();
        let mut after = 0;
        loop {
            let page = store.pending(&c, after, 2).await.unwrap();
            if page.is_empty() {
                break;
            }
            after = page.last().unwrap().offset;
            seen.extend(page.into_iter().map(|m| m.offset));
        }
        assert_eq!(seen, vec![1, 2, 3, 4, 5]);
    }

    /// A page starts after `after` wherever the front of the queue now is: eviction
    /// and `ack` leave a gap below it, and `after` can point into that gap, at the
    /// front, or past the end.
    #[tokio::test]
    async fn pending_starts_after_the_gap_eviction_and_ack_leave() {
        let store = MemorySessionStore::with_limits(QueueLimits {
            max_messages: 4,
            overflow: OverflowPolicy::DropOldest,
        });
        let c = cid("client");
        store.ensure_session(&c).await.unwrap();
        for _ in 0..10 {
            store.enqueue(&c, &msg("a", b"x")).await.unwrap();
        }
        let offsets =
            |page: Vec<QueuedMessage>| page.into_iter().map(|m| m.offset).collect::<Vec<_>>();
        assert_eq!(
            offsets(store.pending(&c, 0, 10).await.unwrap()),
            [7, 8, 9, 10]
        );
        assert_eq!(offsets(store.pending(&c, 3, 2).await.unwrap()), [7, 8]);
        assert_eq!(offsets(store.pending(&c, 8, 10).await.unwrap()), [9, 10]);
        store.ack(&c, 8).await.unwrap();
        assert_eq!(offsets(store.pending(&c, 0, 10).await.unwrap()), [9, 10]);
        assert!(store.pending(&c, 10, 10).await.unwrap().is_empty());
        assert!(store.pending(&c, 99, 10).await.unwrap().is_empty());
    }

    /// Subscriptions are replaced wholesale and survive until the session is
    /// removed (broker-restart reconciliation depends on this).
    #[tokio::test]
    async fn subscriptions_roundtrip_and_replace() {
        let store = MemorySessionStore::new();
        let c = cid("client");
        let sub = |f: &str| mqtt_core::Subscription {
            filter: f.to_string(),
            max_qos: QoS::AtMostOnce,
            no_local: false,
            sub_id: None,
        };
        store
            .set_subscriptions(&c, &[sub("a/#"), sub("b/+")])
            .await
            .unwrap();
        let got = store.subscriptions(&c).await.unwrap();
        assert_eq!(got.len(), 2);

        // Replacement is wholesale, not a merge.
        store.set_subscriptions(&c, &[sub("c")]).await.unwrap();
        let got = store.subscriptions(&c).await.unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].filter, "c");

        store.remove(&c).await.unwrap();
        assert!(store.subscriptions(&c).await.unwrap().is_empty());
    }

    /// The QoS-2 dedup window and the outbound packet-id counter — the exactly-once
    /// state (ADR 0006 §4).
    #[tokio::test]
    async fn qos2_dedup_and_packet_id_allocation() {
        let store = MemorySessionStore::new();
        let c = cid("client");
        // First receipt of a packet id is new; a duplicate re-send is not. Until its
        // PUBREC is released the duplicate reports HELD-UNACKED, not HELD-ACKED
        // (issue #238): the broker has said nothing about it yet.
        assert_eq!(
            store.record_received(&c, 7).await.unwrap(),
            InboundSighting::Fresh
        );
        assert_eq!(
            store.record_received(&c, 7).await.unwrap(),
            InboundSighting::HeldUnacked
        );
        store.ack_received(&c, 7).await.unwrap();
        assert_eq!(
            store.record_received(&c, 7).await.unwrap(),
            InboundSighting::HeldAcked
        );
        assert_eq!(
            store.record_received(&c, 9).await.unwrap(),
            InboundSighting::Fresh
        );
        assert_eq!(store.received(&c).await.unwrap(), vec![7, 9]);
        // Completing one frees it; a later re-use is new again.
        store.clear_received(&c, 7).await.unwrap();
        assert_eq!(store.received(&c).await.unwrap(), vec![9]);
        assert_eq!(
            store.record_received(&c, 7).await.unwrap(),
            InboundSighting::Fresh
        );

        // Outbound packet ids advance 1, 2, 3, ... (never 0).
        let p = cid("producer");
        assert_eq!(store.next_packet_id(&p).await.unwrap(), 1);
        assert_eq!(store.next_packet_id(&p).await.unwrap(), 2);
        assert_eq!(store.next_packet_id(&p).await.unwrap(), 3);

        // Removing the session clears its dedup window.
        store.remove(&c).await.unwrap();
        assert!(store.received(&c).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn remove_clears_session() {
        let store = MemorySessionStore::new();
        let c = cid("client");
        store.enqueue(&c, &msg("a", b"x")).await.unwrap();
        store.remove(&c).await.unwrap();
        assert!(!store.ensure_session(&c).await.unwrap(), "session gone");
        assert!(store.pending(&c, 0, 100).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn retained_set_get_and_clear() {
        let store = MemoryRetainedStore::new();
        store.set(&msg("sensors/a/temp", b"21")).await.unwrap();
        store.set(&msg("sensors/b/temp", b"22")).await.unwrap();

        assert_eq!(store.matching("sensors/+/temp").await.unwrap().len(), 2);
        assert_eq!(store.matching("sensors/a/temp").await.unwrap().len(), 1);

        // Empty payload clears the retained message.
        store.set(&msg("sensors/a/temp", b"")).await.unwrap();
        assert_eq!(store.matching("sensors/+/temp").await.unwrap().len(), 1);
    }

    /// Drop-oldest (the default) caps the queue at `max_messages`, evicting the
    /// oldest to make room; offsets stay monotonic and the cap holds.
    #[tokio::test]
    async fn drop_oldest_evicts_oldest_and_keeps_newest() {
        let store = MemorySessionStore::with_limits(QueueLimits {
            max_messages: 3,
            overflow: OverflowPolicy::DropOldest,
        });
        let c = cid("client");

        // First three fit without eviction.
        for expected in 1..=3 {
            assert_eq!(
                store.enqueue(&c, &msg("a", b"x")).await.unwrap(),
                Enqueued::Stored {
                    offset: expected,
                    evicted: 0,
                },
            );
        }
        assert_eq!(offsets(&store, &c).await, vec![1, 2, 3]);

        // The fourth evicts offset 1; the fifth evicts offset 2.
        assert_eq!(
            store.enqueue(&c, &msg("a", b"x")).await.unwrap(),
            Enqueued::Stored {
                offset: 4,
                evicted: 1
            }
        );
        assert_eq!(
            store.enqueue(&c, &msg("a", b"x")).await.unwrap(),
            Enqueued::Stored {
                offset: 5,
                evicted: 1
            }
        );
        // Cap held; newest three retained; offsets still monotonic.
        assert_eq!(offsets(&store, &c).await, vec![3, 4, 5]);

        // Ack of an already-evicted offset is a harmless no-op.
        store.ack(&c, 2).await.unwrap();
        assert_eq!(offsets(&store, &c).await, vec![3, 4, 5]);
        // Acking a live offset still truncates.
        store.ack(&c, 4).await.unwrap();
        assert_eq!(offsets(&store, &c).await, vec![5]);
    }

    /// Reject-newest keeps the queue intact and drops the arriving message once
    /// the cap is reached.
    #[tokio::test]
    async fn reject_newest_keeps_oldest_and_drops_new() {
        let store = MemorySessionStore::with_limits(QueueLimits {
            max_messages: 3,
            overflow: OverflowPolicy::RejectNewest,
        });
        let c = cid("client");
        for _ in 0..3 {
            assert!(matches!(
                store.enqueue(&c, &msg("a", b"x")).await.unwrap(),
                Enqueued::Stored { .. }
            ));
        }
        // Full now: further enqueues are rejected, queue unchanged.
        assert_eq!(
            store.enqueue(&c, &msg("a", b"new")).await.unwrap(),
            Enqueued::Rejected
        );
        assert_eq!(
            store.enqueue(&c, &msg("a", b"new")).await.unwrap(),
            Enqueued::Rejected
        );
        assert_eq!(offsets(&store, &c).await, vec![1, 2, 3]);

        // After an ack frees room, enqueue succeeds again.
        store.ack(&c, 1).await.unwrap();
        assert!(matches!(
            store.enqueue(&c, &msg("a", b"x")).await.unwrap(),
            Enqueued::Stored { offset: 4, .. }
        ));
        assert_eq!(offsets(&store, &c).await, vec![2, 3, 4]);
    }

    /// A persistent session that is being torn down behaves as a clustered
    /// failover would expect: unacked messages remain replayable.
    #[tokio::test]
    async fn unacked_messages_survive_for_replay() {
        let store = MemorySessionStore::new();
        let c = cid("client");
        store.ensure_session(&c).await.unwrap();
        let o = offset_of(store.enqueue(&c, &msg("a", b"important")).await.unwrap());
        // Simulate delivery attempt without ack (client dropped before PUBACK).
        let replay = store.pending(&c, 0, 100).await.unwrap();
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].offset, o);
        // Still there until acked.
        assert_eq!(store.pending(&c, 0, 100).await.unwrap().len(), 1);
    }

    // -----------------------------------------------------------------------
    // The retained match index: `matching` must answer exactly what the linear
    // `topic_matches` scan it replaced answered, and the index must never drift
    // from the map it indexes.
    // -----------------------------------------------------------------------

    /// A retained message whose payload names its topic, so a wrong topic → message
    /// association shows up as a payload mismatch and not just a count.
    fn retained(topic: &str) -> Message {
        Message::new(
            topic.to_string(),
            Bytes::from(format!("v:{topic}")),
            QoS::AtLeastOnce,
            true,
        )
    }

    /// The zero-length retained PUBLISH that clears `topic` — also how the hub's
    /// expiry reaper deletes an expired retained copy (issue #227).
    fn clear(topic: &str) -> Message {
        Message::new(topic.to_string(), Bytes::new(), QoS::AtMostOnce, true)
    }

    /// Topics x filters covering wildcards at every position, empty levels, literal
    /// `+`/`#` spellings inside a topic, depths 1..=4, and a `$`-rooted block the
    /// alphabet cannot spell.
    fn corpus() -> (Vec<String>, Vec<String>) {
        let alphabet = ["a", "b", "+", "#", ""];
        let mut topics: Vec<String> = Vec::new();
        for d1 in alphabet {
            topics.push(d1.to_string());
            for d2 in alphabet {
                topics.push(format!("{d1}/{d2}"));
                for d3 in alphabet {
                    topics.push(format!("{d1}/{d2}/{d3}"));
                    for d4 in alphabet {
                        topics.push(format!("{d1}/{d2}/{d3}/{d4}"));
                    }
                }
            }
        }
        // Filters and topics are drawn from the same alphabet — every filter is also
        // tried as a retained topic and vice versa — plus the `$` block, which needs
        // both a literal `$SYS` root (which MUST match) and a leading wildcard
        // (which must NOT) to pin [MQTT-4.7.2-1].
        let mut filters = topics.clone();
        for extra in [
            "$SYS",
            "$SYS/#",
            "$SYS/+",
            "$SYS/broker",
            "$SYS/+/uptime",
            "$share/g/a",
            "+/broker",
            "#",
            "+",
            "a/#/b",
            "#/a",
            "+/+/+/+/+",
        ] {
            filters.push(extra.to_string());
        }
        for extra in [
            "$SYS",
            "$SYS/broker",
            "$SYS/broker/uptime",
            "$share/g/a",
            "$x",
        ] {
            topics.push(extra.to_string());
        }
        (topics, filters)
    }

    /// What `matching` used to compute: one `topic_matches` call per retained
    /// message. Sorted, so it compares as a set (neither form promises an order).
    fn linear_reference(topics: &[String], filter: &str) -> Vec<String> {
        let mut out: Vec<String> = topics
            .iter()
            .filter(|t| topic_matches(filter, t))
            .cloned()
            .collect();
        out.sort();
        out
    }

    async fn matched_topics(store: &dyn RetainedStore, filter: &str) -> Vec<String> {
        let mut out: Vec<String> = store
            .matching(filter)
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.topic)
            .collect();
        out.sort();
        out
    }

    /// The net under the whole change: for EVERY (filter, topic) pair in the corpus
    /// the indexed walk yields exactly the set the linear scan yielded. Retained
    /// delivery is spec-visible, so a divergence here is a dropped or duplicated
    /// retained message on subscribe.
    #[tokio::test]
    async fn indexed_matching_agrees_with_the_linear_reference() {
        let (topics, filters) = corpus();
        let store = MemoryRetainedStore::new();
        for t in &topics {
            store.set(&retained(t)).await.unwrap();
        }
        assert_eq!(store.count().await.unwrap(), topics.len());
        for f in &filters {
            assert_eq!(
                matched_topics(&store, f).await,
                linear_reference(&topics, f),
                "index and linear reference disagree on filter {f:?}"
            );
        }
        // The message that comes back is the one stored under that topic, not just
        // the right count.
        let m = store.matching("a/+/b").await.unwrap();
        assert!(!m.is_empty());
        for msg in m {
            assert_eq!(msg.payload, Bytes::from(format!("v:{}", msg.topic)));
        }
    }

    /// The no-wildcard fast path (`matching` collapsing to one hash lookup) must be
    /// the same function as the walk: a filter with neither `+` nor `#` returns the
    /// single identically-spelled topic and nothing else — including for topics that
    /// merely CONTAIN a wildcard character in a level ("+x"), which are literals.
    #[tokio::test]
    async fn the_no_wildcard_fast_path_returns_exactly_the_named_topic() {
        let store = MemoryRetainedStore::new();
        for t in ["a", "a/b", "a/b/c", "a//b", "$SYS/broker", "+x/y", "x/#y"] {
            store.set(&retained(t)).await.unwrap();
        }
        for f in [
            "a",
            "a/b",
            "a/b/c",
            "a//b",
            "$SYS/broker",
            "a/x",
            "",
            "a/b/c/d",
        ] {
            let got = matched_topics(&store, f).await;
            assert_eq!(
                got,
                linear_reference(
                    &["a", "a/b", "a/b/c", "a//b", "$SYS/broker", "+x/y", "x/#y"].map(String::from),
                    f
                ),
                "fast path disagrees on filter {f:?}"
            );
            assert!(
                got.len() <= 1,
                "a wildcard-free filter matches at most one topic"
            );
        }
        // A first level that merely STARTS with a wildcard character is a literal,
        // and takes the walk — it must still find its topic.
        assert_eq!(
            matched_topics(&store, "+x/+").await,
            vec!["+x/y".to_string()]
        );
    }

    /// The index is DERIVED: after set / overwrite / delete-by-empty-payload churn it
    /// must still describe exactly the map's contents — no husk that keeps matching a
    /// deleted topic, no pruned-too-eagerly node that loses a live one.
    #[tokio::test]
    async fn the_index_follows_set_overwrite_and_delete() {
        let store = MemoryRetainedStore::new();
        for t in ["a/b", "a/b/c", "a/x"] {
            store.set(&retained(t)).await.unwrap();
        }
        assert_eq!(matched_topics(&store, "a/+").await, ["a/b", "a/x"]);
        assert_eq!(matched_topics(&store, "a/#").await, ["a/b", "a/b/c", "a/x"]);

        // An overwrite is one topic, not two: the index keys on the topic only.
        let mut newer = retained("a/b");
        newer.payload = Bytes::from_static(b"newer");
        store.set(&newer).await.unwrap();
        assert_eq!(store.count().await.unwrap(), 3);
        let got = store.matching("+/b").await.unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(&got[0].payload[..], b"newer");

        // Delete by empty payload: gone from map and index, and the shared prefix
        // "a/b/c" underneath it survives the prune.
        store.set(&clear("a/b")).await.unwrap();
        assert!(store.matching("+/b").await.unwrap().is_empty());
        assert!(!store.contains("a/b").await.unwrap());
        assert_eq!(matched_topics(&store, "a/#").await, ["a/b/c", "a/x"]);
        assert_eq!(store.count().await.unwrap(), 2);

        // Clearing a topic that was never retained is harmless.
        store.set(&clear("never/stored")).await.unwrap();
        assert_eq!(store.count().await.unwrap(), 2);

        // A fully removed topic can be re-retained: removal must have pruned the
        // path, and the re-insert must rebuild it.
        store.set(&retained("a/b")).await.unwrap();
        assert_eq!(matched_topics(&store, "+/b").await, ["a/b"]);
        assert_eq!(matched_topics(&store, "a/#").await, ["a/b", "a/b/c", "a/x"]);

        // Removing the deepest topic leaves its ancestors matchable.
        store.set(&clear("a/b/c")).await.unwrap();
        assert_eq!(matched_topics(&store, "a/#").await, ["a/b", "a/x"]);
    }

    /// Expiry deletes through the same zero-length `set` the hub's reaper uses
    /// (issue #227), and the index must follow it. Until then the store returns the
    /// expired copy unchanged — filtering an expired retained value out of a replay
    /// is the hub's job [MQTT-3.3.2-5], and the index must not quietly take it over.
    #[tokio::test]
    async fn the_index_follows_expiry_reaping() {
        let store = MemoryRetainedStore::new();
        let mut perishable = retained("sensors/a/temp");
        perishable.expires_at = Some(1_000);
        store.set(&perishable).await.unwrap();
        store.set(&retained("sensors/b/temp")).await.unwrap();

        // Still stored, deadline intact, still matched: the store does not filter.
        let got = store.matching("sensors/+/temp").await.unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(
            got.iter()
                .find(|m| m.topic == "sensors/a/temp")
                .and_then(|m| m.expires_at),
            Some(1_000)
        );

        // The reaper's clear removes it from the map and the index together.
        store.set(&clear("sensors/a/temp")).await.unwrap();
        assert_eq!(
            matched_topics(&store, "sensors/+/temp").await,
            ["sensors/b/temp"]
        );
        assert_eq!(matched_topics(&store, "#").await, ["sensors/b/temp"]);
        assert!(!store.contains("sensors/a/temp").await.unwrap());
    }

    /// `contains` is the O(1) form of the question the retained quota check asks, so
    /// it must answer exactly what `matching(topic)` did for a concrete topic — for
    /// every wildcard-free topic in the corpus, retained and not.
    #[tokio::test]
    async fn contains_agrees_with_matching_for_concrete_topics() {
        let (topics, _) = corpus();
        let concrete: Vec<String> = topics
            .iter()
            .filter(|t| !t.contains('+') && !t.contains('#'))
            .cloned()
            .collect();
        let store = MemoryRetainedStore::new();
        for t in &concrete {
            store.set(&retained(t)).await.unwrap();
        }
        for t in &concrete {
            let m = store.matching(t).await.unwrap();
            let held = m.len() == 1 && m[0].topic == *t;
            assert!(held, "a retained topic must match itself: {t:?}");
            assert_eq!(store.contains(t).await.unwrap(), held, "topic {t:?}");
        }
        // ... and for topics that are not retained, including one that a wildcard
        // filter WOULD reach.
        for t in ["a/b/c/d/e", "zzz", "a/absent"] {
            assert!(store.matching(t).await.unwrap().is_empty());
            assert!(!store.contains(t).await.unwrap());
        }
        // Deleting flips it back.
        store.set(&clear("a/b")).await.unwrap();
        assert!(!store.contains("a/b").await.unwrap());
    }

    /// The trait's DEFAULT `contains` — what an out-of-tree store (and the hub's own
    /// test doubles) inherit — must give the same answer as the backends' O(1)
    /// override, or the quota check changes meaning depending on the backend.
    #[tokio::test]
    async fn the_default_contains_agrees_with_the_indexed_override() {
        /// A store that overrides nothing: `contains` falls through to the default.
        #[derive(Debug, Default)]
        struct DefaultsOnly(MemoryRetainedStore);

        #[async_trait]
        impl RetainedStore for DefaultsOnly {
            async fn set(&self, message: &Message) -> Result<(), StorageError> {
                self.0.set(message).await
            }
            async fn matching(&self, filter: &str) -> Result<Vec<Message>, StorageError> {
                self.0.matching(filter).await
            }
            async fn all(&self) -> Result<Vec<Message>, StorageError> {
                self.0.all().await
            }
        }

        let store = DefaultsOnly::default();
        for t in ["a", "a/b", "$SYS/broker", "a//b"] {
            store.set(&retained(t)).await.unwrap();
        }
        for t in ["a", "a/b", "$SYS/broker", "a//b", "a/c", "b"] {
            assert_eq!(
                store.contains(t).await.unwrap(),
                store.0.contains(t).await.unwrap(),
                "default and override disagree on {t:?}"
            );
        }
    }

    /// Topic depth is client-controlled input, so every walk — insert, match, remove
    /// and the node teardown removal triggers — must be iterative. Recursive versions
    /// abort the process here rather than failing an assert, so reaching the end of
    /// this test IS the assertion.
    #[tokio::test]
    async fn deep_topics_stay_iterative() {
        let deep = vec!["a"; 100_000].join("/");
        let store = MemoryRetainedStore::new();
        store.set(&retained(&deep)).await.unwrap(); // insert walk
        assert_eq!(store.matching(&deep).await.unwrap().len(), 1); // fast path
        assert_eq!(store.matching("#").await.unwrap().len(), 1); // subtree walk
        let all_plus = vec!["+"; 100_000].join("/");
        assert_eq!(store.matching(&all_plus).await.unwrap().len(), 1); // filter walk
                                                                       // The clear detaches a 100_000-node chain at the root: this is the drop that
                                                                       // must not recurse.
        store.set(&clear(&deep)).await.unwrap();
        assert!(store.matching("#").await.unwrap().is_empty());
        // And one left in place, so dropping the whole store tears the chain down too.
        store.set(&retained(&deep)).await.unwrap();
    }
}
