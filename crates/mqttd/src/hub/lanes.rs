//! The per-session append lanes — ADR 0061's off-loop durable machinery
//! (issue #258 slice 3: moved verbatim from `hub/mod.rs`, no logic edits).
//!
//! **The invariant this module owns:** nothing the store must answer runs on the
//! hub loop. Every durable append (and the `QoS` 2 outbound records and packet-id
//! reservations that precede an online send) is FROZEN into an [`AppendJob`] at
//! plan time — on-loop, policy decided (`hub/policy.rs`), gate recorded — and
//! executed by a per-session lane worker that may see only the job, the store,
//! metrics, and the command sender, never `Hub` state. Per-session FIFO lanes
//! make append order structural; `LaneOutcome` cannot even express a refusal
//! (policy is on-loop); completions return as `AppendDone` and the on-loop
//! continuation (`AppendThen`) is the only writer of gates and dedup state.
//! Workers spawn via `Hub::spawn_owned` into the hub's owned `JoinSet` — a task
//! holding the store past node stop keeps redb's exclusive lock (ADR 0061 §8).

use super::qos2::exec_qos2_lane_op;
#[allow(clippy::wildcard_imports)] // an intra-hub module split (#258): the five
// siblings share one type/state vocabulary by design, and enumerating it would
// re-couple every future hub change to six import lists. Scoped to these files.
use super::*;
use futures_util::stream::{FuturesOrdered, StreamExt};
use mqtt_storage::PublishOrigin;

/// The outcome an append lane reports back to the loop (issue #242 / ADR 0061).
///
/// Deliberately has **no `Refused` variant**: a refusal is a POLICY decision, and policy
/// is decided only on-loop, at the plan/submit freeze point, before a job exists
/// (issue #238). A lane worker can only report what the store did — this type is the
/// #238 tripwire's structural successor: a refusal decided off-loop cannot even be
/// expressed.
#[derive(Debug, Clone, Copy)]
pub enum LaneOutcome {
    /// Recorded at this offset; the log is truncated through it once the subscriber
    /// acknowledges.
    Stored(Offset),
    /// The session queue cap under `reject-newest` rejected the newest message
    /// (ADR 0001 §6). Counted and logged, and the publisher IS still acknowledged: this
    /// cap is opt-in and its whole purpose is to shed rather than block, so the drop is
    /// the stated policy rather than a failure to honour one.
    Dropped,
    /// The write failed. The publisher's acknowledgement must be withheld so it retries
    /// (ADR 0041 T5).
    Failed,
    /// A [`LaneWork::Passthrough`] job: no store write was owed — the lane was used
    /// purely so this send cannot overtake an earlier append's post-durable live send.
    Passed,
    /// A REPLAY's append was skipped because the session's queue already holds a copy
    /// of the same publish (#784) — stored, typically, by a node that died before the
    /// session moved here. The copy is durable and replays (or replayed) on attach,
    /// so nothing is sent live and the obligation is met.
    Held,
}

/// The on-loop continuation an [`AppendDone`](HubCommand::AppendDone) runs — WHO is
/// owed what once the store answered. Frozen into the job at submit time.
#[derive(Debug, Clone)]
pub enum AppendThen {
    /// A gated publish's obligation: decrement its `appends_outstanding`, then
    /// complete (or, on `Failed`, withhold) via the pending-publish table.
    Gate(u64),
    /// A peer awaits a durability verdict for forward `seq` (0041-T12): resolve this
    /// job in the `(node, seq)` aggregate and answer when its last job lands.
    Peer(NodeId, u64),
    /// Another shard of this node awaits the answer for its pending publish `id`
    /// (ADR 0092 T5): resolve this job in the hand-off's aggregate and answer when its
    /// last obligation settles. The first field is the origin shard.
    Shard(u8, u64),
    /// Nobody is owed an answer (a Will, an unanswerable forward, a `QoS` 0 order mark).
    Ungated,
}

/// The store work a lane job carries.
#[derive(Debug)]
pub enum LaneWork {
    /// The durable append itself: `enqueue_with_expiry` with the absolute deadline
    /// FROZEN at plan time from the hub clock (ADR 0009 §3 receipt-time semantics).
    Append {
        /// Absolute expiry deadline (Unix epoch seconds), if the publisher set one.
        expiry_at: Option<u64>,
        /// The publish this copy comes from (#784), recorded with it. `None` when the
        /// delivery has no publish identity (a Will, an untagged peer forward).
        origin: Option<PublishOrigin>,
        /// A replay (a takeover re-delivery or re-route, #784): skip the append if the
        /// session's queue already holds `origin`. A first delivery never checks.
        dedupe: bool,
    },
    /// No store work: a `QoS` 0 send routed through a busy lane purely for per-client
    /// wire order (it must not overtake an earlier append's post-durable live send).
    Passthrough,
    /// The SECOND lane stage (issue #242 finding A): ADR 0057's outbound-id write
    /// for a `QoS` 2 delivery with a durable offset. Staged at send time — the
    /// pending entry parks in [`OutState::AwaitingIdRecord`] — and the completion,
    /// holding the store's own outcome, is the only site that puts the packet on
    /// the wire.
    RecordOutbound {
        /// The packet id being made durable (pinned in the in-flight table).
        pkid: u16,
        /// The delivery's durable log offset.
        offset: Offset,
    },
    /// The detach-time backlog spill (issue #242 finding C): the persistent
    /// session's never-recorded (`offset == None`) flow-control backlog, enqueued
    /// off-loop and — because it rides the lane — strictly BEHIND every in-flight
    /// append, which is exactly the pre-motion order (the inline spill followed
    /// all previously admitted appends).
    Spill {
        /// `(message, absolute expiry deadline)` per spilled entry, frozen at
        /// detach time from the hub clock (ADR 0009 §3).
        entries: Vec<(Message, Option<u64>)>,
    },
}

/// One unit of off-loop durable-append work (issue #242 / ADR 0061).
///
/// **The off-loop contract:** a lane worker may read ONLY this job's own (owned,
/// immutable) fields, the store `Arc`, the metrics `Arc`, and the hub's command sender.
/// It must never see `Hub` state — no brownout flag, no routing table, no shared
/// cursor, no pending-publish table. Every decision is frozen in here at submit time,
/// on-loop, inside the same dispatch that planned the fan-out (issue #238); the worker
/// only executes. All fields are private so only the hub can construct one.
#[derive(Debug)]
pub struct AppendJob {
    /// The subscriber session the append belongs to (the lane key).
    pub(super) client: ClientId,
    /// The message, with `expires_at` already computed at plan time.
    pub(super) message: Message,
    /// What the worker does with the message.
    pub(super) work: LaneWork,
    /// The on-loop continuation.
    pub(super) then: AppendThen,
    /// The `conn_id` of the online connection this delivery was planned against;
    /// `None` when the target was planned offline. The completion handler live-sends
    /// only to this exact connection — or, after a reconnect, only when the attach
    /// replay provably did not cover the stored offset.
    pub(super) planned_conn: Option<u64>,
    /// The RETAIN flag for the wire send (Retain As Published, #198).
    pub(super) retain: bool,
    /// The remaining message-expiry interval to forward on the wire, if any.
    pub(super) message_expiry: Option<u32>,
    /// When the hub queued the job, for the `lane_queue` durable stage.
    pub(super) queued_at: Instant,
    /// A delivery already on the wire under this packet id (ADR 0089 write elision):
    /// its append is the fallback write, so completion links the stored offset to
    /// that in-flight entry instead of sending the message a second time.
    pub(super) delivered: Option<u16>,
    /// A live send that waits for this job (a delivery or a passthrough) while write
    /// elision is on: counted per session, connection and topic until it completes,
    /// so a hold on the same topic cannot overtake it (ADR 0089 Amendment 1 A5).
    pub(super) topic_counted: bool,
}

/// What a lane worker receives: append/passthrough work, or a clean-start discard
/// serialized BEHIND every already-admitted append for the session, so a late append
/// can never re-create a queue the discard was supposed to empty (issue #242).
#[derive(Debug)]
pub enum LaneJob {
    /// Run the job's store work and post [`HubCommand::AppendDone`].
    Deliver(Box<AppendJob>),
    /// Run the clean-start durable discard (`clean_start_store`: remove, then record a
    /// new session that outlives the connection) and post `SessionRecovered::Cleaned`,
    /// exactly like the spawned path (ADR 0017) — plus a
    /// bookkeeping `AppendDone` so the lane's outstanding count drains.
    Discard(Box<PendingAttach>),
    /// Run the durable session discard (`store.remove`) for a zero-expiry detach or
    /// the expiry sweep, serialized BEHIND the session's admitted appends (issue
    /// #242 finding C) — a direct remove racing an in-flight append would let the
    /// append land after it and re-create the queue with a ghost message. Posts a
    /// bookkeeping `AppendDone` so the lane's outstanding count drains.
    Remove {
        /// The discarded session.
        client: ClientId,
    },
    /// Outbound `QoS` 2 store wait (#575): `advance_outbound` or ordered
    /// prefix-then-ID retirement, serialized behind this session's admitted
    /// appends/records so a PUBCOMP cannot race an in-flight `record_outbound`.
    /// A control job — admitted into [`LANE_CONTROL_HEADROOM`] so cleanup is
    /// not dropped at the delivery cap. Posts [`HubCommand::Qos2OpDone`].
    Qos2Op {
        /// The subscriber session the op belongs to (the lane key).
        client: ClientId,
        /// Frozen store work.
        op: Qos2LaneOp,
    },
    /// The next page of a resume replay (issue #1235): `pending(after, limit)`, run as a
    /// barrier, so it sees every append admitted before it and its result is posted
    /// after their completions and before any later one's. A control job, like
    /// [`LaneJob::Qos2Op`]. Posts [`HubCommand::ReplayPageDone`].
    ReplayPage {
        /// The session being replayed (the lane key).
        client: ClientId,
        /// The connection the replay delivers to, echoed back.
        conn_id: u64,
        /// Read entries with offsets strictly greater than this.
        after: Offset,
        /// At most this many.
        limit: usize,
    },
}

/// One session's append lane: a bounded FIFO queue to a dedicated worker task. Keyed
/// by SUBSCRIBER session (never by topic or placement group): all of one session's
/// durable keys live in one group, so per-session lanes give exact failure-domain
/// isolation AND make per-session append order structural (issue #242 / ADR 0061).
#[derive(Debug)]
pub(super) struct AppendLane {
    /// Bounded sender ([`LANE_QUEUE_CAP`]); `try_send` only — the loop never awaits it.
    pub(super) tx: mpsc::Sender<LaneJob>,
    /// Jobs admitted and not yet completed. Maintained purely on-loop (submit
    /// increments, `AppendDone` decrements), so reads need no synchronization.
    pub(super) outstanding: usize,
    /// Sweeps left in this lane's failing mark (issue #1219): [`LANE_FAILING_TICKS`]
    /// after a failed append or outbound-id record job, zero once the store accepts
    /// one (stored, or rejected by the session's queue cap), one less after every
    /// sweep. For its first [`LANE_FAILING_HOLD_TICKS`] sweeps the session passes
    /// every `$share` turn; for the rest it takes one only while nothing is
    /// outstanding on the lane. On-loop only, like `outstanding`.
    pub(super) failing: u8,
}

impl AppendLane {
    /// Whether one more DELIVERY job would be admitted now: the channel holds fewer
    /// than [`LANE_QUEUE_CAP`] jobs, its last [`LANE_CONTROL_HEADROOM`] slots being
    /// kept for control jobs. The one definition, read by
    /// [`Hub::submit_lane_job`] to admit a job and by the `$share` deal to pass a
    /// full member's turn on before anything is enqueued (issue #1219).
    pub(super) fn admits_delivery(&self) -> bool {
        self.tx.capacity() > LANE_CONTROL_HEADROOM
    }

    /// Whether the `$share` deal gives this session a turn for a delivery that
    /// needs the store (issue #1219): its lane has room, and it carries no failing
    /// mark — or the mark is past its hold and nothing is outstanding on the lane,
    /// so the turn is one probe. A write that stalls before it fails holds that
    /// probe for as long as it stalls, and no second delivery joins it. Read by the
    /// deal only. [`Hub::submit_lane_job`] admits by
    /// [`admits_delivery`](Self::admits_delivery) alone, so a delivery with no
    /// other member to go to still reaches the store and gets the store's answer.
    pub(super) fn takes_share_turn(&self) -> bool {
        self.admits_delivery()
            && (self.failing == 0
                || (self.failing <= LANE_FAILING_TICKS - LANE_FAILING_HOLD_TICKS
                    && self.outstanding == 0))
    }

    /// Note what the store said to one of this lane's append or record jobs.
    pub(super) fn note_outcome(&mut self, outcome: LaneOutcome) {
        match outcome {
            LaneOutcome::Failed => self.failing = LANE_FAILING_TICKS,
            // The store accepted a write: stored, or rejected by the session's
            // queue cap.
            LaneOutcome::Stored(_) | LaneOutcome::Dropped => self.failing = 0,
            // No write was made: `Held` answers a read (#784), and a passthrough
            // owed no store call. Neither says whether writes land.
            LaneOutcome::Held | LaneOutcome::Passed => {}
        }
    }
}

/// A peer verdict aggregate: one `RemotePublishAcked`/`RemoteSharedDeliverAcked`
/// fan-out's lane jobs, keyed `(origin, seq)`. The verdict is answered only when the
/// last job lands — a peer is never told `Stored` before the store actually stored
/// (issue #242).
#[derive(Debug)]
// Four flags, each a distinct fact about the forward (congested, answered early,
// reached a subscriber, held for a takeover); an enum would have to name their
// product.
#[allow(clippy::struct_excessive_bools)]
pub(super) struct RemoteAppendGate {
    /// Lane jobs still unresolved for this forward.
    pub(super) awaiting: usize,
    /// The composed verdict so far ([`DurableOutcome::and`] precedence).
    pub(super) worst: DurableOutcome,
    /// The congestion valve's owner half (issue #399): true when any of this
    /// forward's lane submits found its lane at or past
    /// [`RELAXED_CONGESTION_DEPTH`]. A relaxed forward is then answered only
    /// at append completion — the quorum rule — so the origin's publisher
    /// window throttles to this node's drain rate instead of flooding a lane
    /// it cannot see.
    pub(super) congested: bool,
    /// The verdict already went out at submit-acceptance (a relaxed,
    /// uncongested forward — issue #399); completion must not answer twice,
    /// and a post-answer degradation surfaces in metrics, not on the wire.
    pub(super) answered: bool,
    /// The fan-out matched a subscriber here, so a stored answer is
    /// [`ForwardVerdict::Reached`](mqtt_cluster::peer::ForwardVerdict::Reached) (#738).
    pub(super) reached: bool,
    /// The forward arrived while this node's takeover was open and matched a
    /// subscriber (issue #1031): the answer waits for
    /// [`Hub::settle_held_forwards`], however its appends end, because a session
    /// the takeover is still materialising may be owed the publish too.
    pub(super) held: bool,
}

/// Bound on jobs queued in one session's append lane (issue #242). At the cap the
/// NEWEST job is rejected at submit time — evicting an older job would break the
/// lane's FIFO order and orphan another publish's gate. An answerable rejection
/// withholds the publisher's ack (it retries: fail closed, ADR 0041 T5) and is
/// counted as `publish_dropped{reason="append-backlog-full"}`. Outbound-id record
/// jobs (issue #242 finding A) SHARE this cap with appends — a `QoS` 2-heavy
/// session spends up to half its headroom on records.
pub(super) const LANE_QUEUE_CAP: usize = 256;

/// How many sweeps a session passes every `$share` turn after a write on its lane
/// failed (issue #1219). While a session's group moves to a joining node its appends
/// fail, not the owner any more or without a quorum, and every delivery the deal
/// gave it failed its publish closed though its group had members whose appends
/// land. The hold is the time between two probes the deal still gives such a member,
/// each of which fails a publish if the cause has not passed, so it is not one tick.
pub(super) const LANE_FAILING_HOLD_TICKS: u8 = 6;

/// How many sweeps a failing mark lasts in all (issue #1219): the hold, then a
/// probation in which the session takes a `$share` turn only while nothing is
/// outstanding on its lane. A write that stalls fails only when the store's
/// replication call gives up, after 5 s; a member whose turns resumed in full when
/// the hold ended would be dealt every turn of those 5 s, up to its lane's cap, and
/// each would fail a publish. The probation outlasts the hold plus that bound
/// several times over, so a member whose writes keep stalling and failing re-arms
/// it before it ends. It also bounds the cost of a stale mark: a lane that other
/// work keeps busy is passed over for at most this long, and an idle lane kept for
/// its mark is reaped this long after its last failure.
pub(super) const LANE_FAILING_TICKS: u8 = 30;

/// The relaxed tier's congestion threshold (issue #399): a gated submit that
/// finds its lane already this deep marks the publish CONGESTED, and a
/// congested relaxed publish completes by the quorum rule — the publisher's
/// window then throttles to the drain rate instead of refilling instantly and
/// overflowing the lane (which fails the publish and closes the connection).
/// Half the cap: early enough that the valve engages well before overflow,
/// late enough that an uncongested relaxed publisher never feels it.
pub(super) const RELAXED_CONGESTION_DEPTH: usize = LANE_QUEUE_CAP / 2;

/// WHO is told about this fan-out's outcome — threaded from each entry point down to
/// [`Hub::deliver_to_client`], where it becomes the submitted job's [`AppendThen`].
/// Replaces the old bare `answerable` flag: with appends completing asynchronously
/// (issue #242) the fan-out must carry its continuation, not just a bool.
#[derive(Debug, Clone)]
pub(super) enum AppendGate {
    /// A locally-gated publish: the pending-publish id whose ack awaits every append.
    Pending(u64),
    /// A settle-window RE-DELIVERY of pending publish `id` (#784): gated like
    /// [`Pending`](Self::Pending), but the session may already hold the publish —
    /// stored by a node that died before the session moved here — so the append is
    /// skipped if its queue does.
    Replay(u64),
    /// A peer awaiting a durability verdict for forward `seq` (0041-T12).
    Peer {
        /// The origin node.
        node: NodeId,
        /// Its forward sequence.
        seq: u64,
        /// The publish's id on the origin node, when the forward carried it (#784).
        origin: Option<u64>,
        /// A takeover re-route (#784): skip a session already holding the publish.
        replay: bool,
    },
    /// Another shard of this node awaits the answer for its pending publish `id`
    /// (ADR 0092 T5): the hand-off's deliveries here are gated as that publish's own
    /// would be, and the origin hears their composed outcome once.
    Shard {
        /// The shard the publish entered on.
        origin: u8,
        /// Its pending publish there.
        id: u64,
    },
    /// A peer's forward another shard of this node received and handed here (ADR 0093
    /// Amendment 5): answered to that shard as [`Shard`](Self::Shard) is — it answers
    /// the peer once every shard has — and recorded under the forward's own identity, as
    /// [`Peer`](Self::Peer) is.
    ShardPeer {
        /// The shard the forward arrived on.
        origin: u8,
        /// Its hand-off gate there.
        id: u64,
        /// The publish's identity on the node that sent it, when the forward named it.
        from: Option<PublishOrigin>,
        /// A takeover re-route (#784): skip a session already holding the publish.
        replay: bool,
    },
    /// Nobody is told (a Will, a plain forward, a retained-window back-fill): a
    /// refused durable copy is a counted drop and the live delivery still happens
    /// (issue #238).
    None,
    /// Nobody is told, and nothing is kept: the broker's own `$SYS` messages (ADR 0084),
    /// here or forwarded by the peer that published them. They go to the sessions
    /// connected now; one that is not, a shared group's member included, gets nothing,
    /// so a statistic is never appended, queued or replayed stale.
    LiveOnly,
}

impl AppendGate {
    /// Whether SOMEBODY IS BEING TOLD about a refusal (the old `answerable` flag).
    pub(super) fn answerable(&self) -> bool {
        !matches!(self, Self::None | Self::LiveOnly)
    }

    /// The on-loop continuation a job submitted under this gate carries.
    pub(super) fn then(&self) -> AppendThen {
        match self {
            Self::Pending(id) | Self::Replay(id) => AppendThen::Gate(*id),
            Self::Peer { node, seq, .. } => AppendThen::Peer(node.clone(), *seq),
            Self::Shard { origin, id } | Self::ShardPeer { origin, id, .. } => {
                AppendThen::Shard(*origin, *id)
            }
            Self::None | Self::LiveOnly => AppendThen::Ungated,
        }
    }

    /// The publish a copy appended under this gate comes from, and whether the append
    /// is a replay that must skip a session already holding it (#784). `me` is this
    /// node, the origin of its own pending publishes.
    pub(super) fn origin(&self, me: &NodeId) -> (Option<PublishOrigin>, bool) {
        match self {
            // A hand-off carries the origin shard's pending id, under this node's name:
            // the identity the origin records for the copies it queues itself (ADR 0092 T5).
            Self::Pending(id) | Self::Shard { id, .. } => (
                Some(PublishOrigin {
                    node: me.0.clone(),
                    id: *id,
                }),
                false,
            ),
            Self::Replay(id) => (
                Some(PublishOrigin {
                    node: me.0.clone(),
                    id: *id,
                }),
                true,
            ),
            Self::Peer {
                node,
                origin: Some(id),
                replay,
                ..
            } => (
                Some(PublishOrigin {
                    node: node.0.clone(),
                    id: *id,
                }),
                *replay,
            ),
            Self::ShardPeer { from, replay, .. } => (from.clone(), *replay),
            Self::Peer { origin: None, .. } | Self::None | Self::LiveOnly => (None, false),
        }
    }
}

/// What [`Hub::submit_append`] decided ON-loop, at the freeze point (issue #242).
/// The store's own outcome arrives later, as [`HubCommand::AppendDone`].
#[derive(Debug, Clone, Copy)]
pub(super) enum Submitted {
    /// Admitted into the session's lane; the obligation is recorded.
    Queued,
    /// Refused under a stated policy (brownout) — decided before any effect, so the
    /// refusal is effect-free and the publisher's retry idempotent (issue #238).
    Refused(PublishRefusal),
    /// The lane is at [`LANE_QUEUE_CAP`] (reject-newest): fail closed — the caller
    /// withholds the publisher's ack exactly as for a failed store write.
    Full,
}

/// Recover a persistent session off the hub command loop and post the result back as
/// [`HubCommand::SessionRecovered`] (ADR 0017). Run in a spawned task so the bounded
/// lease/quorum wait never blocks the single-threaded hub.
impl AppendJob {
    /// A CONTROL job (no delivery of its own): the detach spill, or the no-op mark
    /// below. `planned_conn: None` guarantees its completion never sends.
    pub(super) fn control(client: ClientId, work: LaneWork) -> Self {
        Self {
            client,
            message: Message {
                topic: String::new(),
                payload: Bytes::new(),
                qos: QoS::AtMostOnce,
                retain: false,
                app: AppProperties::default(),
                expires_at: None,
            },
            work,
            then: AppendThen::Ungated,
            planned_conn: None,
            retain: false,
            message_expiry: None,
            queued_at: Instant::now(),
            delivered: None,
            topic_counted: false,
        }
    }

    /// A no-op job a lane worker posts after a lane-serialized discard, purely to
    /// drain the lane's outstanding count on-loop (issue #242).
    pub(super) fn discard_mark(client: ClientId) -> Self {
        Self::control(client, LaneWork::Passthrough)
    }
}

/// One session's append-lane worker (issue #242 / ADR 0061): a pure FIFO executor.
/// Pop a job, run its store call, post the completion back to the loop. It holds ONLY
/// the store, the hub's command sender, and metrics — it can read no hub state by
/// construction, so every policy decision provably stayed on-loop (issue #238). It
/// retries nothing and decides nothing; and it always runs an accepted job to a real
/// store outcome, even if the hub is already gone (the completion send then no-ops and
/// the publisher's pending entry died withheld — fail closed).
/// How many of one session's durable appends may be awaiting durability at
/// once (ADR 0075). Submission stays serial — offset order is delivery order —
/// but the quorum round trips overlap, so a publisher's window stops paying
/// one full round trip per message. Sized above the default publisher window
/// so the lane, not this constant, is what a busy session saturates.
pub(super) const LANE_PIPELINE_DEPTH: usize = 16;

/// The `lane_queue` durable stage: hub queue to worker submit, durable stores only.
fn observe_lane_queue(
    metrics: Option<&mqtt_observability::metrics::Metrics>,
    durable: bool,
    job: &AppendJob,
    started: Instant,
) {
    if let (true, Some(m)) = (durable, metrics) {
        m.observe_durable_stage(
            "lane_queue",
            started.duration_since(job.queued_at).as_secs_f64(),
        );
    }
}

pub(super) async fn append_lane_worker(
    store: Arc<dyn SessionStore>,
    self_tx: mpsc::UnboundedSender<HubCommand>,
    mut rx: mpsc::Receiver<LaneJob>,
    metrics: Option<Arc<mqtt_observability::metrics::Metrics>>,
    durable: bool,
) {
    // The pipelined durability waits (ADR 0075). Owned by this worker — a
    // hub-owned task — so abort at shutdown drops them with it; the futures
    // hold no store handle (they capture the log's Arc'd watermark state and
    // the writer's completion), upholding the issue #242 teardown rule.
    //
    // ORDERED POSTING, INDEPENDENT WAITS. Each wait runs as its own task, as
    // it always did: the wait itself does work (the follower fan-out, the
    // in-order commit step), so it must progress whether or not this worker
    // is polling — a queue of bare futures, polled only from here, stalled
    // durable delivery within seconds under load (the #685 regression).
    // What is ordered is only the POSTING: completions leave in submission
    // order, which is offset order. Posted as each task finished, N+1's
    // AppendDone could precede N's (CI saw [1, 3, 2]); the hub would then send
    // N+1 before N and — once N+1 was acked with nothing else owed — truncate
    // through N before N was even tracked, so a crash before N's delivery
    // lost it. Waiting on the front costs nothing: N+1 cannot resolve before N.
    let mut inflight: FuturesOrdered<Completion> = FuturesOrdered::new();
    loop {
        tokio::select! {
            job = rx.recv(), if inflight.len() < LANE_PIPELINE_DEPTH => {
                let Some(job) = job else { break };
                match job {
                    LaneJob::Deliver(job) if matches!(job.work, LaneWork::Append { .. }) => {
                        let LaneWork::Append {
                            expiry_at,
                            origin,
                            dedupe,
                        } = &job.work
                        else {
                            unreachable!("matched above");
                        };
                        let (expiry_at, origin, dedupe) = (*expiry_at, origin.clone(), *dedupe);
                        // A replay whose session already holds this publish (#784)
                        // appends nothing. Earlier appends of this session are
                        // already SUBMITTED (offset assigned) by now, so the read
                        // sees them; a failed read appends anyway — a duplicate is
                        // legal at QoS 1, a loss is not.
                        if dedupe {
                            if let Some(o) = &origin {
                                if matches!(store.holds_origin(&job.client, o).await, Ok(true)) {
                                    debug!(client = %job.client.0, origin = %o.node, id = o.id,
                                           "replay skipped: the session already holds this publish (#784)");
                                    let done = HubCommand::AppendDone {
                                        job,
                                        outcome: LaneOutcome::Held,
                                    };
                                    if inflight.is_empty() {
                                        let _ = self_tx.send(done);
                                    } else {
                                        inflight.push_back(Box::pin(std::future::ready(Some(done))));
                                    }
                                    continue;
                                }
                            }
                        }
                        // SUBMIT in lane order (ADR 0075): cap policy, tier and
                        // offset assignment happen here, cheaply; the wait is
                        // pipelined.
                        let started = Instant::now();
                        observe_lane_queue(metrics.as_deref(), durable, &job, started);
                        let mut pending = store
                            .submit_enqueue_tagged(
                                &job.client,
                                &job.message,
                                expiry_at,
                                origin.as_ref(),
                            )
                            .await;
                        // Already resolved (the eager default backends): complete
                        // inline, exactly as the serial worker did — spawning a
                        // task per resolved job would only slow the drain and
                        // reorder completions for nothing.
                        if let Some(result) = pending.try_ready() {
                            if durable {
                                if let Some(m) = &metrics {
                                    m.observe_durable_append_latency(
                                        started.elapsed().as_secs_f64(),
                                    );
                                }
                            }
                            let outcome = classify_enqueue(&job, result, metrics.as_ref());
                            let done = HubCommand::AppendDone { job, outcome };
                            if inflight.is_empty() {
                                let _ = self_tx.send(done);
                            } else {
                                // Earlier appends are still waiting: queue
                                // behind them rather than overtake them.
                                inflight.push_back(Box::pin(std::future::ready(Some(done))));
                            }
                            continue;
                        }
                        let metrics = metrics.clone();
                        let wait = AbortOnDrop(tokio::spawn(async move {
                            let result = pending.await;
                            if durable {
                                if let Some(m) = &metrics {
                                    m.observe_durable_append_latency(
                                        started.elapsed().as_secs_f64(),
                                    );
                                }
                            }
                            let outcome = classify_enqueue(&job, result, metrics.as_ref());
                            HubCommand::AppendDone { job, outcome }
                        }));
                        inflight.push_back(Box::pin(wait.finish()));
                    }
                    LaneJob::Deliver(job) => {
                        // BARRIER: every non-append job keeps ADR 0061's total
                        // order — the pipeline drains before it runs.
                        drain_in_order(&mut inflight, &self_tx).await;
                        let outcome = run_lane_job(&store, &job, metrics.as_ref(), durable).await;
                        let _ = self_tx.send(HubCommand::AppendDone { job, outcome });
                    }
                    other => {
                        drain_in_order(&mut inflight, &self_tx).await;
                        run_barrier_job(&store, &self_tx, other).await;
                    }
                }
            }
            Some(done) = inflight.next(), if !inflight.is_empty() => {
                if let Some(done) = done {
                    let _ = self_tx.send(done);
                }
            }
        }
    }
    // Channel closed: run the admitted pipeline to its real outcomes (fail
    // closed happens inside each wait; completions no-op if the hub is gone).
    drain_in_order(&mut inflight, &self_tx).await;
}

/// One pipelined append's completion: the `AppendDone` to post once its wait
/// has finished — `None` if the wait's task died (a panic posts nothing, as a
/// panicked `JoinSet` task did).
type Completion = std::pin::Pin<Box<dyn std::future::Future<Output = Option<HubCommand>> + Send>>;

/// A spawned durability wait, aborted if dropped unfinished — the worker (a
/// hub-owned task) owns its waits, so aborting the worker at shutdown takes
/// them with it, as the `JoinSet` it replaced did (ADR 0061 teardown).
struct AbortOnDrop(tokio::task::JoinHandle<HubCommand>);

impl AbortOnDrop {
    async fn finish(mut self) -> Option<HubCommand> {
        (&mut self.0).await.ok()
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Post every pipelined completion, in submission order, until none is left.
async fn drain_in_order(
    inflight: &mut FuturesOrdered<Completion>,
    self_tx: &mpsc::UnboundedSender<HubCommand>,
) {
    while let Some(done) = inflight.next().await {
        if let Some(done) = done {
            let _ = self_tx.send(done);
        }
    }
}

/// The lane's non-`Deliver` jobs, unchanged from the serial worker (ADR 0061):
/// each runs its store call and posts its completions.
async fn run_barrier_job(
    store: &Arc<dyn SessionStore>,
    self_tx: &mpsc::UnboundedSender<HubCommand>,
    job: LaneJob,
) {
    match job {
        LaneJob::Discard(pending) => {
            // The clean-start durable discard (ADR 0017), serialized BEHIND every
            // admitted append for this session so a late append cannot re-create
            // the queue it just emptied (issue #242). Best-effort like the
            // spawned path; the in-memory wipe already happened on-loop.
            let client = pending.client.clone();
            super::clean_start_store(store, &pending).await;
            let _ = self_tx.send(HubCommand::SessionRecovered {
                pending,
                recovery: SessionRecovery::Cleaned,
            });
            let _ = self_tx.send(HubCommand::AppendDone {
                job: Box::new(AppendJob::discard_mark(client)),
                outcome: LaneOutcome::Passed,
            });
        }
        LaneJob::Remove { client } => {
            // The zero-expiry-detach / expiry-sweep durable discard (issue
            // #242 finding C), serialized BEHIND every admitted append for
            // this session so a late append cannot re-create the queue it
            // just emptied. Best-effort like the spawned path; the in-memory
            // wipe already happened on-loop.
            let _ = store.remove(&client).await;
            let _ = self_tx.send(HubCommand::AppendDone {
                job: Box::new(AppendJob::discard_mark(client)),
                outcome: LaneOutcome::Passed,
            });
        }
        LaneJob::Qos2Op { client, op } => {
            let outcome = exec_qos2_lane_op(store, &client, op).await;
            let _ = self_tx.send(HubCommand::Qos2OpDone { client, outcome });
        }
        LaneJob::ReplayPage {
            client,
            conn_id,
            after,
            limit,
        } => {
            let result = store.pending(&client, after, limit).await;
            let _ = self_tx.send(HubCommand::ReplayPageDone {
                client,
                conn_id,
                result,
            });
        }
        LaneJob::Deliver(_) => unreachable!("Deliver jobs are handled by the worker"),
    }
}

/// The off-loop half of one durable append: exactly the store call, timing, and
/// failure classification (ADR 0020-T6) the loop used to run inline, moved verbatim
/// off it (issue #242). Reads ONLY the job and the store — no hub state, by
/// construction (see [`AppendJob`]).
pub(super) async fn run_lane_job(
    store: &Arc<dyn SessionStore>,
    job: &AppendJob,
    metrics: Option<&Arc<mqtt_observability::metrics::Metrics>>,
    durable: bool,
) -> LaneOutcome {
    let expiry_at = match &job.work {
        LaneWork::Passthrough => return LaneOutcome::Passed,
        // The second lane stage (issue #242 finding A): ADR 0057's outbound-id
        // write, exactly the store call the loop used to await inline at send
        // time. The completion handler owns the wire send and the failure arm.
        LaneWork::RecordOutbound { pkid, offset } => {
            return match store.record_outbound(&job.client, *pkid, *offset).await {
                Ok(()) => LaneOutcome::Stored(*offset),
                Err(e) => {
                    warn!(client = %job.client.0, pkid, error = %e,
                          "outbound QoS2 id write failed in the session lane");
                    LaneOutcome::Failed
                }
            };
        }
        // The detach spill (issue #242 finding C): the loop's old inline loop,
        // moved here verbatim — same per-entry best-effort posture.
        LaneWork::Spill { entries } => {
            for (message, expiry_at) in entries {
                if let Err(e) = store
                    .enqueue_with_expiry(&job.client, message, *expiry_at)
                    .await
                {
                    warn!(client = %job.client.0, error = %e,
                          "failed to spill backlog to store");
                }
            }
            return LaneOutcome::Passed;
        }
        LaneWork::Append {
            expiry_at,
            origin,
            dedupe,
        } => {
            // A replay whose session already holds this publish appends nothing
            // (#784); a failed read appends anyway (a duplicate, never a loss).
            if let (true, Some(o)) = (*dedupe, origin) {
                if matches!(store.holds_origin(&job.client, o).await, Ok(true)) {
                    return LaneOutcome::Held;
                }
            }
            (*expiry_at, origin.as_ref())
        }
    };
    let (expiry_at, origin) = expiry_at;
    // Durable (quorum) append: time it and classify any failure (ADR 0020-T6).
    // The latency histogram is only meaningful when the store is the replicated
    // one, so gate it on durable mode; a failure reason is recorded either way.
    let started = Instant::now();
    let result = store
        .enqueue_tagged(&job.client, &job.message, expiry_at, origin)
        .await;
    if durable {
        if let Some(m) = metrics {
            m.observe_durable_append_latency(started.elapsed().as_secs_f64());
        }
    }
    classify_enqueue(job, result, metrics)
}

/// Map an enqueue's store outcome to the lane's report, with its logging and
/// counters — shared verbatim between the serial (barrier) path and the
/// pipelined append path (ADR 0075), so the two can never drift.
fn classify_enqueue(
    job: &AppendJob,
    result: Result<Enqueued, StorageError>,
    metrics: Option<&Arc<mqtt_observability::metrics::Metrics>>,
) -> LaneOutcome {
    match result {
        Ok(Enqueued::Stored { offset, evicted }) => {
            if evicted > 0 {
                warn!(client = %job.client.0, evicted, topic = %job.message.topic,
                      "session queue full: evicted oldest message(s)");
                if let Some(m) = metrics {
                    m.publish_dropped("queue-overflow");
                }
            }
            LaneOutcome::Stored(offset)
        }
        Ok(Enqueued::Rejected) => {
            warn!(client = %job.client.0, topic = %job.message.topic,
                  "session queue full: dropped message (reject-newest)");
            if let Some(m) = metrics {
                m.publish_dropped("queue-overflow");
            }
            LaneOutcome::Dropped
        }
        Err(e) => {
            if let Some(m) = metrics {
                m.durable_append_failed(durable_failure_reason(&e));
            }
            warn!(client = %job.client.0, error = %e,
                  "failed to enqueue message; withholding the publisher's ack (ADR 0041 T5)");
            // Fail closed like the local ack path (ADR 0018): the completion withholds
            // the publisher's acknowledgement so it retries, instead of acking a
            // message a subscriber will never see.
            LaneOutcome::Failed
        }
    }
}

impl Hub {
    /// Submit `message` for append to its subscriber's durable session lane — the
    /// write the publisher's `QoS` ≥ 1 acknowledgement is gated on (ADR 0001), now run
    /// OFF the command loop (issue #242 / ADR 0061) so a degraded placement group
    /// stalls only its own sessions' appends, never every client on the node.
    ///
    /// **The #238 freeze point.** Everything decision-shaped happens HERE, on-loop,
    /// inside the same dispatch that ran the plan pass — and a dispatch's internal
    /// awaits never interleave another command, so the plan pass's `self.brownout`
    /// read and this submission observe one consistent state: the brownout arm below,
    /// the absolute expiry deadline (receipt time plus interval, ADR 0009 §3 — frozen
    /// from `self.clock`, already inside `message.expires_at`), the target, and the
    /// continuation. The lane worker executes only frozen data and can report only
    /// what the store did ([`LaneOutcome`] has no `Refused` variant, by construction).
    /// A `SetBrownout` that lands after this dispatch therefore affects the NEXT
    /// publish, never this one's admitted jobs — every interleaving linearizes to
    /// "publish committed first, then the flag flipped", exactly as it did when the
    /// append was awaited inline.
    pub(super) fn submit_append(
        &mut self,
        client: &ClientId,
        message: &Message,
        message_expiry: Option<u32>,
        gate: &AppendGate,
        planned_conn: Option<u64>,
    ) -> Submitted {
        let answerable = gate.answerable();
        // Brownout (ADR 0041 T5 disk / T8 memory): an enqueue GROWS the store, so it is
        // refused above the watermark. The publisher is REFUSED with it (0041-T11, issue
        // #238) rather than acked for a message that exists nowhere — "acked means
        // durable" is the product claim, and QoS 0 / clean session is the spec-native way
        // to ask for fire-and-forget.
        if self.brownout {
            // Debug, not warn: the brownout entry/exit EDGES already log at warn/info in
            // `set_brownout_axis`, and a sustained brownout must not flood the very log
            // the operator is diagnosing it from.
            debug!(client = %client.0, topic = %message.topic,
                   "brownout: durable enqueue refused (ADR 0041)");
            // An ANSWERABLE fan-out never gets here: `plan_refusal` decided the refusal
            // before this fan-out took any side effect, which is what makes a refusal
            // effect-free and the publisher's retry idempotent (issue #238). Reaching
            // here means a caller with NOBODY TO TELL — `publish_will`,
            // `deliver_to_windowed_subscribers`, `redeliver_pending`'s ungated paths — so
            // the lost durable copy is a genuine drop, counted as one. The assert is the
            // tripwire for a future refusal axis, or an await slipped between the plan
            // pass and this submission (the decide/commit freeze span, issue #242),
            // that breaks the plan/commit invariant.
            debug_assert!(
                !answerable || message.qos == QoS::AtMostOnce,
                "an answerable fan-out that OWED a durable append reached \
                 submit_append's brownout arm: the plan/commit invariant behind an \
                 effect-free refusal is broken (#238)"
            );
            if let Some(m) = &self.metrics {
                m.publish_dropped("brownout");
            }
            return Submitted::Refused(PublishRefusal::Brownout);
        }
        self.submit_append_job(client, message, message_expiry, gate, planned_conn, None)
    }

    /// The append job itself, after [`submit_append`](Self::submit_append)'s brownout
    /// arm. `delivered` names the packet id a write-elision fallback (ADR 0089) is
    /// already in flight under; the caller has checked brownout itself.
    pub(super) fn submit_append_job(
        &mut self,
        client: &ClientId,
        message: &Message,
        message_expiry: Option<u32>,
        gate: &AppendGate,
        planned_conn: Option<u64>,
        delivered: Option<u16>,
    ) -> Submitted {
        let (origin, dedupe) = gate.origin(&self.node_id);
        let counted = delivered.is_none() && self.elision.window.is_some();
        let job = AppendJob {
            client: client.clone(),
            message: message.clone(),
            work: LaneWork::Append {
                // Frozen at plan time (ADR 0009 §3): the same receipt-time deadline
                // `message.expires_at` carries, never re-read off-loop.
                expiry_at: message
                    .expires_at
                    .or_else(|| message_expiry.map(|s| self.clock.now_epoch_secs() + u64::from(s))),
                origin,
                dedupe,
            },
            then: gate.then(),
            planned_conn,
            retain: message.retain,
            message_expiry,
            queued_at: Instant::now(),
            delivered,
            topic_counted: counted && planned_conn.is_some(),
        };
        self.submit_counted(job)
    }

    /// Route a no-append send through `client`'s busy lane so it cannot overtake an
    /// earlier append's post-durable live send (issue #242). Never refused — no store
    /// growth is involved — but subject to the same lane bound.
    pub(super) fn submit_passthrough(
        &mut self,
        client: &ClientId,
        message: &Message,
        message_expiry: Option<u32>,
        planned_conn: Option<u64>,
    ) -> Submitted {
        let job = AppendJob {
            client: client.clone(),
            message: message.clone(),
            work: LaneWork::Passthrough,
            then: AppendThen::Ungated,
            planned_conn,
            retain: message.retain,
            message_expiry,
            queued_at: Instant::now(),
            delivered: None,
            topic_counted: planned_conn.is_some() && self.elision.window.is_some(),
        };
        self.submit_counted(job)
    }

    /// [`submit_lane_job`](Self::submit_lane_job), counting a job whose live send waits
    /// for it toward its topic's writes in flight (ADR 0089 Amendment 1 A5).
    fn submit_counted(&mut self, job: AppendJob) -> Submitted {
        let key = job.topic_counted.then(|| {
            (
                job.client.clone(),
                job.planned_conn.unwrap_or_default(),
                job.message.topic.clone(),
            )
        });
        let out = self.submit_lane_job(job);
        if let (Some(key), Submitted::Queued) = (key, &out) {
            *self.elision.writing.entry(key).or_default() += 1;
        }
        out
    }

    /// This session's append lane, spawning it (bounded channel + worker) on first use.
    pub(super) fn lane_for(&mut self, client: &ClientId) -> &mut AppendLane {
        if !self.append_lanes.contains_key(client) {
            // The channel holds LANE_CONTROL_HEADROOM slots beyond the delivery cap
            // (enforced on `outstanding` below) so a discard/spill control job is
            // admitted even at the cap — see LANE_CONTROL_HEADROOM.
            let (tx, rx) = mpsc::channel(LANE_QUEUE_CAP + LANE_CONTROL_HEADROOM);
            // Spawned INTO the hub's own JoinSet, never bare: the worker holds the
            // store's exclusive handle, so its lifetime must not outlive the hub's
            // (see `owned_tasks`).
            let spawner = self.spawner();
            self.owned_tasks.spawn_on(
                append_lane_worker(
                    self.store.clone(),
                    self.self_tx.clone(),
                    rx,
                    self.metrics.clone(),
                    self.durable_plane.is_some(),
                ),
                &spawner,
            );
            self.append_lanes.insert(
                client.clone(),
                AppendLane {
                    tx,
                    outstanding: 0,
                    failing: 0,
                },
            );
        }
        self.append_lanes
            .get_mut(client)
            .expect("just inserted above")
    }

    /// Spawn a task that holds an `Arc` of the session store, OWNED by the hub.
    ///
    /// Never `tokio::spawn` such a task bare. The store's redb handle is an exclusive
    /// lock, so a task holding it past the node's stop keeps the data dir locked and the
    /// next start fails with "Database already open. Cannot acquire lock." — and at a
    /// full-cluster stop every store call blocks for the replication bound, so "it
    /// finishes quickly" is exactly the assumption that does not hold. Spawning into
    /// `owned_tasks` makes the abort that stops the node cascade here too (see
    /// [`Hub::owned_tasks`]).
    pub(super) fn spawn_owned<F>(&mut self, fut: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let spawner = self.spawner();
        self.owned_tasks.spawn_on(fut, &spawner);
    }

    /// Admit one job into its session's lane (spawning the lane on first use), record
    /// the gate obligation, and return. `try_send` only: the loop NEVER awaits lane
    /// capacity — at the cap the NEWEST job is rejected (reject-newest keeps the
    /// lane's FIFO order intact) and the caller fails closed.
    pub(super) fn submit_lane_job(&mut self, job: AppendJob) -> Submitted {
        let client = job.client.clone();
        // A rejected append/passthrough is LOST or withheld — counted as a drop. A
        // rejected record job is only DEFERRED (its message is already durable at
        // its offset; the caller requeues it at the backlog front), so counting it
        // as dropped would be a lie the operator alerts on.
        let deferred_only = matches!(job.work, LaneWork::RecordOutbound { .. });
        let then = job.then.clone();
        let admitted = {
            let lane = self.lane_for(&client);
            // Delivery jobs are admitted only while channel occupancy is under
            // LANE_QUEUE_CAP — the remaining LANE_CONTROL_HEADROOM slots belong to
            // control jobs (discard/spill), which bypass this check.
            lane.admits_delivery() && lane.tx.try_send(LaneJob::Deliver(Box::new(job))).is_ok()
        };
        if !admitted {
            warn!(
                client = %client.0, cap = LANE_QUEUE_CAP,
                "append lane full: rejecting the newest job (ack withheld / drop / \
                 deferral) — this session's placement group is not keeping up \
                 (issue #242)"
            );
            if !deferred_only {
                if let Some(m) = &self.metrics {
                    m.publish_dropped("append-backlog-full");
                }
            }
            return Submitted::Full;
        }
        let lane_depth = {
            let lane = self.lane_for(&client);
            lane.outstanding += 1;
            lane.outstanding
        };
        // Record the obligation SYNCHRONOUSLY, inside the same dispatch that
        // created the gate, so no interleaved command can observe the gate
        // with obligations not yet registered (ACK-AFTER-DURABLE, #124).
        match then {
            AppendThen::Gate(id) => {
                if let Some(p) = self.pending_publishes.get_mut(id) {
                    p.appends_outstanding += 1;
                    // The relaxed congestion valve (issue #399): a deep lane
                    // downgrades THIS publish's relaxed completion to the
                    // quorum rule, throttling the window before overflow.
                    if lane_depth >= RELAXED_CONGESTION_DEPTH {
                        p.congested = true;
                    }
                }
            }
            AppendThen::Peer(node, seq) => {
                let g = self
                    .remote_append_pending
                    .entry((node, seq))
                    .or_insert(RemoteAppendGate {
                        awaiting: 0,
                        worst: DurableOutcome::Ok,
                        congested: false,
                        answered: false,
                        reached: false,
                        held: false,
                    });
                g.awaiting += 1;
                // The valve's owner half (issue #399): a deep lane holds a
                // relaxed forward's verdict back to append completion.
                if lane_depth >= RELAXED_CONGESTION_DEPTH {
                    g.congested = true;
                }
            }
            AppendThen::Shard(origin, id) => self.register_shard_gate(origin, id),
            AppendThen::Ungated => {}
        }
        Submitted::Queued
    }

    /// The sweep's pass over the append lanes, once a tick.
    ///
    /// Counts the tick against every lane's failing mark (issue #1219), idle or not:
    /// a mark ends [`LANE_FAILING_TICKS`] sweeps after the lane's last failure even
    /// when other work keeps the lane busy and no append is answered on it.
    ///
    /// Then reaps the idle lanes (issue #242): dropping the sender ends the worker,
    /// and a later submission re-spawns one. Only with zero outstanding jobs, so no
    /// completion is ever orphaned; and not while its mark is counting, because the
    /// mark lives on the lane.
    pub(super) fn sweep_append_lanes(&mut self) {
        self.append_lanes.retain(|_, lane| {
            lane.failing = lane.failing.saturating_sub(1);
            lane.outstanding > 0 || lane.failing > 0
        });
    }

    /// Handle one lane job's completion (issue #242 / ADR 0061): the on-loop second
    /// half of a durable append. Runs on the single-threaded loop like every dispatch,
    /// so all pending-publish, in-flight, and lane mutation stays race-free —
    /// ADR 0017's argument, applied to appends.
    // One completion, decided in one place: splitting it would separate the send
    // decision from the gate bookkeeping that depends on it.
    #[allow(clippy::too_many_lines)]
    pub(super) fn append_done(&mut self, job: AppendJob, outcome: LaneOutcome) {
        if let Some(lane) = self.append_lanes.get_mut(&job.client) {
            lane.outstanding = lane.outstanding.saturating_sub(1);
            lane.note_outcome(outcome);
        }
        // The last write in flight on its topic, with deliveries waiting behind it (ADR
        // 0089 Amendment 3): they go once this one's live send is done, at the end.
        let landed = if job.topic_counted {
            self.write_landed(&job)
        } else {
            None
        };
        let failed = matches!(outcome, LaneOutcome::Failed);
        // The second lane stage — ADR 0057's outbound-id record (issue #242
        // finding A) — has its own completion contract: the post-record wire send.
        if let LaneWork::RecordOutbound { pkid, offset } = job.work {
            self.outbound_record_done(job, pkid, offset, outcome);
            if let Some(key) = landed {
                self.release_behind(key, failed);
            }
            return;
        }
        let offset = match outcome {
            LaneOutcome::Stored(o) => {
                // The one place a durable copy comes into existence — so the one place
                // that can honestly say a publish IS stored somewhere (issue #238).
                self.durable_writes += 1;
                // This hub's own append (issue #1058), noted before the send below reads
                // it. A first delivery: the hub vouches for its sends from here on, so
                // neither it nor a later one is marked `DUP` for history the hub does not
                // have. A re-delivery (#784): another node may have handed it to the
                // client already, so it is marked.
                if let Some(inf) = self.inflight.get_mut(&job.client) {
                    if matches!(job.work, LaneWork::Append { dedupe: true, .. }) {
                        inf.note_replayed_append(o);
                    } else {
                        inf.note_own_append(o);
                    }
                }
                Some(o)
            }
            // Nothing new was written: dropped, failed, passed through, or held (#784).
            _ => None,
        };
        // The post-durable live send (ACK-AFTER-DURABLE's wire half, #124): the packet
        // structurally cannot reach the conn channel before the store answered —
        // this is the only send site for a lane-routed delivery, and it holds the
        // store's own offset. Sent to the exact connection the delivery was planned
        // against; after a reconnect, only when the attach replay provably did not
        // cover the stored offset (every replayed entry raises the session's
        // high-water, and offsets are monotone) — otherwise the durable copy is (or
        // was) the replay's to deliver, and sending again would duplicate. While a
        // connect is mid-recovery (`connecting`), nothing is sent: the old connection
        // is being replaced and the new one's replay owns delivery.
        let mut send = !self.connecting.contains_key(&job.client)
            && match outcome {
                // Held (#784): already queued here, the attach replay's to deliver.
                LaneOutcome::Failed | LaneOutcome::Held => false,
                // A replay is still reading this session's queue (#1235): the stored
                // copy is the replay's to deliver, in the queue's order. Sending it now
                // would overtake older queued messages and arrive twice. Nor does a
                // delivery with no copy in the log overtake that unread tail (0041-T19):
                // a queue-cap drop of any `QoS`, or a `QoS` > 0 passthrough (below). MQTT
                // orders a topic's messages, and this one is legal to drop.
                LaneOutcome::Stored(_) | LaneOutcome::Dropped
                    if self.replays.contains_key(&job.client) =>
                {
                    false
                }
                LaneOutcome::Passed
                    if job.message.qos != QoS::AtMostOnce
                        && self.replays.contains_key(&job.client) =>
                {
                    self.note_delivery_dropped(
                        &job.client,
                        "queue_full",
                        &job.message,
                        job.retain,
                        job.message_expiry,
                    );
                    false
                }
                // No durable copy exists (queue-cap drop) or none was owed
                // (passthrough): the live send is delivery itself, valid only for
                // the exact planned connection.
                LaneOutcome::Dropped | LaneOutcome::Passed => self
                    .online
                    .get(&job.client)
                    .is_some_and(|o| Some(o.conn_id) == job.planned_conn),
                LaneOutcome::Stored(o) => match self.online.get(&job.client) {
                    None => false, // offline: the durable copy replays on reconnect
                    Some(online) if Some(online.conn_id) == job.planned_conn => true,
                    Some(_) => {
                        // (Re)attached mid-flight: deliver only what the replay
                        // could not have seen, into a still-persistent session.
                        self.is_persistent(&job.client)
                            && self
                                .inflight
                                .get(&job.client)
                                .is_none_or(|i| o > i.high_water)
                    }
                },
            };
        // A write-elision fallback (ADR 0089): the message went on the wire before
        // this write. Never send it again; give its in-flight entry the offset, so the
        // subscriber's PUBACK truncates it, or settle the offset at once if that PUBACK
        // has already come.
        if let Some(pkid) = job.delivered {
            send = false;
            if let Some(o) = offset {
                self.link_elided_offset(&job.client, pkid, &job.message, o);
            }
        }
        self.note_queue_rejected(&job, outcome, send);
        if send && self.park_ordering_gated_qos0(&job) {
            send = false;
        }
        if send {
            if let Some(tx) = self.online.get(&job.client).map(|s| s.tx.clone()) {
                if self.send_to_client(
                    &job.client,
                    &tx,
                    &job.message,
                    job.retain,
                    job.message_expiry,
                    offset,
                ) {
                    if let Some(m) = &self.metrics {
                        m.publish_delivered(qos_num(job.message.qos));
                    }
                }
            }
        }
        match job.then {
            AppendThen::Gate(id) => {
                if let Some(p) = self.pending_publishes.get_mut(id) {
                    p.appends_outstanding = p.appends_outstanding.saturating_sub(1);
                    // A held copy is a stored copy (#784): the session's queue has it.
                    if offset.is_some() || matches!(outcome, LaneOutcome::Held) {
                        // Event-driven successor of the old durable-writes snapshot
                        // trick: a refusal for this publish may now only WITHHOLD
                        // (issue #238).
                        p.stored = true;
                    }
                }
                match outcome {
                    // Fail closed like the inline path did (ADR 0041 T5): withhold.
                    LaneOutcome::Failed => self.drop_pending(id),
                    _ => self.try_complete_pending(id),
                }
            }
            AppendThen::Peer(node, seq) => {
                let out = match outcome {
                    LaneOutcome::Failed => DurableOutcome::Failed,
                    _ => DurableOutcome::Ok,
                };
                if let Some(g) = self.remote_append_pending.get_mut(&(node.clone(), seq)) {
                    g.awaiting = g.awaiting.saturating_sub(1);
                    g.worst = g.worst.and(out);
                    // A gate held for an open takeover (issue #1031) is answered by
                    // the hold's release, not by its last append — unless an append
                    // failed: `Failed` withholds at the origin whatever the takeover
                    // brings, so there is nothing left to hold for, and a verdict
                    // the origin is waiting on must not be delayed by the window.
                    if g.held && !matches!(g.worst, DurableOutcome::Ok) {
                        g.held = false;
                        self.held_forwards
                            .retain(|h| !(h.node == node && h.seq == seq));
                    }
                    if g.awaiting == 0 && !g.held {
                        if let Some(g) = self.remote_append_pending.remove(&(node.clone(), seq)) {
                            if g.answered {
                                // The relaxed early verdict (issue #399) already
                                // went out at submit-acceptance; a degradation
                                // after it is the tier's stated asymmetry —
                                // surfaced here, never re-answered.
                                if !matches!(g.worst, DurableOutcome::Ok) {
                                    warn!(
                                        origin = %node.0, seq,
                                        "relaxed forward's append degraded after its \
                                         early verdict (issue #399): the durable copy \
                                         did not land — the publisher accepted this \
                                         trade per message (ADR 0072)"
                                    );
                                    if let Some(m) = &self.metrics {
                                        m.publish_dropped("relaxed-post-verdict-append");
                                    }
                                }
                            } else {
                                self.answer_forward(
                                    &node,
                                    seq,
                                    g.worst.to_verdict_reached(g.reached),
                                );
                            }
                        }
                    }
                }
            }
            AppendThen::Shard(_, id) => {
                let out = match outcome {
                    LaneOutcome::Failed => DurableOutcome::Failed,
                    _ => DurableOutcome::Ok,
                };
                self.settle_shard(id, out, false);
            }
            AppendThen::Ungated => {}
        }
        if let Some(key) = landed {
            self.release_behind(key, failed);
        }
    }

    /// A `QoS` 0 passthrough completion must not slip past a delivery that is
    /// ADMITTED but momentarily parked off the wire — an outbound-id record staged
    /// after the passthrough was queued (issue #242 finding A), a packet-id block
    /// reservation in flight, or anything already waiting in the backlog. Returns
    /// `true` after parking such a completion in the backlog — the one per-client
    /// ordering buffer — so the gate's completion drains it in exact FIFO order
    /// (delaying a `QoS` 0 is always legal; overtaking is what nothing permits).
    /// `QoS` > 0 passthroughs need no re-check: their send runs through
    /// `send_to_client`, whose backlog gate already diverts them.
    pub(super) fn park_ordering_gated_qos0(&mut self, job: &AppendJob) -> bool {
        let gated = matches!(job.work, LaneWork::Passthrough)
            && job.message.qos == QoS::AtMostOnce
            && self.inflight.get(&job.client).is_some_and(|i| {
                i.records_pending > 0 || i.reserve_outstanding || !i.backlog.is_empty()
            });
        if !gated {
            return false;
        }
        let limits = self.subscriber_limits;
        let keep_logged = self.backlog_read_back;
        let inf = self.inflight.entry(job.client.clone()).or_default();
        let evicted = match inf.push_backlog(
            BacklogEntry::new(job.message.clone(), job.retain, job.message_expiry, None),
            &limits,
            keep_logged,
        ) {
            Pushed::Admitted(evicted) => evicted,
            // The backlog is full of messages the session's log holds (0041-T19): this
            // `QoS` 0 is shed rather than one of them. Still "parked" for the caller: it
            // must not go out either, which would overtake them.
            Pushed::Refused(entry, bound) => {
                if let Some(m) = &self.metrics {
                    m.publish_dropped("backlog-overflow");
                }
                debug!(client = %job.client.0, bound = bound.as_str(),
                       "flow-control backlog full of messages the session's log holds: \
                        shedding an order-parked QoS 0");
                self.note_delivery_dropped(
                    &job.client,
                    "queue_full",
                    &entry.message,
                    entry.retain,
                    entry.message_expiry,
                );
                return true;
            }
        };
        if !evicted.is_empty() {
            let bytes = inf.backlog.bytes();
            for (e, _) in &evicted {
                if let Some(offset) = e.offset {
                    inf.release(offset);
                }
                if let Some(m) = &self.metrics {
                    m.publish_dropped("backlog-overflow");
                }
            }
            warn_backlog_eviction(&job.client, &evicted, bytes, &limits);
            for (e, _) in &evicted {
                self.note_delivery_dropped(
                    &job.client,
                    "queue_full",
                    &e.message,
                    e.retain,
                    e.message_expiry,
                );
            }
            self.truncate_acked(&job.client);
        }
        true
    }

    /// Completion of one staged outbound-id record (issue #242 finding A): the ONLY
    /// send site for a `QoS` 2 delivery with a durable offset — it holds the record
    /// write's own outcome, so the packet structurally cannot reach the wire before
    /// the store answered. ADR 0057's ordering, relocated, not weakened.
    pub(super) fn outbound_record_done(
        &mut self,
        job: AppendJob,
        pkid: u16,
        offset: Offset,
        outcome: LaneOutcome,
    ) {
        if let Some(inf) = self.inflight.get_mut(&job.client) {
            inf.records_pending = inf.records_pending.saturating_sub(1);
        }
        // The exact-conn fence (the same rule the append completion applies): a
        // reconnect never re-sends — the staged entry was dropped at
        // detach/takeover and the durable copy is the replay's to deliver; while a
        // connect is mid-recovery, the new connection's replay owns delivery.
        let fence = !self.connecting.contains_key(&job.client)
            && self
                .online
                .get(&job.client)
                .is_some_and(|o| Some(o.conn_id) == job.planned_conn);
        match outcome {
            LaneOutcome::Stored(_) if fence => {
                // Recorded durably: the handshake may now start under this id.
                if let Some(p) = self
                    .inflight
                    .get_mut(&job.client)
                    .and_then(|inf| inf.pending.get_mut(&pkid))
                {
                    p.state = OutState::AwaitingPubRec;
                }
                if let Some(tx) = self.online.get(&job.client).map(|o| o.tx.clone()) {
                    let _ = tx.send_from(
                        publish_packet(
                            &job.message.topic,
                            job.message.payload.clone(),
                            job.message.qos,
                            Some(pkid),
                            false,
                            job.retain,
                            job.message_expiry,
                            &job.message.app,
                            &self.matching_sub_ids(&job.client, &job.message.topic),
                        ),
                        self.delivery_origin(&job.message.app),
                    );
                    if let Some(m) = &self.metrics {
                        m.publish_delivered(qos_num(job.message.qos));
                    }
                }
                // The gate is open again: release anything it diverted, in order.
                self.drain_backlog(&job.client);
            }
            LaneOutcome::Stored(_) => {
                // Fence failed (reconnect / mid-connect): nothing is sent — the
                // durable copy replays. Clean up a leftover staged entry,
                // state-checked so a replay's rebuilt entry under the same id is
                // never touched; the offset stays owed, holding truncation.
                self.drop_staged_entry(&job.client, pkid);
                self.drain_backlog(&job.client);
            }
            LaneOutcome::Failed
            | LaneOutcome::Dropped
            | LaneOutcome::Passed
            | LaneOutcome::Held => {
                // The record write failed — ADR 0057's failure arm, relocated
                // verbatim: the PUBLISH is withheld, not sent under an id that
                // would not survive. The message is already durable at `offset`,
                // so nothing is lost — back to the FRONT of the backlog (ordering
                // holds); the next drain retries. Deliberately NO drain here:
                // retrying in this same completion would spin against a store
                // that just refused.
                self.drop_staged_entry(&job.client, pkid);
                warn!(client = %job.client.0, pkid,
                      "outbound QoS2 id could not be made durable; delivery deferred");
                if let Some(m) = &self.metrics {
                    m.publish_dropped("outbound-id-write-failed");
                }
                if fence {
                    self.inflight
                        .entry(job.client.clone())
                        .or_default()
                        .backlog
                        .push_front_admitted(BacklogEntry::new(
                            job.message,
                            job.retain,
                            job.message_expiry,
                            Some(offset),
                        ));
                }
                // Fence failed: the entry is simply dropped — the offset stays
                // owed and the reattach replay owns delivery, the same rule the
                // detach spill applies to offset-carrying backlog entries.
            }
        }
    }

    /// Remove `pkid`'s pending entry only while it is still `AwaitingIdRecord` — a
    /// stale completion must never disturb an entry the attach replay rebuilt under
    /// the same id (ADR 0057's restored table re-inserts original ids).
    pub(super) fn drop_staged_entry(&mut self, client: &ClientId, pkid: u16) {
        if let Some(inf) = self.inflight.get_mut(client) {
            if inf
                .pending
                .get(&pkid)
                .is_some_and(|p| p.state == OutState::AwaitingIdRecord)
            {
                inf.pending.remove(&pkid);
            }
        }
    }

    /// The off-loop packet-id block reservation answered (ADR 0007 T9 / issue #242
    /// finding A): bank the base — `0` (no durable session) and an error both bank
    /// a bare refill, today's in-memory fallback verbatim — and drain the
    /// deliveries that deferred on it.
    pub(super) fn pkid_block_reserved(
        &mut self,
        client: &ClientId,
        result: Result<u16, mqtt_storage::StorageError>,
    ) {
        let inf = self.inflight.entry(client.clone()).or_default();
        inf.reserve_outstanding = false;
        inf.banked_base = Some(match result {
            // base = persisted high-water before the reservation; resume from it.
            Ok(base) => base,
            Err(e) => {
                debug!(client = %client.0, error = %e,
                       "packet-id reservation failed; in-memory fallback");
                0
            }
        });
        self.drain_backlog(client);
    }

    /// The packet-id block is spent and nothing is banked (issue #242 finding A):
    /// park `entry` at the backlog FRONT (ordering holds — the delivery waits in
    /// the backlog, not the loop) and run the durable block reservation in a
    /// spawned single-flight task owning only `(client, store, self_tx)` — the
    /// off-loop contract. [`PkidBlockReserved`](HubCommand::PkidBlockReserved)
    /// banks the result and drains.
    pub(super) fn defer_for_pkid_block(&mut self, client: &ClientId, entry: BacklogEntry) {
        self.inflight
            .entry(client.clone())
            .or_default()
            .backlog
            .push_front_admitted(entry);
        self.reserve_pkid_block(client);
    }

    /// Reserve `client`'s next packet-id block off-loop, single-flight: nothing happens
    /// while a reservation is in flight or a block is banked already.
    /// [`PkidBlockReserved`](HubCommand::PkidBlockReserved) banks the answer and drains.
    /// Run once a block is spent ([`defer_for_pkid_block`](Self::defer_for_pkid_block)),
    /// and ahead of need: when a durable session attaches, and when its current block is
    /// down to [`PKID_RESERVE_AHEAD`](super::PKID_RESERVE_AHEAD) ids (ADR 0089 Amendment 4).
    pub(super) fn reserve_pkid_block(&mut self, client: &ClientId) {
        let inf = self.inflight.entry(client.clone()).or_default();
        if inf.reserve_outstanding || inf.banked_base.is_some() {
            return;
        }
        inf.reserve_outstanding = true;
        let store = self.store.clone();
        let self_tx = self.self_tx.clone();
        let client = client.clone();
        self.spawn_owned(async move {
            let result = store.reserve_packet_ids(&client, PKID_BLOCK).await;
            let _ = self_tx.send(HubCommand::PkidBlockReserved { client, result });
        });
    }
}
