//! Per-subscriber backpressure bounds: the operator-settable limits on the
//! **in-memory** structures one stalled subscriber can grow, and the exact byte
//! accounting the byte-shaped ones rest on (issue #241, ADR 0041 T10).
//!
//! ## What this bounds — RAM, per online subscriber, per node
//!
//! A single stalled subscriber holds three per-subscriber in-memory structures, and
//! before this module only the first was bounded at all, in messages, by a hard-coded
//! constant:
//!
//! | structure | bound | mechanism |
//! |---|---|---|
//! | flow-control backlog ([`BacklogQueue`]) | [`SubscriberLimits::max_backlog_messages`] + [`max_backlog_bytes`](SubscriberLimits::max_backlog_bytes) | on a store that keeps the session's log, an entry the log holds is never evicted: one that does not fit stays in the log and is read back (0041-T19); otherwise drop-oldest (ADR 0012) |
//! | in-flight window (`Inflight::pending`) | [`SubscriberLimits::max_inflight_messages`] | a pure GATE on the effective outbound Receive Maximum — the surplus diverts into the backlog, nothing is dropped |
//! | outbound socket channel (`Outbound`) | [`SubscriberLimits::max_outbound_bytes`] | shed `QoS` 0 only, at the existing gate site (#123) |
//!
//! **None of these bound disk.** The per-session *durable offline queue* is a different
//! structure with its own count cap (`MQTTD_MAX_QUEUED_MESSAGES`) and overflow policy
//! (`MQTTD_QUEUE_OVERFLOW`), enforced in the store; the aggregate disk bound is the
//! `MQTTD_STORE_MAX_BYTES` watermark. A byte cap for the durable queue is deliberately
//! still open (0041-T6): the store enforces its count in O(1) from the log's live range
//! without ever materializing the queue, and an exact byte total there needs a
//! *persisted* per-session counter that stays exact across append, truncate, crash
//! recovery, quorum replication and follower nodes — a counter that drifts fires the cap
//! at the wrong time and makes the operator's disk arithmetic wrong, which is worse than
//! no counter. A byte eviction here does release its entry's offset and truncate, so the
//! RAM cap shrinks the durable log *earlier*; it does not bound it.
//!
//! ## What a message's bytes ARE
//!
//! ```text
//! message_bytes(m) = ENTRY_OVERHEAD + m.topic.len() + m.payload.len() + m.app.accounted_bytes()
//! ```
//!
//! Not payload-only: topics and user properties are publisher-controlled and forwarded
//! verbatim, so a payload-only counter could be evaded by a factor of hundreds. Not the
//! encoded packet length either: the encoding is version-dependent (a v5 property block,
//! a topic-alias substitution, v3.1.1's absence of both), and ONE queued entry is
//! delivered to subscribers on different versions with different Maximum Packet Sizes —
//! so "the encoded size" is a property of a `(subscriber, entry)` pair, not of the
//! entry, and a total that must be recomputed per observer cannot be the single running
//! number the operator's arithmetic needs. The accounted size sits within a few dozen
//! bytes of the v5 encoding for any realistic message.
//!
//! The counter is exactly the **sum of `message_bytes` over the resident entries** — it
//! is not a heap measurement. Real RSS per entry is higher (allocator rounding, the
//! `VecDeque`'s spare capacity), so `MQTTD_MAX_BACKLOG_BYTES` bounds *message bytes held
//! for one subscriber*, and `docs/SIZING.md` keeps its RSS allowance rather than
//! pretending the cap is an RSS ceiling.
//!
//! ## Why the queue lives here and not in `hub.rs`
//!
//! Rust privacy is per-module. A `bytes` counter next to a `VecDeque` in an
//! 18 000-line module would be writable by all of that module, and exactness would rest
//! on every future edit remembering to adjust it. Here [`BacklogQueue`]'s fields are
//! private, the mutators are the only way in, and each pairs its `q` mutation with its
//! `bytes` adjustment in the same expression. The compiler, not a convention, is what
//! keeps the total exact — and a mutation site that does not exist as a method cannot be
//! added by accident.

use std::collections::VecDeque;

use mqtt_codec::Packet;
use mqtt_core::Message;
use mqtt_storage::Offset;

/// The fixed per-entry envelope charged on top of a message's variable-length bytes:
/// the queue slot, the [`Message`] struct, the `Bytes` header, and the
/// expiry/offset/retain fields around it.
///
/// Guarded by the compile-time asserts below so it cannot silently become an
/// under-count as either struct grows. If one trips, raise this constant **and update
/// the worst-case arithmetic in `README.md` and `docs/SIZING.md` in the same commit** —
/// the number is documented, so a change to it is a documentation change.
pub const ENTRY_OVERHEAD: usize = 256;

const _: () = assert!(std::mem::size_of::<BacklogEntry>() <= ENTRY_OVERHEAD);
const _: () = assert!(std::mem::size_of::<Packet>() <= ENTRY_OVERHEAD);

/// Today's hard-coded `MAX_BACKLOG`, now the default of
/// [`SubscriberLimits::max_backlog_messages`].
///
/// One definition in the tree: the constant moved here rather than being copied, so the
/// "unset config behaves exactly as before" claim is structural rather than a matching
/// pair of literals.
pub const DEFAULT_MAX_BACKLOG_MESSAGES: usize = 10_000;

/// The operator-settable bounds on what ONE online subscriber may hold in memory
/// (issue #241). Read at startup; a reload reports `limits` as requires-restart
/// (ADR 0041 §6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubscriberLimits {
    /// Messages the flow-control backlog may hold before drop-oldest evicts
    /// (`MQTTD_MAX_BACKLOG_MESSAGES`). There is deliberately no "unbounded" setting:
    /// ADR 0012 requires this structure be bounded.
    pub max_backlog_messages: usize,
    /// Accounted bytes the flow-control backlog may hold before drop-oldest evicts
    /// (`MQTTD_MAX_BACKLOG_BYTES`). `None` = off, which is exactly today's behaviour.
    pub max_backlog_bytes: Option<usize>,
    /// Accounted bytes that may sit unwritten in one client's outbound channel before
    /// `QoS` 0 is shed (`MQTTD_MAX_OUTBOUND_BYTES`). `None` = off; the packet-count cap
    /// (`MAX_OUTBOUND_QUEUE`) applies either way.
    pub max_outbound_bytes: Option<usize>,
    /// A ceiling on the effective outbound Receive Maximum
    /// (`MQTTD_MAX_INFLIGHT_MESSAGES`): the broker sends at most
    /// `min(client Receive Maximum, this)` unacked `QoS` > 0 publishes. `None` = the
    /// client's own value verbatim (`u16::MAX` for every v3.1.1 client and any v5 client
    /// that sends no property). A pure gate — the surplus waits in the backlog.
    pub max_inflight_messages: Option<u16>,
}

impl Default for SubscriberLimits {
    /// Exactly today's behaviour: the former `MAX_BACKLOG` count, and the byte
    /// dimension **off** rather than defaulted.
    ///
    /// The byte cap's only enforcement mechanism is evicting already-acked, already
    /// durable messages. Any finite default would mean an operator upgrades, changes no
    /// configuration, and the broker starts silently discarding messages it previously
    /// delivered — the one direction that also breaks a durability claim. There is no
    /// safe number to guess, so there is no number.
    fn default() -> Self {
        Self {
            max_backlog_messages: DEFAULT_MAX_BACKLOG_MESSAGES,
            max_backlog_bytes: None,
            max_outbound_bytes: None,
            max_inflight_messages: None,
        }
    }
}

/// Which bound fired an eviction — a log field, never a metric label (the counter stays
/// `publish_dropped{reason="backlog-overflow"}` with its existing label set).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BacklogBound {
    /// The message-count bound.
    Messages,
    /// The byte bound.
    Bytes,
}

impl BacklogBound {
    /// The word used in the log line.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Messages => "messages",
            Self::Bytes => "bytes",
        }
    }
}

/// A `QoS` > 0 message held back because the session's Receive Maximum quota is full
/// (ADR 0012) — or, for a `QoS` 0, parked purely to keep per-client wire order
/// (issue #242 finding A). It has no packet id yet: one is assigned when it is finally
/// sent.
#[derive(Debug)]
pub struct BacklogEntry {
    pub(crate) message: Message,
    pub(crate) retain: bool,
    pub(crate) message_expiry: Option<u32>,
    /// Its durable log offset, as for `PendingOut::offset` (#124).
    pub(crate) offset: Option<Offset>,
}

impl BacklogEntry {
    /// Assemble an entry. The only constructor, so every entry that can enter a
    /// [`BacklogQueue`] is one whose size the queue can account for.
    #[must_use]
    pub fn new(
        message: Message,
        retain: bool,
        message_expiry: Option<u32>,
        offset: Option<Offset>,
    ) -> Self {
        Self {
            message,
            retain,
            message_expiry,
            offset,
        }
    }

    /// Its accounted size, by the definition in the module docs.
    #[must_use]
    pub fn accounted_bytes(&self) -> usize {
        message_bytes(&self.message)
    }
}

/// One subscriber's flow-control backlog: a FIFO of not-yet-sent `QoS` > 0 deliveries
/// (plus order-parked `QoS` 0s), bounded in **both** messages and bytes, with a running
/// byte total that cannot drift.
///
/// The fields are private to this module — that is the point of the module. Every
/// mutator below adjusts `bytes` in the same expression as its `q` mutation, so the
/// total is exact at every observation point, and `hub.rs` cannot reach past them.
#[derive(Debug, Default)]
pub struct BacklogQueue {
    q: VecDeque<BacklogEntry>,
    bytes: usize,
    /// Resident entries with a log offset: the ones the session's log also holds.
    logged: usize,
}

/// What [`BacklogQueue::push_back_keeping_logged`] did with an entry (0041-T19).
#[derive(Debug)]
#[allow(clippy::large_enum_variant)] // returned once per push and matched at once; a box
                                     // would allocate on every refusal of a read-back
pub enum Pushed {
    /// Admitted. The entries evicted to make room, oldest first, with the bound that
    /// evicted each; none of them has a log offset.
    Admitted(Vec<(BacklogEntry, BacklogBound)>),
    /// Not admitted, and nothing evicted: making room would have meant evicting an entry
    /// the session's log holds, or the entry itself has a log offset and does not fit.
    /// The bound is the one it would have passed.
    Refused(BacklogEntry, BacklogBound),
}

impl Pushed {
    /// The evicted entries of an admitted push; empty for a refusal.
    #[cfg(test)]
    #[must_use]
    pub fn evicted(self) -> Vec<(BacklogEntry, BacklogBound)> {
        match self {
            Self::Admitted(evicted) => evicted,
            Self::Refused(..) => Vec::new(),
        }
    }
}

impl BacklogQueue {
    /// Append `entry`, then evict from the FRONT until both bounds hold (drop-oldest,
    /// ADR 0012, policy unchanged). Returns the evicted entries oldest-first — the
    /// caller must release each one's durable offset, since nothing will deliver it and
    /// an offset owed forever would stop the log ever being truncated — paired with the
    /// bound that evicted it.
    ///
    /// The byte bound may evict several entries where the count bound evicts exactly
    /// one. `q.len() > 1` is a **forward-progress invariant**: the just-pushed entry is
    /// never evicted, so a message larger than the whole byte cap is delivered rather
    /// than dropped forever (and the overshoot it costs is in the documented
    /// arithmetic). With the defaults the boundary is bit-identical to the former
    /// `len() >= MAX_BACKLOG` pre-check: 10 000 pushes evict nothing, the 10 001st
    /// evicts exactly the oldest.
    pub fn push_back_capped(
        &mut self,
        entry: BacklogEntry,
        limits: &SubscriberLimits,
    ) -> Vec<(BacklogEntry, BacklogBound)> {
        self.push_back_unchecked(entry);
        let mut evicted = Vec::new();
        while self.q.len() > 1 {
            let Some(bound) = over(limits, self.q.len(), self.bytes) else {
                break;
            };
            match self.pop_front() {
                Some(e) => evicted.push((e, bound)),
                None => break,
            }
        }
        evicted
    }

    /// Append `entry` for a session whose log holds every entry that has an offset
    /// (0041-T19): such an entry is never evicted, because it can be read back from the
    /// log instead of being lost.
    ///
    /// - An empty queue, or an entry that fits both bounds, is admitted.
    /// - An entry WITH an offset that does not fit is refused, and the caller leaves it in
    ///   the log to be read back. The one exception is a queue holding no entry with an
    ///   offset: the entry is admitted past the bound, so the oldest message still owed
    ///   always has a slot and a read-back always moves (at most one such overshoot,
    ///   because the next entry with an offset finds this one).
    /// - An entry WITHOUT an offset evicts from the front exactly as
    ///   [`push_back_capped`](Self::push_back_capped) would, provided none of the
    ///   entries that would go has an offset. Otherwise it is refused and nothing is
    ///   evicted: the newest message, which has no other copy, is shed rather than an
    ///   older one that has.
    pub fn push_back_keeping_logged(
        &mut self,
        entry: BacklogEntry,
        limits: &SubscriberLimits,
    ) -> Pushed {
        let (len, bytes) = (self.q.len() + 1, self.bytes + entry.accounted_bytes());
        let Some(first_bound) = over(limits, len, bytes).filter(|_| !self.q.is_empty()) else {
            self.push_back_unchecked(entry);
            return Pushed::Admitted(Vec::new());
        };
        if entry.offset.is_some() {
            if self.logged == 0 {
                self.push_back_unchecked(entry);
                return Pushed::Admitted(Vec::new());
            }
            return Pushed::Refused(entry, first_bound);
        }
        // Walk the front the way the eviction loop would, and refuse if it would reach
        // an entry the log holds. O(entries evicted).
        let (mut len, mut bytes) = (len, bytes);
        for front in &self.q {
            if len <= 1 {
                break;
            }
            let Some(bound) = over(limits, len, bytes) else {
                break;
            };
            if front.offset.is_some() {
                return Pushed::Refused(entry, bound);
            }
            len -= 1;
            bytes -= front.accounted_bytes();
        }
        let evicted = self.push_back_capped(entry, limits);
        debug_assert!(
            evicted.iter().all(|(e, _)| e.offset.is_none()),
            "an entry the session's log holds was evicted"
        );
        Pushed::Admitted(evicted)
    }

    /// Whether the next entry, however small, would pass a bound: a delivery now would
    /// evict the oldest entry, be refused, or — for a session whose log holds it — be
    /// left in the log to be read back. Never for an empty queue, which admits any entry
    /// (the forward-progress rule of [`push_back_capped`](Self::push_back_capped)).
    #[must_use]
    pub fn at_bound(&self, limits: &SubscriberLimits) -> bool {
        !self.q.is_empty() && over(limits, self.q.len() + 1, self.bytes + ENTRY_OVERHEAD).is_some()
    }

    /// Append without checking a bound.
    fn push_back_unchecked(&mut self, entry: BacklogEntry) {
        self.bytes += entry.accounted_bytes();
        self.logged += usize::from(entry.offset.is_some());
        self.q.push_back(entry);
    }

    /// Remove every entry with a log offset, keeping the order of the rest, and return
    /// how many went. For an attach that replaces a connection without its detach: those
    /// entries are still owed, and the new connection's replay reads them from the log
    /// again, so keeping them as well would send them twice.
    pub fn retain_unlogged(&mut self) -> usize {
        let before = self.q.len();
        self.q.retain(|e| e.offset.is_none());
        self.bytes = self.q.iter().map(BacklogEntry::accounted_bytes).sum();
        self.logged = 0;
        before - self.q.len()
    }

    /// Return an ALREADY-ADMITTED delivery to the front, without evicting anything.
    ///
    /// Every caller is re-parking a delivery that was admitted and then could not go
    /// out (its packet-id block was spent, its outbound-id record write failed, its lane
    /// was full). Evicting here would either lose an already-acked message or invert
    /// per-subscriber wire order, so it does not — the total stays exact, and the
    /// overshoot is at most one entry per subscriber because each of those gates is
    /// single-flight.
    pub fn push_front_admitted(&mut self, entry: BacklogEntry) {
        self.bytes += entry.accounted_bytes();
        self.logged += usize::from(entry.offset.is_some());
        self.q.push_front(entry);
    }

    /// Take the oldest entry.
    pub fn pop_front(&mut self) -> Option<BacklogEntry> {
        let entry = self.q.pop_front()?;
        self.bytes -= entry.accounted_bytes();
        self.logged -= usize::from(entry.offset.is_some());
        Some(entry)
    }

    /// Take every entry, leaving the queue empty and its total at zero (the detach
    /// spill).
    pub fn drain_all(&mut self) -> Vec<BacklogEntry> {
        self.bytes = 0;
        self.logged = 0;
        self.q.drain(..).collect()
    }

    /// Entries resident.
    #[must_use]
    pub fn len(&self) -> usize {
        self.q.len()
    }

    /// Whether the backlog is empty (the ordering gate every `QoS` > 0 send consults).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.q.is_empty()
    }

    /// Accounted bytes resident: exactly the sum of [`message_bytes`] over the entries
    /// currently held.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// The oldest entry, for tests that assert FIFO order survived an eviction.
    #[cfg(test)]
    #[must_use]
    pub fn front(&self) -> Option<&BacklogEntry> {
        self.q.front()
    }

    /// The newest entry, for tests that assert FIFO order survived an eviction.
    #[cfg(test)]
    #[must_use]
    pub fn back(&self) -> Option<&BacklogEntry> {
        self.q.back()
    }

    /// The total recomputed from the resident entries — the independent witness the
    /// exactness test compares [`bytes`](Self::bytes) against. Deliberately walks the
    /// queue rather than trusting the counter.
    #[cfg(test)]
    #[must_use]
    pub fn recomputed_bytes(&self) -> usize {
        self.q.iter().map(BacklogEntry::accounted_bytes).sum()
    }

    /// The count of entries with an offset, and the same recounted from the queue.
    #[cfg(test)]
    #[must_use]
    pub fn logged_and_recount(&self) -> (usize, usize) {
        (
            self.logged,
            self.q.iter().filter(|e| e.offset.is_some()).count(),
        )
    }
}

/// The bound a queue of `len` entries and `bytes` accounted bytes passes, if any, in the
/// order the eviction loop checks them.
fn over(limits: &SubscriberLimits, len: usize, bytes: usize) -> Option<BacklogBound> {
    if len > limits.max_backlog_messages {
        Some(BacklogBound::Messages)
    } else if limits.max_backlog_bytes.is_some_and(|c| bytes > c) {
        Some(BacklogBound::Bytes)
    } else {
        None
    }
}

/// A message's accounted size: the per-entry envelope plus every variable-length,
/// publisher-controlled byte the broker holds for it. See the module docs for why this
/// and not the payload alone or the encoded packet.
#[must_use]
pub fn message_bytes(m: &Message) -> usize {
    message_parts_bytes(&m.topic, m.payload.len(), &m.app)
}

/// The same budget before constructing a per-recipient `Message` (#482).
/// Shared admission must use exactly the send path's accounting, including properties.
pub(crate) fn message_parts_bytes(
    topic: &str,
    payload_len: usize,
    app: &mqtt_core::AppProperties,
) -> usize {
    ENTRY_OVERHEAD + topic.len() + payload_len + app.accounted_bytes()
}

/// A queued packet's accounted size, by the same definition — so what the outbound
/// channel adds and what its reader subtracts are the same pure function of the same
/// packet.
///
/// Control packets take the envelope alone: they are small, and they are never shed, so
/// the only thing their size has to do is not lie about the class that IS shed.
#[must_use]
pub fn packet_bytes(p: &Packet) -> usize {
    match p {
        Packet::Publish(p) => {
            ENTRY_OVERHEAD + p.topic.len() + p.payload.len() + p.properties.accounted_bytes()
        }
        _ => ENTRY_OVERHEAD,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        message_bytes, packet_bytes, BacklogBound, BacklogEntry, BacklogQueue, Pushed,
        SubscriberLimits, DEFAULT_MAX_BACKLOG_MESSAGES, ENTRY_OVERHEAD,
    };
    use bytes::Bytes;
    use mqtt_codec::{Packet, QoS};
    use mqtt_core::{AppProperties, Message};

    /// A message whose accounted size is exactly `want` bytes.
    fn sized(topic: &str, want: usize) -> Message {
        let fixed = ENTRY_OVERHEAD + topic.len();
        assert!(
            want >= fixed,
            "asked for a message smaller than its envelope"
        );
        Message::new(
            topic.to_string(),
            Bytes::from(vec![0u8; want - fixed]),
            QoS::AtLeastOnce,
            false,
        )
    }

    fn entry(topic: &str, want: usize) -> BacklogEntry {
        BacklogEntry::new(sized(topic, want), false, None, None)
    }

    fn limits(messages: usize, bytes: Option<usize>) -> SubscriberLimits {
        SubscriberLimits {
            max_backlog_messages: messages,
            max_backlog_bytes: bytes,
            ..SubscriberLimits::default()
        }
    }

    /// Issue #241's acceptance criterion, literally: N messages of KNOWN size must be
    /// evicted at the configured BYTE bound, with the count bound never approached.
    #[test]
    fn the_byte_bound_evicts_before_the_count_bound() {
        let kib = 1024;
        let lim = limits(DEFAULT_MAX_BACKLOG_MESSAGES, Some(8 * kib));
        let mut q = BacklogQueue::default();
        let mut evictions = 0;
        for i in 0..40 {
            for (_, bound) in q.push_back_capped(entry(&format!("t{i}"), kib), &lim) {
                assert_eq!(bound, BacklogBound::Bytes, "the byte bound is what fired");
                evictions += 1;
            }
        }
        assert_eq!(
            q.len(),
            8,
            "the queue rests at the byte bound, not the count"
        );
        assert_eq!(q.bytes(), 8 * kib);
        assert_eq!(evictions, 32, "every push past the 8th evicted exactly one");
        assert!(
            q.len() < lim.max_backlog_messages,
            "the count bound was never approached"
        );
        // Drop-oldest: the survivors are the NEWEST 8, still in FIFO order.
        assert_eq!(q.front().unwrap().message.topic, "t32");
        assert_eq!(q.back().unwrap().message.topic, "t39");
    }

    /// `at_bound` answers whether the next entry, however small, would pass a bound — by
    /// count, or by bytes with the smallest entry's envelope — and never for an empty
    /// queue, which admits anything. The `$share` deal reads it to pass the turn of a
    /// member whose next delivery would evict, be refused or wait in its log
    /// (ADR 0041, 0041-T22).
    #[test]
    fn at_bound_means_the_smallest_next_entry_would_pass_a_bound() {
        let mut q = BacklogQueue::default();
        let by_count = limits(2, None);
        assert!(!q.at_bound(&by_count), "an empty queue admits anything");
        let _ = q.push_back_capped(entry("a", 512), &by_count);
        assert!(!q.at_bound(&by_count), "one of two");
        let _ = q.push_back_capped(entry("b", 512), &by_count);
        assert!(q.at_bound(&by_count), "two of two: a third would evict");

        let by_bytes = limits(DEFAULT_MAX_BACKLOG_MESSAGES, Some(1024 + ENTRY_OVERHEAD));
        let mut q = BacklogQueue::default();
        let _ = q.push_back_capped(entry("a", 1024), &by_bytes);
        assert!(
            !q.at_bound(&by_bytes),
            "room for exactly the smallest entry is room"
        );
        let mut q = BacklogQueue::default();
        let _ = q.push_back_capped(entry("a", 1025), &by_bytes);
        assert!(
            q.at_bound(&by_bytes),
            "one byte short of the smallest entry is no room"
        );
        let solo = limits(DEFAULT_MAX_BACKLOG_MESSAGES, Some(4096));
        let mut q = BacklogQueue::default();
        let _ = q.push_back_capped(entry("big", 8192), &solo);
        assert!(
            q.at_bound(&solo),
            "an entry admitted past the byte bound leaves the queue at it"
        );
    }

    /// The count bound still bites when IT is the tighter one — the byte cap is an
    /// additional dimension, not a replacement.
    #[test]
    fn the_count_bound_still_bites_when_it_is_the_tighter_one() {
        let lim = limits(3, Some(1 << 20));
        let mut q = BacklogQueue::default();
        let mut bounds = Vec::new();
        for i in 0..6 {
            for (_, bound) in q.push_back_capped(entry(&format!("t{i}"), 512), &lim) {
                bounds.push(bound);
            }
        }
        assert_eq!(q.len(), 3);
        assert_eq!(bounds, vec![BacklogBound::Messages; 3]);
        assert_eq!(q.front().unwrap().message.topic, "t3");
        assert_eq!(q.bytes(), q.recomputed_bytes());
    }

    /// The load-bearing invariant: the running total equals a recomputed sum after
    /// EVERY mutation. A counter that drifts fires the cap at the wrong time and makes
    /// the operator's arithmetic wrong, which is worse than no counter — so this walks
    /// every mutation path the queue has.
    #[test]
    fn the_byte_counter_equals_a_recomputed_sum_after_every_mutation() {
        let lim = limits(4, Some(4096));
        let mut q = BacklogQueue::default();
        let check = |q: &BacklogQueue, step: &str| {
            assert_eq!(
                q.bytes(),
                q.recomputed_bytes(),
                "counter drifted after {step}"
            );
        };

        // push_back of three different sizes.
        q.push_back_capped(entry("a", 300), &lim);
        check(&q, "push a/300");
        q.push_back_capped(entry("bb", 700), &lim);
        check(&q, "push bb/700");
        q.push_back_capped(entry("ccc", 1500), &lim);
        check(&q, "push ccc/1500");

        // A re-parked already-admitted delivery (the deferred-send paths).
        q.push_front_admitted(entry("front", 400));
        check(&q, "push_front_admitted front/400");

        // A drain step (the ack-driven send).
        assert_eq!(q.pop_front().unwrap().message.topic, "front");
        check(&q, "pop_front");

        // A push that must evict several entries to satisfy the byte bound.
        let evicted = q.push_back_capped(entry("big", 3000), &lim);
        check(&q, "push big/3000");
        assert!(
            evicted.len() >= 2,
            "the byte bound evicts as many as it needs: {}",
            evicted.len()
        );
        assert!(evicted.iter().all(|(_, b)| *b == BacklogBound::Bytes));

        // A push that trips the COUNT bound instead.
        for i in 0..6 {
            q.push_back_capped(entry(&format!("z{i}"), 300), &lim);
            check(&q, "count-bound push");
        }
        assert_eq!(q.len(), 4);

        // The detach spill.
        let all = q.drain_all();
        assert!(!all.is_empty());
        check(&q, "drain_all");
        assert_eq!(q.bytes(), 0, "an emptied queue holds zero bytes");
        assert!(q.is_empty());

        // And it starts counting again from zero after the spill.
        q.push_back_capped(entry("after", 900), &lim);
        check(&q, "push after the spill");
        assert_eq!(q.bytes(), 900);
    }

    /// Forward progress: a message larger than the whole byte cap must be DELIVERED,
    /// not dropped forever. The just-pushed entry is never evicted.
    #[test]
    fn an_entry_larger_than_the_whole_byte_cap_is_kept_so_delivery_progresses() {
        let lim = limits(DEFAULT_MAX_BACKLOG_MESSAGES, Some(4096));
        let mut q = BacklogQueue::default();
        let evicted = q.push_back_capped(entry("huge", 64 * 1024), &lim);
        assert!(evicted.is_empty(), "nothing to evict, and not itself");
        assert_eq!(q.len(), 1);
        assert_eq!(q.bytes(), 64 * 1024);

        // The next push evicts the oversized entry and keeps itself, by the same rule.
        let evicted = q.push_back_capped(entry("next", 64 * 1024), &lim);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].0.message.topic, "huge");
        assert_eq!(q.len(), 1);
        assert_eq!(q.back().unwrap().message.topic, "next");
        assert_eq!(q.bytes(), q.recomputed_bytes());
    }

    /// The no-silent-change contract, asserted rather than assumed: unset limits are
    /// today's hard-coded count with the byte dimension OFF.
    #[test]
    fn the_default_limits_are_todays_hard_coded_bound() {
        let d = SubscriberLimits::default();
        assert_eq!(d.max_backlog_messages, 10_000, "the former MAX_BACKLOG");
        assert_eq!(
            d.max_backlog_bytes, None,
            "a byte cap defaults to OFF: any finite default would start shedding \
             already-acked messages in a deployment that changed no configuration"
        );
        assert_eq!(d.max_outbound_bytes, None);
        assert_eq!(d.max_inflight_messages, None);

        // And with the defaults, no number of pushes of any size evicts before the
        // 10 001st — the byte dimension is genuinely inert.
        let mut q = BacklogQueue::default();
        for i in 0..DEFAULT_MAX_BACKLOG_MESSAGES {
            assert!(
                q.push_back_capped(entry(&format!("t{i}"), 4096), &d)
                    .is_empty(),
                "eviction at push {i} — an unset byte cap changed behaviour"
            );
        }
        let evicted = q.push_back_capped(entry("overflow", 4096), &d);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].1, BacklogBound::Messages);
    }

    /// The documented size definition, pinned to the code: the env table's arithmetic
    /// is only trustworthy if this is what the counter counts.
    #[test]
    fn message_bytes_counts_topic_payload_and_forwarded_properties() {
        let mut m = Message::new(
            "a/b/c".to_string(), // 5
            Bytes::from(vec![7u8; 100]),
            QoS::AtLeastOnce,
            false,
        );
        m.app = AppProperties {
            payload_format: Some(1),                       // 1
            content_type: Some("application/json".into()), // 16
            response_topic: None,
            correlation_data: None,
            user_properties: vec![
                ("k1".to_string(), "value-one".to_string()), // 2 + 9
                ("k2".to_string(), "v2".to_string()),        // 2 + 2
            ],
            origin: None,
        };
        let props = 1 + 16 + (2 + 9) + (2 + 2);
        assert_eq!(message_bytes(&m), ENTRY_OVERHEAD + 5 + 100 + props);
        // The evasion this definition exists to close: a payload-only count would
        // ignore every one of those publisher-controlled bytes.
        assert_ne!(
            message_bytes(&m),
            ENTRY_OVERHEAD + 5 + 100,
            "property bytes must be counted"
        );
    }

    /// The channel counter's size function is the same definition, and a control packet
    /// costs the envelope alone.
    #[test]
    fn packet_bytes_matches_message_bytes_for_a_publish() {
        use mqtt_codec::packet::{Ack, Publish};
        let m = sized("t/1", 2048);
        let pkt = Packet::Publish(Publish {
            dup: false,
            qos: m.qos,
            retain: false,
            topic: m.topic.clone(),
            pkid: Some(1),
            properties: mqtt_codec::Properties::new(),
            payload: m.payload.clone(),
        });
        assert_eq!(packet_bytes(&pkt), message_bytes(&m));
        assert_eq!(
            packet_bytes(&Packet::PubAck(Ack::new(1))),
            ENTRY_OVERHEAD,
            "a control packet costs the envelope alone"
        );

        // …AND with every forwardable application property set, which is the case the
        // identity above could not observe: built with `Properties::new()`, it was blind to
        // any per-property disagreement. It found one — `AppProperties` counted a
        // payload-format indicator as 1 byte while `Properties` counted it as 0, so the two
        // "one shared definition" functions differed by exactly 1 for every message carrying
        // that property, which `hub.rs` sets on forwarded publishes.
        let app = mqtt_core::AppProperties {
            payload_format: Some(1),
            content_type: Some("application/json".into()),
            response_topic: Some("reply/here".into()),
            correlation_data: Some(bytes::Bytes::from_static(b"corr-id")),
            user_properties: vec![("tenant".into(), "acme".into())],
            // Not a property and never on a client's wire: no bytes in either definition.
            origin: None,
        };
        // Note there is no `..default()`: every field of `AppProperties` is set above, so
        // this identity covers EVERY forwardable property. If a field is added later this
        // stops compiling, which is the right failure — a new property that only one of the
        // two byte definitions counts is exactly the divergence this test now exists for.
        let m2 = Message {
            app: app.clone(),
            ..sized("t/2", 512)
        };
        // Built by the broker's OWN constructor, so the identity is asserted against the
        // packet that actually goes on the wire rather than a hand-assembled lookalike.
        let pkt2 = crate::hub::publish_packet(
            &m2.topic,
            m2.payload.clone(),
            m2.qos,
            Some(2),
            false,
            false,
            None,
            &app,
            &[],
        );
        assert_eq!(
            packet_bytes(&pkt2),
            message_bytes(&m2),
            "the RAM definition and the wire definition must agree on EVERY forwardable \
             property, or a cap sized from one fires at the wrong size on the other"
        );
    }

    /// An entry the session's log holds, at `offset`.
    fn logged(topic: &str, want: usize, offset: u64) -> BacklogEntry {
        BacklogEntry::new(sized(topic, want), false, None, Some(offset))
    }

    fn topics(q: &mut BacklogQueue) -> Vec<String> {
        let mut out = Vec::new();
        while let Some(e) = q.pop_front() {
            out.push(e.message.topic);
        }
        out
    }

    fn assert_exact(q: &BacklogQueue) {
        assert_eq!(q.bytes(), q.recomputed_bytes(), "the byte total drifted");
        let (logged, recount) = q.logged_and_recount();
        assert_eq!(logged, recount, "the logged count drifted");
    }

    /// 0041-T19: a durable session's backlog never evicts what its log holds. At the
    /// count bound neither a new entry without an offset nor one with an offset makes
    /// room by evicting one; both are refused, and nothing moves.
    #[test]
    fn an_entry_the_log_holds_is_never_evicted() {
        let lim = limits(3, None);
        let mut q = BacklogQueue::default();
        for o in 1..=3 {
            assert!(matches!(
                q.push_back_keeping_logged(logged(&format!("l{o}"), 300, o), &lim),
                Pushed::Admitted(ref e) if e.is_empty()
            ));
        }
        match q.push_back_keeping_logged(entry("live", 300), &lim) {
            Pushed::Refused(e, bound) => {
                assert_eq!(e.message.topic, "live");
                assert_eq!(bound, BacklogBound::Messages);
            }
            Pushed::Admitted(_) => panic!("an entry without an offset evicted a logged one"),
        }
        assert!(matches!(
            q.push_back_keeping_logged(logged("l4", 300, 4), &lim),
            Pushed::Refused(_, BacklogBound::Messages)
        ));
        assert_eq!(q.len(), 3);
        assert_exact(&q);
        assert_eq!(topics(&mut q), ["l1", "l2", "l3"]);
    }

    /// An entry without an offset still makes room, but only from entries without one,
    /// and all or nothing: room that would reach a logged entry is not made at all.
    #[test]
    fn an_entry_without_an_offset_makes_room_only_from_entries_without_one() {
        let lim = limits(3, None);
        let mut q = BacklogQueue::default();
        q.push_back_keeping_logged(entry("a", 300), &lim);
        q.push_back_keeping_logged(logged("b", 300, 1), &lim);
        q.push_back_keeping_logged(entry("c", 300), &lim);
        let evicted = q.push_back_keeping_logged(entry("d", 300), &lim).evicted();
        assert_eq!(
            evicted
                .iter()
                .map(|(e, _)| e.message.topic.as_str())
                .collect::<Vec<_>>(),
            ["a"]
        );
        assert!(matches!(
            q.push_back_keeping_logged(entry("e", 300), &lim),
            Pushed::Refused(..)
        ));
        assert_exact(&q);
        assert_eq!(topics(&mut q), ["b", "c", "d"]);

        // The byte bound: two fronts without an offset go together; when the room needed
        // reaches a logged entry, neither goes.
        let lim = limits(DEFAULT_MAX_BACKLOG_MESSAGES, Some(1200));
        let mut q = BacklogQueue::default();
        q.push_back_keeping_logged(entry("x", 300), &lim);
        q.push_back_keeping_logged(entry("y", 300), &lim);
        q.push_back_keeping_logged(logged("z", 300, 1), &lim);
        let evicted = q.push_back_keeping_logged(entry("w", 900), &lim).evicted();
        assert_eq!(evicted.len(), 2, "x and y make room together");
        assert!(evicted.iter().all(|(_, b)| *b == BacklogBound::Bytes));
        assert_exact(&q);
        assert!(matches!(
            q.push_back_keeping_logged(entry("v", 300), &lim),
            Pushed::Refused(_, BacklogBound::Bytes)
        ));
        assert_exact(&q);
        assert_eq!(topics(&mut q), ["z", "w"]);
    }

    /// The forward-progress rule: a queue full of entries without an offset still admits
    /// one logged entry past the bound, so a read-back always moves. Only one.
    #[test]
    fn a_backlog_of_only_unlogged_entries_admits_one_logged_entry_past_the_bound() {
        let lim = limits(2, None);
        let mut q = BacklogQueue::default();
        q.push_back_keeping_logged(entry("a", 300), &lim);
        q.push_back_keeping_logged(entry("b", 300), &lim);
        assert!(matches!(
            q.push_back_keeping_logged(logged("one", 300, 1), &lim),
            Pushed::Admitted(ref e) if e.is_empty()
        ));
        assert_eq!(q.len(), 3, "admitted past the bound, nothing evicted");
        assert!(matches!(
            q.push_back_keeping_logged(logged("two", 300, 2), &lim),
            Pushed::Refused(..)
        ));
        let evicted = q.push_back_keeping_logged(entry("c", 300), &lim).evicted();
        assert_eq!(evicted.len(), 2, "a and b make room");
        assert_exact(&q);
        assert_eq!(topics(&mut q), ["one", "c"]);
    }

    /// An empty backlog admits a logged entry whatever its size: otherwise every page
    /// of a read-back would refuse its first entry and be read again forever.
    #[test]
    fn an_empty_backlog_admits_an_entry_with_an_offset_whatever_its_size() {
        let lim = limits(DEFAULT_MAX_BACKLOG_MESSAGES, Some(4 * 1024));
        let mut q = BacklogQueue::default();
        assert!(matches!(
            q.push_back_keeping_logged(logged("huge", 64 * 1024, 7), &lim),
            Pushed::Admitted(ref e) if e.is_empty()
        ));
        assert_eq!(q.len(), 1);
        assert_exact(&q);
    }

    /// The other rule is unchanged: `push_back_capped`, for a session with nothing to
    /// read back from, still drops its oldest, offsets and all.
    #[test]
    fn with_nothing_to_read_back_from_the_queue_still_drops_its_oldest() {
        let lim = limits(2, None);
        let mut q = BacklogQueue::default();
        q.push_back_capped(logged("a", 300, 1), &lim);
        q.push_back_capped(logged("b", 300, 2), &lim);
        let evicted = q.push_back_capped(logged("c", 300, 3), &lim);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].0.offset, Some(1));
        assert_exact(&q);
    }

    /// The logged count is exact after every mutator.
    #[test]
    fn logged_count_stays_exact_across_every_mutator() {
        let lim = limits(4, None);
        let mut q = BacklogQueue::default();
        q.push_back_keeping_logged(logged("a", 300, 1), &lim);
        q.push_back_keeping_logged(entry("b", 300), &lim);
        q.push_back_capped(logged("c", 300, 2), &lim);
        assert_exact(&q);
        q.push_front_admitted(logged("front", 300, 9));
        assert_exact(&q);
        let _ = q.pop_front();
        assert_exact(&q);
        assert_eq!(q.retain_unlogged(), 2, "a and c have offsets");
        assert_exact(&q);
        assert_eq!(q.len(), 1);
        q.push_back_keeping_logged(logged("d", 300, 3), &lim);
        assert_exact(&q);
        let _ = q.drain_all();
        assert_exact(&q);
        assert_eq!(q.logged_and_recount(), (0, 0));
    }
}
