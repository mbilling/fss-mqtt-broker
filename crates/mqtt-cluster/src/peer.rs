//! Inter-node ("peer") wire protocol.
//!
//! This is deliberately **separate** from the MQTT client protocol: it carries
//! node-to-node control and data — a `Hello` handshake, subscription interest
//! announcements, and forwarded publishes. Messages are length-prefixed
//! (`u32` big-endian) `postcard` frames (ADR 0052) — except the two ADR 0038
//! **frozen** bootstrap frames ([`PeerMessage::Hello`] and
//! [`PeerMessage::ProxyHello`]), which keep their original pinned byte layout
//! via the hand-rolled [`frozen`] codec: they are read before any protocol
//! version is negotiated, so their bytes can never change.
//!
//! Loop prevention is a protocol invariant enforced by the hub, not the codec: a
//! [`PeerMessage::Publish`] received from a peer is delivered to *local*
//! subscribers only and never re-forwarded (the cluster is a full mesh, so one
//! hop always suffices).

use bytes::{Buf, BytesMut};
use serde::{Deserialize, Serialize};

/// Maximum size of a single peer frame body, to bound memory from a bad peer.
///
/// Public because it bounds what a CLIENT may be allowed to publish: a packet
/// larger than this is accepted by the broker and then cannot be forwarded, so
/// `mqtt-config` refuses that combination on a clustered node (issue #513). The
/// two constants are checked equal by a test in `mqttd`, which is the only crate
/// that can see both.
pub const MAX_FRAME: usize = 16 * 1024 * 1024;

/// The oldest peer-bus protocol version this build can speak (ADR 0038).
///
/// **Release rule (ADR 0039)**: raising this is a MAJOR-release act — it is frozen
/// for the lifetime of a major, so every minor of a major negotiates with every
/// other. A new major sets it to the **gateway minor's** proto (the designated last
/// minor of the previous major, where known upgrade issues are fixed first); that is
/// what makes "upgrade to the gateway before rolling to the next major" fail closed
/// at `Hello` instead of being release-notes prose.
/// Pre-release history: proto 2 (ADR 0042 T7) tagged `ReplicaEntryWire` and
/// `ReplOp::Append` with the writing `(epoch, seq)`; proto 5 (ADR 0043)
/// reshaped [`ReplicaReadReply`](PeerMessage::ReplicaReadReply) with the
/// replica's completeness verdict and added the catch-up frames — incompatible
/// reshapes of the replication frames, so the floor rose with the ceiling both
/// times; proto 6 (ADR 0052) moved the frame body codec from bincode to
/// postcard — every frame's bytes changed except the frozen `Hello` /
/// `ProxyHello`, which keep their ADR 0038 T4 pinned layout so any two builds
/// still discover disagreement politely. Those in-place reshapes were legal
/// exactly because no release existed yet; that motion closed at the v1.0.0
/// tag. This floor is now frozen for the 1.x major's lifetime — raising it is
/// the MAJOR-release act described above, and additive changes ship as new
/// frames under a raised [`PROTO_MAX`] with per-link gating.
///
/// Proto 7 (0041-T12, issue #238) is the first bump that took the **additive**
/// route instead: it stays at this floor. See [`PROTO_MAX`].
pub const PROTO_MIN: u32 = 6;
/// The newest peer-bus protocol version this build can speak (ADR 0038). A link's
/// negotiated version is `min(proto_max_a, proto_max_b)`.
///
/// **Release rule (ADR 0039)**: minors may bump this **additively** — new frames or
/// fields ship under the new proto while every proto back to [`PROTO_MIN`] is still
/// spoken in full. A bump that stops speaking an old proto is really a `PROTO_MIN`
/// raise: a MAJOR release.
///
/// Pre-release history: proto 7 (0041-T12, issue #238) is the project's FIRST purely
/// ADDITIVE bump — [`PublishVerdict`](PeerMessage::PublishVerdict) and
/// [`SharedDeliverAcked`](PeerMessage::SharedDeliverAcked) appear under a raised
/// ceiling with **per-link** gating, and [`PROTO_MIN`] stays at 6 so every proto-6
/// peer is still spoken to in full. The earlier pre-release bumps (2, 5, 6) reshaped
/// frames in place and raised the floor with the ceiling. That motion is no longer
/// available here: ADR 0058 clause 2 promises a rolling upgrade holds in BOTH
/// directions of the roll, with `cluster_upgrade.rs` as its named oracle, and a floor
/// raise fails every baseline↔HEAD link closed at `Hello` for the whole mixed window
/// — splitting the mesh precisely while acked cross-node forwards are outstanding,
/// and repairable only by bumping `BASELINE_REF` past the reshape, which retires the
/// guard that was supposed to catch it. The additive route needs no `BASELINE_REF`
/// bump and is what a MINOR may do post-1.0 as well.
///
/// Proto 8 (ADR 0073) is the degenerate additive case: **no new frames at all** —
/// the version itself is the capability marker. A node speaking 8 computes durable
/// ownership over ALL admitted members once every member's link negotiated ≥ 8;
/// any proto-7 member in the mesh (a rolled-back binary) reads as not-capable and
/// the whole cluster holds ADR 0049's voter-bounded domain — one ownership rule in
/// force at a time, degrading toward the conservative one.
///
/// Proto 9 (ADR 0080) is another capability marker with no new frames: a build
/// speaking 9 can decode the lease group's replication-factor commands
/// (`LeaseRequest::SetReplicas` and the live-change pair). They ride existing
/// `RaftRpc` payloads, which an older build would fail to apply, so they are
/// proposed only once every member's link negotiated ≥ 9.
///
/// Proto 10 (#758) is additive again: [`ReplicaReadFrom`](PeerMessage::ReplicaReadFrom)
/// and [`ReplicaReadChunk`](PeerMessage::ReplicaReadChunk) page a recovery read, chosen
/// per LINK. A key whose log exceeded [`MAX_FRAME`] could not be read at all through the
/// one-frame [`ReplicaReadReply`](PeerMessage::ReplicaReadReply), so a new owner could
/// never recover it. A proto-9 link keeps the one-frame read.
///
/// Proto 11 (#738) is additive: [`ForwardVerdict::Reached`] says a forward was stored
/// AND matched a subscriber on the receiver, which lets the origin release a held
/// ack during a takeover window without waiting for the window to close. A proto-10
/// link is answered [`ForwardVerdict::Stored`], exactly as before.
///
/// Proto 12 (#784) is additive: [`PublishAckedTagged`](PeerMessage::PublishAckedTagged)
/// is [`PublishAcked`](PeerMessage::PublishAcked) plus the publish's id on its origin
/// node and whether the forward is a takeover RE-ROUTE. The receiver records the id
/// with each queued copy, and a re-route skips a session that already holds it — so a
/// publish stored on a node that then died is not stored a second time when its
/// session moves. A proto-11 link keeps the untagged frame: a re-route over it can
/// still duplicate (legal at `QoS` 1), never lose.
///
/// Proto 13 (ADR 0083, the rule engine's message events) is additive: two frames.
/// [`MessageEvents`](PeerMessage::MessageEvents) tells a peer whether the sender's
/// rules select a message event, and [`OriginPublish`](PeerMessage::OriginPublish) is
/// any of the five publish-carrying frames plus who published the message
/// ([`WireOrigin`]). A node sends the second only to a peer that asked with the first,
/// so a cluster without such rules puts neither on the wire and its frames are byte
/// for byte proto 12's. A proto-12 link is sent neither: a node behind one reports the
/// messages forwarded to it with an unknown publisher.
///
/// Proto 14 (ADR 0085, rule state in `eventual` namespaces) is additive: four frames.
/// [`StateKeys`](PeerMessage::StateKeys) carries keys' whole states,
/// [`StateDigest`](PeerMessage::StateDigest) a summary of a namespace to compare,
/// [`StateWant`](PeerMessage::StateWant) which parts of it differ, and
/// [`StateExpiry`](PeerMessage::StateExpiry) whether the sender raises the expiry
/// event and how far it has got. A node sends them only for the namespaces its rules
/// file declares `eventual` (the fourth only while its rules select the event), so a
/// cluster without one puts none on the wire and its frames are byte for byte proto
/// 13's. A proto-13 link is sent none: the node behind it holds no such state.
///
/// Proto 15 (issue #1219) is a capability marker with no new frames, as 8 and 9
/// are: a link that negotiated 15 is to a build that re-selects on
/// [`REFUSAL_SHARED_LANE_FULL`]. The code rides [`ForwardVerdict::Refused`], which
/// every proto ≥ 7 build decodes, but a build that does not know it withholds on it,
/// and the last release that does not, v1.3.0, speaks 14 — the ceiling until this
/// bump — so nothing but a new number tells the two apart.
///
/// Proto 16 (stress seed 6; ADR 0043 amendment) is additive: one frame,
/// [`IncompleteInterest`](PeerMessage::IncompleteInterest), which a node sends in place
/// of [`Interest`](PeerMessage::Interest) only while its own snapshot is incomplete,
/// so a healthy cluster's frames are byte for byte proto 15's. A link below 16 is sent
/// `Interest`, as before, and the receiver reads that as complete — which every older
/// build meant by it.
///
/// Proto 17 ([`PROTO_AGREED_SETS`], ADR 0094) is defined and not offered: its frames
/// are appended and decode, and this constant stays at 16 until the gate of that
/// record raises it, so no link negotiates 17 and none carries them.
pub const PROTO_MAX: u32 = 16;

/// The peer-bus proto at which a build computes durable ownership over all admitted
/// members (ADR 0073). Purely a capability marker — see [`PROTO_MAX`].
pub const PROTO_OWNERSHIP_DOMAIN: u32 = 8;

/// The peer-bus proto at which a build decodes the lease group's
/// replication-factor commands (ADR 0080). Purely a capability marker — see
/// [`PROTO_MAX`].
pub const PROTO_REPLICATION_FACTOR: u32 = 9;

/// The peer-bus proto at which a link carries paged recovery reads (#758).
pub const PROTO_REPLICA_READ_PAGED: u32 = 10;

/// The peer-bus proto at which a link may answer a forward with
/// [`ForwardVerdict::Reached`] (#738).
pub const PROTO_FORWARD_REACHED: u32 = 11;

/// The peer-bus proto at which a link carries
/// [`PublishAckedTagged`](PeerMessage::PublishAckedTagged) (#784).
pub const PROTO_PUBLISH_ORIGIN: u32 = 12;

/// The peer-bus proto at which a link carries
/// [`MessageEvents`](PeerMessage::MessageEvents) and
/// [`OriginPublish`](PeerMessage::OriginPublish) (ADR 0083).
pub const PROTO_MESSAGE_ORIGIN: u32 = 13;

/// The peer-bus proto from which a link's far end reads
/// [`REFUSAL_SHARED_MEMBER_GONE`] (ADR 0087). No frame and no bump: the code rides
/// [`ForwardVerdict::Refused`], whose `code` every proto ≥ 7 build decodes, and one
/// that does not know a code WITHHOLDS on it. The last release that does not know
/// this one, v1.1.0, speaks 12 — so a link that negotiated 13 or more is to a build
/// that re-selects on it, and a link below is answered with the refusal an older
/// origin already re-selects on (brownout's code: "nothing was stored here").
pub const PROTO_SHARED_MEMBER_GONE: u32 = 13;

/// The [`ForwardVerdict::Refused`] code a node answers a
/// [`SharedDeliverAcked`](PeerMessage::SharedDeliverAcked) with when the named
/// member is not on it any more — not connected, and no session of that name to
/// queue for (ADR 0087): nothing was stored, and the origin places the delivery
/// with another member of the group. Never said to a publisher. Sent only on a
/// link at [`PROTO_SHARED_MEMBER_GONE`] or above.
pub const REFUSAL_SHARED_MEMBER_GONE: u16 = 3;

/// The peer-bus proto from which a link's far end reads
/// [`REFUSAL_SHARED_LANE_FULL`] (issue #1219). No frame: the code rides
/// [`ForwardVerdict::Refused`]. Purely a capability marker — see [`PROTO_MAX`].
/// Below it a delivery to a member whose append lane is full is answered as it
/// always was: rejected, counted on the member's node, [`ForwardVerdict::Failed`].
pub const PROTO_SHARED_LANE_FULL: u32 = 15;

/// The [`ForwardVerdict::Refused`] code a node answers a
/// [`SharedDeliverAcked`](PeerMessage::SharedDeliverAcked) with when the named
/// member's append lane is full (issue #1219): nothing was stored or sent here for
/// this delivery, the member is still in its group, and the origin places the
/// delivery with another member. Never said to a publisher. Sent only on a link at
/// [`PROTO_SHARED_LANE_FULL`] or above.
pub const REFUSAL_SHARED_LANE_FULL: u16 = 4;

/// The peer-bus proto at which a link carries
/// [`IncompleteInterest`](PeerMessage::IncompleteInterest) (stress seed 6): a snapshot
/// its sender knows leaves out durable sessions it could not read. Below it the sender
/// sends the same filters as [`Interest`](PeerMessage::Interest), which the receiver
/// reads as complete.
pub const PROTO_INCOMPLETE_INTEREST: u32 = 16;

/// The peer-bus proto at which a link carries the frames of agreed replica sets
/// (ADR 0094): [`ReplicaReadVouched`](PeerMessage::ReplicaReadVouched) and
/// [`ReplicaGroupKeys`](PeerMessage::ReplicaGroupKeys), each with its reply.
/// It is one above [`PROTO_MAX`]: no build offers it yet, so no link negotiates it and
/// the frames are sent nowhere. The gate of ADR 0094 D7 raises `PROTO_MAX` to it.
pub const PROTO_AGREED_SETS: u32 = 17;

/// The peer-bus proto from which a node knows the floors of the retained keyspace (the
/// `f/` keys of ADR 0037 §4). It names no frame. A node below it starts a topic it let go
/// of at offset 1, under the marks that a floor leaves on the topic's copies.
pub const PROTO_RETAINED_FLOORS: u32 = 16;

/// In the `qos` of a [`RetainedWireEntry`] that is a clear: its sender has held it since a
/// member ran a release from before [`PROTO_RETAINED_FLOORS`], and does not keep it. That
/// member may have started the topic over, at offsets below the clear's. Older releases do
/// not look at the field of a clear.
pub const CLEAR_NOT_KEPT: u8 = 1;

/// The peer-bus proto at which a link carries rule state:
/// [`StateKeys`](PeerMessage::StateKeys), [`StateDigest`](PeerMessage::StateDigest),
/// [`StateWant`](PeerMessage::StateWant) and
/// [`StateExpiry`](PeerMessage::StateExpiry) (ADR 0085).
pub const PROTO_RULE_STATE: u32 = 14;

/// The parts a namespace of rule state is summarised in
/// ([`StateDigest`](PeerMessage::StateDigest)): a key's part is the top bits of a
/// fixed hash of the key, so every node puts a key in the same one.
pub const STATE_PARTS: usize = 1024;

/// Negotiate a link's protocol version from both sides' announced ranges
/// (ADR 0038): the newest version both can speak, or `None` when the ranges are
/// disjoint — the link must then be rejected (fail closed) rather than half-joined.
#[must_use]
pub fn negotiate_proto(local: (u32, u32), remote: (u32, u32)) -> Option<u32> {
    let candidate = local.1.min(remote.1);
    (candidate >= local.0 && candidate >= remote.0).then_some(candidate)
}

/// One shared-subscription group in a membership snapshot (ADR 0015 §2 wire shape,
/// named per ADR 0038 T4).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedGroupWire {
    /// The share name (the `<name>` in `$share/<name>/<filter>`).
    pub group: String,
    /// The underlying topic filter.
    pub filter: String,
    /// The group's members on the sending node.
    pub members: Vec<SharedMemberWire>,
}

/// One member of a [`SharedGroupWire`]. The per-member liveness lets a peer's
/// selector skip a member that is offline on its home node (ADR 0015 T8).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedMemberWire {
    /// The member's client id.
    pub client: String,
    /// The granted subscription `QoS` as its 2-bit wire value.
    pub qos: u8,
    /// Whether the member is currently online on the sending node.
    pub online: bool,
}

/// The forwardable MQTT 5 application properties carried cross-node (ADR 0030): the
/// publisher's User Properties plus the other message-level properties, so a peer re-emits
/// them to its subscribers exactly as the origin node would (MQTT-3.3.2-17). Mirrors
/// `mqtt_core::AppProperties` in a wire-friendly form (`Vec<u8>` correlation data).
///
/// One struct serves the peer frames and the durable/persistent retained record
/// codecs alike (ADR 0038 T3): it lives in `mqtt_storage` and is re-exported here
/// under the wire name, so the stored and transmitted shapes cannot drift apart.
pub use mqtt_storage::app_props::AppProps as WireAppProps;

/// One retained-snapshot entry (ADR 0037 P5 wire shape, named per ADR 0038 T4): a
/// retained value — or, with an empty payload, a committed clear (tombstone) — with
/// its `(epoch, offset)` convergence token and the publisher's application
/// properties (ADR 0038 T3).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetainedWireEntry {
    /// The retained topic.
    pub topic: String,
    /// The retained payload; empty = committed clear (tombstone).
    pub payload: Vec<u8>,
    /// The publish `QoS` as its 2-bit wire value. A clear has none, and carries
    /// [`CLEAR_NOT_KEPT`] or `0` here.
    pub qos: u8,
    /// The lease epoch the value committed under (token high half); `0` with
    /// `offset 0` marks an uncommitted (durable-off) value.
    pub epoch: u64,
    /// The committed log offset (token low half).
    pub offset: u64,
    /// The publisher's forwardable MQTT 5 application properties.
    pub props: WireAppProps,
    /// Absolute expiry deadline (Unix epoch seconds; issue #227). `None` = never.
    pub expires_at: Option<u64>,
}

/// One stored log entry in a [`ReplicaReadReply`](PeerMessage::ReplicaReadReply)
/// (named per ADR 0038 T4). The wire keeps its own shape rather than reusing the
/// storage crate's `LogEntry`, so that type need not be serde-wire-encodable.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaEntryWire {
    /// The entry's offset in the key's log.
    pub offset: u64,
    /// The leadership epoch the entry was delivered under (ADR 0042 T7; proto 2).
    pub epoch: u64,
    /// The leader's per-key write-attempt counter at delivery (ADR 0042 T7;
    /// proto 2). Together with `epoch` this orders every version of an offset,
    /// so the recovery merge resolves conflicts instead of trusting read order.
    pub seq: u64,
    /// The stored record bytes, opaque to the wire.
    pub record: Vec<u8>,
}

/// When a frame was put on a link's lane: local to this process, never on the wire
/// (`#[serde(skip)]`), for the `replicate_queue` / `ack_queue` stages (#662). A
/// decoded frame carries none. Every stamp equals every other, so frame equality
/// (tests, codec round trips) ignores it.
#[derive(Debug, Clone, Copy, Default)]
pub struct Queued(Option<std::time::Instant>);

/// About one frame in this many is stamped (the first on each thread always is).
/// These are two more histogram records per replicated message on the hottest
/// path, and a mean needs a sample, not a census.
const QUEUED_SAMPLE_EVERY: u32 = 16;

impl Queued {
    /// Stamped now.
    #[must_use]
    pub fn now() -> Self {
        Self(Some(std::time::Instant::now()))
    }

    /// Stamped now for about one frame in [`QUEUED_SAMPLE_EVERY`], drawn at
    /// random; the first call on each thread always is. Random rather than every
    /// Nth: an append's fan-out queues one `Replicate` per follower back to back,
    /// usually on one worker thread, so a fixed stride could keep landing on the
    /// same follower's link and describe only that one.
    #[must_use]
    pub fn sampled() -> Self {
        thread_local! {
            // xorshift32 state; 0 until this thread's first call seeds it.
            static DRAW: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
        }
        let stamp = DRAW.with(|draw| {
            let mut x = draw.get();
            if x == 0 {
                draw.set(queued_seed());
                return true;
            }
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            draw.set(x);
            x.is_multiple_of(QUEUED_SAMPLE_EVERY)
        });
        if stamp {
            Self::now()
        } else {
            Self(None)
        }
    }

    /// When it was stamped; `None` for an unstamped (or decoded) frame.
    #[must_use]
    pub fn stamped_at(&self) -> Option<std::time::Instant> {
        self.0
    }
}

/// A distinct, well-spread, nonzero xorshift seed per thread: a Weyl step on a
/// shared counter through murmur3's 32-bit finalizer (a bijection, so threads
/// never share a sequence).
fn queued_seed() -> u32 {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0x9E37_79B9);
    let mut s = NEXT.fetch_add(0x9E37_79B9, std::sync::atomic::Ordering::Relaxed);
    s ^= s >> 16;
    s = s.wrapping_mul(0x85EB_CA6B);
    s ^= s >> 13;
    s = s.wrapping_mul(0xC2B2_AE35);
    s ^= s >> 16;
    s.max(1) // 0 is xorshift's fixed point
}

impl PartialEq for Queued {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for Queued {}

/// Who published a forwarded message, for the receiver's message-event rules (ADR
/// 0083; proto 13): `mqtt_core::Origin` on the wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireOrigin {
    /// The message id (EMQX's `id`), unique per publish.
    pub id: u128,
    /// The publisher's client id; for a rule's republish, the rule's id.
    pub clientid: String,
    /// The publisher's CONNECT username, when it sent one.
    pub username: Option<String>,
    /// The publisher's address, when its listener knew it.
    pub peer: Option<std::net::SocketAddr>,
    /// When the origin node received the publish, milliseconds since the Unix epoch.
    pub received_at_ms: i64,
    /// Whether a rule republished it (`clientid` is then that rule's id).
    pub republished: bool,
    /// How many republishes it is from the message that started its chain.
    pub republish_depth: u32,
}

/// Which publish-carrying frame an [`OriginPublish`](PeerMessage::OriginPublish)
/// stands for, with the fields that frame has beyond the message itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForwardShape {
    /// A [`Publish`](PeerMessage::Publish).
    Publish {
        /// Its `retain`.
        retain: bool,
    },
    /// A [`PublishAcked`](PeerMessage::PublishAcked).
    PublishAcked {
        /// Its `seq`.
        seq: u64,
        /// Its `retain`.
        retain: bool,
    },
    /// A [`PublishAckedTagged`](PeerMessage::PublishAckedTagged).
    PublishAckedTagged {
        /// Its `seq`.
        seq: u64,
        /// Its `origin` (the publish's id on the sending node).
        origin: u64,
        /// Its `replay`.
        replay: bool,
        /// Its `retain`.
        retain: bool,
    },
    /// A [`SharedDeliver`](PeerMessage::SharedDeliver).
    SharedDeliver {
        /// Its `client`.
        client: String,
    },
    /// A [`SharedDeliverAcked`](PeerMessage::SharedDeliverAcked).
    SharedDeliverAcked {
        /// Its `seq`.
        seq: u64,
        /// Its `client`.
        client: String,
    },
}

/// The body of an [`OriginPublish`](PeerMessage::OriginPublish): a publish-carrying
/// frame's fields, and who published the message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OriginFrame {
    /// Who published it.
    pub origin: WireOrigin,
    /// The frame this stands for.
    pub shape: ForwardShape,
    /// Destination topic (no wildcards).
    pub topic: String,
    /// Application payload.
    pub payload: Vec<u8>,
    /// The frame's `qos`.
    pub qos: u8,
    /// The publisher's Message Expiry Interval (seconds), if any.
    pub message_expiry: Option<u32>,
    /// The publisher's forwardable MQTT 5 application properties.
    pub app: WireAppProps,
}

/// A message exchanged between broker nodes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PeerMessage {
    /// Sent first on a new link to announce the sender's node id and the peer-bus
    /// protocol range it speaks (ADR 0038). Ranges with no overlap reject the link.
    ///
    /// **Frozen frame**: `Hello`'s encoding must never change again — it is the
    /// bootstrap frame any two builds, of any future versions, must be able to
    /// exchange to discover disagreement. Everything after it is versioned.
    Hello {
        /// The sending node's identifier.
        node_id: String,
        /// The oldest protocol version the sender speaks.
        proto_min: u32,
        /// The newest protocol version the sender speaks.
        proto_max: u32,
    },
    /// A full snapshot of the sending node's local subscription interest.
    ///
    /// Replacing the whole set (rather than diffing) keeps the receiver's view
    /// convergent with no add/remove bookkeeping or drift.
    ///
    /// The sender stands behind it as COMPLETE. A sender at proto ≥ 16 that knows its
    /// snapshot is incomplete sends [`IncompleteInterest`](Self::IncompleteInterest)
    /// instead, until its own bound on that runs out (a valve of 180 sweep ticks for
    /// what #1049 quarantine cannot decide, logged at WARN); builds below 16 send only
    /// this frame, and every receiver reads it as complete.
    Interest {
        /// Every topic filter that has at least one subscriber on the sender.
        filters: Vec<String>,
    },
    /// A publish forwarded from the sending node for local delivery on the receiver.
    Publish {
        /// Destination topic (no wildcards).
        topic: String,
        /// Application payload.
        payload: Vec<u8>,
        /// Publish `QoS` as its 2-bit wire value (the receiver re-applies its
        /// own per-subscriber downgrade).
        qos: u8,
        /// Whether the message was published with the retain flag. The receiver
        /// stores it as retained too (cross-node replication, ADR 0014).
        retain: bool,
        /// The MQTT 5 Message Expiry Interval (seconds) the publisher set, if any, so
        /// the receiver applies the same deadline to its queued copy rather than
        /// dropping it (ADR 0014 T9). `None` = no expiry.
        message_expiry: Option<u32>,
        /// The publisher's forwardable MQTT 5 application properties (ADR 0030).
        app: WireAppProps,
    },
    /// A full snapshot of the sender's shared-subscription membership (ADR 0015 §2),
    /// so the receiver can select one member per group across the whole cluster.
    /// Sent on the same triggers as [`Interest`](PeerMessage::Interest).
    SharedInterest {
        /// Every shared group with at least one member on the sender.
        groups: Vec<SharedGroupWire>,
    },
    /// A **chunk** of the sender's retained-message set (ADR 0014 §3). Sent on link
    /// establishment when the digest exchange (see
    /// [`RetainedDigest`](PeerMessage::RetainedDigest)) shows the sets differ, split
    /// into bounded chunks so no snapshot can approach the frame limit (0014-T8; one
    /// oversized frame would kill the link on the receiving side, and the link-up
    /// back-fill would then kill every reconnect). Chunks are independent and
    /// idempotent — no ordering or completion marker is needed.
    ///
    /// Each entry carries its `(epoch, offset)` convergence token (ADR 0037 P5): a
    /// receiver with durable retained applies an entry only when its token exceeds
    /// the one held for that topic — divergent caches converge deterministically to
    /// the committed value on link-up, replacing the earlier gap-fill-only rule. A
    /// **committed clear** back-fills as an empty-payload entry with its tombstone's
    /// token, so a peer that missed the clear drops the topic instead of keeping it
    /// forever. Token `(0, 0)` marks an uncommitted (durable-off / pre-migration)
    /// value: it gap-fills an absent topic but never overwrites, and a durable-off
    /// receiver keeps exactly the ADR 0014 gap-fill behaviour.
    RetainedSnapshot {
        /// The entries; an empty payload is a committed clear (tombstone).
        messages: Vec<RetainedWireEntry>,
    },
    /// An order-independent digest of the sender's retained **topic set**, sent on link
    /// establishment instead of the full snapshot (0014-T6). If the receiver's own
    /// digest matches, the sets are identical and nothing is transferred — the common
    /// steady-state link-up (or flap) costs one small frame instead of the whole set.
    /// If it differs, the receiver pulls with
    /// [`RetainedRequest`](PeerMessage::RetainedRequest). Topics only: under gap-fill
    /// the receiver can only ever accept topics it lacks, so payload digests would add
    /// nothing (value divergence is 0014-T7's separate concern).
    RetainedDigest {
        /// Number of retained topics the sender holds.
        count: u64,
        /// XOR of a stable 64-bit hash of each retained topic (order-independent).
        hash: u64,
        /// XOR of a stable 64-bit hash of each retained `(topic, payload, qos)` value
        /// (order-independent; ADR 0037 P1). Equal topic sets with differing value hashes
        /// mean **divergence** — same topics, different values — which triggers a pull so
        /// the receiver can detect and count it (`retained_divergence_total`) and, under
        /// durable retained, resolve it by token from the pulled snapshot (ADR 0037 P5).
        value_hash: u64,
    },
    /// Pull the sender's retained set (sent back when a received
    /// [`RetainedDigest`](PeerMessage::RetainedDigest) did not match the local set);
    /// answered with chunked [`RetainedSnapshot`](PeerMessage::RetainedSnapshot)s.
    RetainedRequest,
    /// A targeted shared-subscription delivery (ADR 0015 §1): the sending node chose
    /// this `client` (a member on the receiver) for a shared group; the receiver
    /// delivers to exactly that client, with no further selection.
    SharedDeliver {
        /// The chosen group member on the receiving node.
        client: String,
        /// Destination topic (no wildcards).
        topic: String,
        /// Application payload.
        payload: Vec<u8>,
        /// Already-downgraded delivery `QoS` as its 2-bit wire value.
        qos: u8,
        /// The MQTT 5 Message Expiry Interval (seconds) the publisher set, if any, so the
        /// receiver applies the same deadline to a queued copy (ADR 0015 T7). `None` = none.
        message_expiry: Option<u32>,
        /// The publisher's forwardable MQTT 5 application properties (ADR 0030).
        app: WireAppProps,
    },
    /// First frame of a **session proxy** (ADR 0005): instead of a peer link,
    /// **Frozen frame** (ADR 0038): like [`Hello`](PeerMessage::Hello), this is a
    /// bootstrap frame read before any version is negotiated; its encoding must
    /// never change again. (The raw MQTT stream that follows carries its own
    /// protocol versioning.)
    ///
    /// this connection relocates a persistent client session to its placement
    /// owner. The remaining bytes on the connection are the raw MQTT stream of
    /// the proxied client, which the owner serves as a normal session.
    ///
    /// The connection arrived over the mutually-authenticated cluster bus, so
    /// the sending node is a verified mesh member; `identity` is the client
    /// identity that node **vouches** it already authenticated. The owner trusts
    /// it within the cluster-CA boundary and records the vouching node.
    ProxyHello {
        /// The vouched, already-authenticated client identity (its subject),
        /// or `None` if the client connected anonymously.
        identity: Option<String>,
        /// The id of the landing node relaying (vouching for) this session — the
        /// owner records it for audit attribution. `None` if unidentified.
        via: Option<String>,
    },
    /// A session-log replication op from a placement group's lease-holder to one of
    /// its replicas (ADR 0006 §1, workstream E step 3b). The `epoch` is the
    /// holder's leadership term; the replica fences a stale holder by rejecting an
    /// epoch below the one it has acknowledged. `req_id` correlates the
    /// [`ReplicateAck`](PeerMessage::ReplicateAck) the replica returns.
    Replicate {
        /// Correlates this request with its ack on the same link.
        req_id: u64,
        /// The lease-holder's leadership epoch (fence token).
        epoch: crate::lease::Epoch,
        /// The operation to apply (append / truncate / remove).
        op: crate::cluster_log::ReplOp,
        /// When the lease-holder queued it on the link (local, not on the wire).
        #[serde(skip)]
        queued: Queued,
    },
    /// A replica's response to a [`Replicate`](PeerMessage::Replicate): whether it
    /// accepted the op (`false` = fenced at a stale epoch). The lease-holder counts
    /// accepts to decide quorum durability.
    ReplicateAck {
        /// The `req_id` of the [`Replicate`](PeerMessage::Replicate) being answered.
        req_id: u64,
        /// Whether the replica applied the op (`false` if fenced).
        accepted: bool,
        /// When the replica queued it on the link (local, not on the wire).
        #[serde(skip)]
        queued: Queued,
    },
    /// An ownership-lease consensus (openraft) RPC carried over the peer bus
    /// (ADR 0006 §1, workstream E step 3b-ii mesh network). The codec treats
    /// `payload` as opaque — it is a serialized Raft RPC, encoded/decoded by
    /// `raft_mesh`. `req_id` correlates the [`RaftRpcReply`](PeerMessage::RaftRpcReply).
    RaftRpc {
        /// Correlates this request with its reply on the same link.
        req_id: u64,
        /// The serialized Raft RPC (append-entries / vote / install-snapshot).
        payload: Vec<u8>,
    },
    /// The reply to a [`RaftRpc`](PeerMessage::RaftRpc): the serialized RPC response.
    RaftRpcReply {
        /// The `req_id` of the [`RaftRpc`](PeerMessage::RaftRpc) being answered.
        req_id: u64,
        /// The serialized Raft RPC response.
        payload: Vec<u8>,
    },
    /// A new owner's request to read a replica's stored log for `key`, to rebuild
    /// the committed log on takeover (workstream F). Answered with
    /// [`ReplicaReadReply`](PeerMessage::ReplicaReadReply).
    ReplicaRead {
        /// Correlates this request with its reply on the same link.
        req_id: u64,
        /// The log (session key) to read.
        key: String,
    },
    /// The reply to a [`ReplicaRead`](PeerMessage::ReplicaRead): the replica's stored
    /// entries for the key, its truncation low-water so a recovery cannot
    /// resurrect an already-acked prefix (ADR 0018 §3b), and its **completeness**
    /// verdict (ADR 0043 P1) — a recovery merge requires at least one complete
    /// copy, so a hollow joiner (entries above a hole it never received)
    /// contributes data but never authority.
    ReplicaReadReply {
        /// The `req_id` of the [`ReplicaRead`](PeerMessage::ReplicaRead) answered.
        req_id: u64,
        /// The replica's truncation low-water for the key.
        watermark: u64,
        /// Whether the replica's copy is gap-free from its low-water to its tail
        /// AND stamped caught-up for the key's group.
        complete: bool,
        /// The stored entries, in offset order.
        entries: Vec<ReplicaEntryWire>,
    },
    /// A retained mutation routed to the topic's placement-group lease-owner
    /// (ADR 0037 §1): the sender is the node the publish landed on, the receiver owns
    /// the topic's group and commits the mutation into the durable retained keyspace.
    /// Live delivery already happened on the sender; this frame carries only the
    /// *authority* write. A zero-length payload is the MQTT clear [MQTT-3.3.1-10],
    /// committed as a versioned tombstone.
    ///
    /// **Acknowledged** (ADR 0037 T8): the sender keeps the mutation until the owner
    /// answers with [`RetainedCommitAck`](PeerMessage::RetainedCommitAck), and
    /// retransmits (same `seq`) if no answer arrives — so a frame lost to a dying
    /// link is retried instead of silently lost. `seq` is a per-sender monotonic
    /// counter; the owner dedups on it, making retransmission idempotent.
    RetainedCommit {
        /// Destination topic (no wildcards).
        topic: String,
        /// The retained payload; empty = clear (versioned tombstone).
        payload: Vec<u8>,
        /// The publish `QoS` as its 2-bit wire value.
        qos: u8,
        /// The publisher's forwardable MQTT 5 application properties (ADR 0038 T3),
        /// committed into the durable record so any node's replay carries them.
        props: WireAppProps,
        /// Per-sender monotonic handoff sequence (dedup key for retransmissions).
        seq: u64,
        /// Absolute expiry deadline (Unix epoch seconds; issue #227), committed with
        /// the value. `None` = never.
        expires_at: Option<u64>,
    },
    /// The post-commit retained fan-out (ADR 0037 §3): the topic's group owner
    /// broadcasts every **committed** retained value with its `(epoch, offset)`
    /// convergence token; each node's local cache applies it only when the token
    /// exceeds the one it holds for the topic — monotonic per topic, idempotent,
    /// order-insensitive. This replaces the raw ADR 0014 broadcast as the cache
    /// warmer when durable retained is on. A zero-length payload is a committed
    /// clear (versioned tombstone): the cache drops the topic but its token still
    /// fences out any staler value.
    RetainedUpdate {
        /// The committed topic.
        topic: String,
        /// The committed payload; empty = cleared (tombstone).
        payload: Vec<u8>,
        /// The publish `QoS` as its 2-bit wire value.
        qos: u8,
        /// The lease epoch the value committed under (token high half).
        epoch: u64,
        /// The committed log offset (token low half).
        offset: u64,
        /// The committed application properties (ADR 0038 T3), applied to the cache
        /// with the value so a replay from any node carries them.
        props: WireAppProps,
        /// The committed absolute expiry deadline (issue #227). `None` = never.
        expires_at: Option<u64>,
    },
    /// The owner's **commit-gated** answer to a
    /// [`RetainedCommit`](PeerMessage::RetainedCommit) (ADR 0037 T8). Sent only once
    /// the mutation is quorum-committed (`token = Some`), or as a NACK
    /// (`token = None`) when the receiver no longer owns the topic's group — the
    /// sender then re-resolves the owner from placement and resends. Never sent
    /// optimistically: an ack means the write is durable.
    RetainedCommitAck {
        /// The `seq` of the [`RetainedCommit`](PeerMessage::RetainedCommit) answered.
        seq: u64,
        /// `Some((epoch, offset))` = committed with this token; `None` = not the
        /// owner (re-route).
        token: Option<(u64, u64)>,
    },
    /// An **acknowledged** cross-node publish forward (ADR 0042 T9, exhibit ⑤;
    /// proto 3). Semantically a [`Publish`](PeerMessage::Publish), but the sender
    /// holds the publisher's `QoS` 1 acknowledgement until the receiver answers
    /// with [`PublishAck`](PeerMessage::PublishAck) — sent only once the
    /// receiver's local fan-out, **including any durable offline enqueue**, has
    /// completed. Unanswered forwards are retransmitted (same `seq`); a receiver
    /// recognises a repeat by `(sender, seq)` and answers it again instead of
    /// applying it twice (issue #648) — a second copy in a subscriber's session
    /// would replay as a new message with `DUP = 0` [MQTT-4.4.0-1]. An older
    /// receiver applies every copy; the frame is unchanged either way.
    PublishAcked {
        /// Per-sender monotonic forward sequence (correlates the ack).
        seq: u64,
        /// Destination topic (no wildcards).
        topic: String,
        /// Application payload.
        payload: Vec<u8>,
        /// Publish `QoS` as its 2-bit wire value (the receiver re-applies its
        /// own per-subscriber downgrade).
        qos: u8,
        /// Whether the message was published with the retain flag (the receiver
        /// applies its ADR 0014/0037 retained rules exactly as for `Publish`).
        retain: bool,
        /// The publisher's Message Expiry Interval (seconds), if any.
        message_expiry: Option<u32>,
        /// The publisher's forwardable MQTT 5 application properties.
        app: WireAppProps,
    },
    /// The durability-gated answer to a
    /// [`PublishAcked`](PeerMessage::PublishAcked) (ADR 0042 T9; proto 3). `ok`
    /// is `true` once the receiver's local fan-out and durable enqueues
    /// completed; `false` reports a terminal durable-append failure — the sender
    /// withholds the publisher's acknowledgement (the publisher retries).
    PublishAck {
        /// The `seq` of the [`PublishAcked`](PeerMessage::PublishAcked) answered.
        seq: u64,
        /// Whether the receiver durably owns the forwarded copy.
        ok: bool,
    },
    /// A request for every replicated log key the receiver holds locally
    /// (ADR 0042 T9, exhibit ⑥; proto 3). A new owner enumerating a group's
    /// sessions cannot rely on its own replica copies alone — quorum appends
    /// mean any single node may lack a key — so the takeover scan unions the
    /// key sets of the whole replica mesh before quorum-recovering each key.
    /// Key NAMES only; values still travel via
    /// [`ReplicaRead`](PeerMessage::ReplicaRead) quorum recovery.
    ReplicaKeys {
        /// Correlates this request with its reply on the same link.
        req_id: u64,
    },
    /// The reply to a [`ReplicaKeys`](PeerMessage::ReplicaKeys): the keys the
    /// replica holds locally.
    ReplicaKeysReply {
        /// The `req_id` of the [`ReplicaKeys`](PeerMessage::ReplicaKeys) answered.
        req_id: u64,
        /// Every replicated log key in the sender's local replica store.
        keys: Vec<String>,
    },
    /// A hollow replica's request that `key`'s group **owner** re-commit the
    /// key's committed log (ADR 0043 P1; proto 5): the owner re-delivers every
    /// committed entry through the normal fenced replication path (idempotent —
    /// replicas keep the highest `(epoch, seq)` version per offset), closing the
    /// requester's gap. Fire-and-forget: the requester's catch-up sweep retries
    /// while its copy stays incomplete. A non-owner receiver ignores it (the
    /// sweep re-resolves the owner from placement on the next pass).
    ReplicaCatchUp {
        /// The log key to re-commit.
        key: String,
    },
    /// A decommissioning node's request that `key`'s group **owner** re-commit
    /// the key's committed log to one **specific** node (ADR 0043 P3; proto 5):
    /// the drain hands its groups' data to the post-departure replica set, whose
    /// newcomers are not yet in the owner's fan-out. The owner re-delivers every
    /// committed entry (re-tagged at its epoch, like a catch-up re-commit) plus
    /// its truncation floor to `target` only — additive and idempotent; the
    /// drain verifies by reading the target back and re-asks until content-
    /// complete. A non-owner receiver ignores it.
    ReplicaCatchUpTo {
        /// The log key to re-commit.
        key: String,
        /// The node (its id) to re-commit the key to.
        target: String,
    },
    // ---------------------------------------------------------------------
    // Proto 7 (0041-T12, issue #238). APPEND-ONLY from here down: postcard tags
    // struct variants by POSITION, so a variant inserted anywhere but the end
    // silently re-tags every later frame — two builds would both announce
    // (6, 7), negotiate 7, and then read `RetainedCommit` as `ReplicaKeys` with
    // no handshake signal at all. The
    // `the_frozen_and_pinned_variant_indices_are_stable` test is the guard.
    // ---------------------------------------------------------------------
    /// The proto-7 superset of [`PublishAck`](PeerMessage::PublishAck): the
    /// durability *verdict* for one forward, answering BOTH forward kinds
    /// ([`PublishAcked`](PeerMessage::PublishAcked) and
    /// [`SharedDeliverAcked`](PeerMessage::SharedDeliverAcked)).
    ///
    /// `PublishAck`'s bool cannot distinguish "I deliberately refused this under a
    /// stated policy, and nothing was stored" from "something went wrong": the first
    /// is an answer a v5 publisher can be TOLD (`0x97`), the second can only be a
    /// withheld ack (0041-T11). Widening `PublishAck` was not an option — the codec
    /// is strict, so an extra field would leave trailing bytes in a proto-6 decoder
    /// and kill the link — hence a new frame, chosen per LINK by the negotiated
    /// version. `PublishAck` remains the proto-6 answer and its bytes are frozen.
    PublishVerdict {
        /// The `seq` of the forward being answered.
        seq: u64,
        /// What the receiver did with it.
        verdict: ForwardVerdict,
    },
    /// An **answerable** targeted shared delivery (ADR 0015, 0041-T12): a
    /// [`SharedDeliver`](PeerMessage::SharedDeliver) plus a correlating `seq`, so
    /// the origin's publisher ack is gated on the chosen member's node actually
    /// taking the message. The answer is a
    /// [`PublishVerdict`](PeerMessage::PublishVerdict).
    ///
    /// Sent instead of `SharedDeliver` only when the origin's publish is gated, the
    /// delivered `QoS` is ≥ 1 and the link negotiated proto ≥ 7; otherwise nothing
    /// is owed (`QoS` 0) or the link cannot carry the answer, and today's
    /// fire-and-forget `SharedDeliver` still applies. Unanswered forwards are
    /// retransmitted under the SAME `seq`, which a receiver uses to answer a repeat
    /// again instead of delivering it twice (issue #648).
    SharedDeliverAcked {
        /// Per-sender monotonic forward sequence (correlates the verdict).
        seq: u64,
        /// The chosen group member on the receiving node.
        client: String,
        /// Destination topic.
        topic: String,
        /// Application payload.
        payload: Vec<u8>,
        /// The already-downgraded delivery `QoS` as its 2-bit wire value.
        qos: u8,
        /// The publisher's Message Expiry Interval (seconds), if any.
        message_expiry: Option<u32>,
        /// The publisher's forwardable MQTT 5 application properties (ADR 0030).
        app: WireAppProps,
    },
    // ---------------------------------------------------------------------
    // Proto 10 (#758). Appended, like everything since proto 7.
    // ---------------------------------------------------------------------
    /// One page of a recovery read: `key`'s entries above offset `after` (and
    /// above the replica's truncation low-water), at most about `max_bytes` of
    /// records but always at least one entry when any remain. Answered with a
    /// [`ReplicaReadChunk`](PeerMessage::ReplicaReadChunk); the reader asks again
    /// from the last offset it received until `more` is false. Sent instead of
    /// [`ReplicaRead`](PeerMessage::ReplicaRead) on a link that negotiated proto
    /// ≥ 10, so a log larger than [`MAX_FRAME`] can still be read.
    ReplicaReadFrom {
        /// Correlates this request with its reply on the same link.
        req_id: u64,
        /// The log (session key) to read.
        key: String,
        /// Read entries with offset strictly above this.
        after: u64,
        /// The page's record-byte budget.
        max_bytes: u32,
    },
    /// The reply to a [`ReplicaReadFrom`](PeerMessage::ReplicaReadFrom): as
    /// [`ReplicaReadReply`](PeerMessage::ReplicaReadReply), for one page.
    ReplicaReadChunk {
        /// The `req_id` of the request answered.
        req_id: u64,
        /// The replica's truncation low-water for the key, as of this page.
        watermark: u64,
        /// The replica's completeness verdict, as of this page.
        complete: bool,
        /// This page's entries, in offset order.
        entries: Vec<ReplicaEntryWire>,
        /// Whether entries remain above this page's last offset.
        more: bool,
    },
    // ---------------------------------------------------------------------
    // Proto 12 (#784). Appended, like everything since proto 7.
    // ---------------------------------------------------------------------
    /// [`PublishAcked`](PeerMessage::PublishAcked), carrying the publish's identity
    /// on the sending node and whether this forward is a takeover re-route. Answered
    /// exactly as `PublishAcked` is, and recognised as a repeat by the same
    /// `(sender, seq)` window. Sent instead of it on a link that negotiated proto
    /// ≥ 12.
    PublishAckedTagged {
        /// Per-sender monotonic forward sequence (correlates the answer).
        seq: u64,
        /// The publish's id on the sending node: with the sender's node id, its
        /// cluster-wide identity. The receiver records it with every copy it queues.
        origin: u64,
        /// A takeover re-route of a publish already forwarded elsewhere: the
        /// receiver skips a session whose queue already holds a copy of it.
        replay: bool,
        /// Destination topic (no wildcards).
        topic: String,
        /// Application payload.
        payload: Vec<u8>,
        /// Publish `QoS` as its 2-bit wire value.
        qos: u8,
        /// Whether the message was published with the retain flag.
        retain: bool,
        /// The publisher's Message Expiry Interval (seconds), if any.
        message_expiry: Option<u32>,
        /// The publisher's forwardable MQTT 5 application properties.
        app: WireAppProps,
    },
    // ---------------------------------------------------------------------
    // Proto 13 (ADR 0083, message events). Appended, like everything since proto 7.
    // ---------------------------------------------------------------------
    /// Whether the sender's rules select a message event (`$events/message/delivered`,
    /// `acked`, `dropped`, `delivery_dropped`), and so whether it wants the origin of
    /// the publishes forwarded to it ([`OriginPublish`](Self::OriginPublish)). Sent on
    /// link-up when it does and whenever the answer changes; a link starts at `false`.
    MessageEvents {
        /// Whether to carry each forwarded publish's origin to the sender.
        wanted: bool,
    },
    /// A publish-carrying frame — [`Publish`](Self::Publish),
    /// [`PublishAcked`](Self::PublishAcked),
    /// [`PublishAckedTagged`](Self::PublishAckedTagged),
    /// [`SharedDeliver`](Self::SharedDeliver) or
    /// [`SharedDeliverAcked`](Self::SharedDeliverAcked) — plus who published the
    /// message. Handled exactly as the frame it stands for
    /// ([`into_plain`](Self::into_plain)), answered and retransmitted the same way; the
    /// origin only travels with the message to the receiver's rules. Sent instead of
    /// that frame on a link that negotiated proto ≥ 13 whose far end asked with
    /// [`MessageEvents`](Self::MessageEvents), for a message that has an origin.
    ///
    /// Boxed: the origin would otherwise size every `PeerMessage` — and every hub
    /// command that carries one — for a frame most clusters never send. The box is
    /// not on the wire.
    OriginPublish(Box<OriginFrame>),
    // ---------------------------------------------------------------------
    // Proto 14 (ADR 0085, rule state). Appended.
    //
    // All three name a namespace of the sender's rules file and carry a fingerprint
    // of how the sender declares it; a receiver that does not declare it, or declares
    // it otherwise, refuses the frame and counts it. None is a hub command: the
    // link's reader applies them to the store.
    // ---------------------------------------------------------------------
    /// Keys of an `eventual` namespace, each with its whole state as
    /// `mqtt_rules::crdt::KeyState` encodes it. The receiver merges each into its
    /// own copy: the merge is idempotent and order does not matter, so a state sent
    /// twice or late is harmless.
    StateKeys {
        /// The namespace: a declared name, or `rule:<id>`.
        namespace: String,
        /// The fingerprint of the sender's declaration.
        declaration: u64,
        /// `(key, state)` pairs.
        entries: Vec<(Vec<u8>, Vec<u8>)>,
    },
    /// A summary of the sender's copy of a namespace. `root` covers the whole copy;
    /// `parts` is empty, or one number for each of the [`STATE_PARTS`] parts. Sent
    /// with `root` alone at link-up and periodically; the side that finds its own
    /// root different answers with its parts, so that only what differs is compared
    /// key by key.
    StateDigest {
        /// The namespace.
        namespace: String,
        /// The fingerprint of the sender's declaration.
        declaration: u64,
        /// A hash over every part.
        root: u64,
        /// Each part's hash, or none.
        parts: Vec<u64>,
    },
    /// The parts of a namespace in which the sender's copy differs from the
    /// receiver's, as a bitmap of [`STATE_PARTS`] bits (the lowest bit of the first
    /// word is part 0). The receiver sends its keys of those parts; the sender is
    /// already sending its own.
    StateWant {
        /// The namespace.
        namespace: String,
        /// The fingerprint of the sender's declaration.
        declaration: u64,
        /// The bitmap, [`STATE_PARTS`] / 64 words.
        parts: Vec<u64>,
    },
    /// What the sender does about the expiry of a namespace's keys (ADR 0085 D7):
    /// whether its rules select `$events/state/expired`, and how far it has got.
    /// Of the members that say they raise the event, a hash of the namespace and the
    /// key picks the one that raises it for that key; the others keep an expired key
    /// until that member's `swept` has passed the second it expired in, and raise
    /// the event themselves if its link goes first. Sent only by a node whose rules
    /// select the event (and once more when they stop), so a cluster without such a
    /// rule puts none on the wire. Like the other three it is part of proto 14,
    /// which no release has spoken.
    StateExpiry {
        /// The namespace.
        namespace: String,
        /// The fingerprint of the sender's declaration.
        declaration: u64,
        /// Whether the sender raises the event for keys of this namespace.
        raises: bool,
        /// The second, since the Unix epoch, up to which the sender has nothing left
        /// to raise: every key it was to raise the event of that expired in that
        /// second or before has had it raised.
        swept: u64,
    },
    // Proto 16 (stress seed 6; ADR 0043 amendment). Appended.
    /// A full interest snapshot that the sender KNOWS is incomplete: its last session
    /// scan could not read every durable session it owns, and #1049 quarantine has not
    /// accounted for the missing ones. Route to these filters exactly as for
    /// [`Interest`](Self::Interest), but never conclude from it that nobody on the
    /// sender is owed a publish. Sent in place of `Interest` only on a link that
    /// negotiated [`PROTO_INCOMPLETE_INTEREST`], and followed by `SharedInterest` as
    /// usual.
    IncompleteInterest {
        /// Every topic filter that has at least one subscriber the sender could read.
        filters: Vec<String>,
    },
    // Proto 17 (ADR 0094). Appended. Sent only on a link that negotiated
    // [`PROTO_AGREED_SETS`], which no build offers yet.
    /// One page of a read that asks what the copy is, not what it thinks of itself:
    /// `key`'s entries above offset `after`, as
    /// [`ReplicaReadFrom`](Self::ReplicaReadFrom) gives them, with the facts the
    /// reader judges the copy by. Answered with a
    /// [`ReplicaReadVouchedChunk`](Self::ReplicaReadVouchedChunk).
    ///
    /// The older read frames carry a verdict, `complete`, that the answering node
    /// forms by its own gossip. They stay as they are: a reader that is not armed
    /// trusts that verdict, and must go on getting it.
    ReplicaReadVouched {
        /// Correlates this request with its reply on the same link.
        req_id: u64,
        /// The log (session key) to read.
        key: String,
        /// Read entries with offset strictly above this.
        after: u64,
        /// The page's record-byte budget.
        max_bytes: u32,
    },
    /// The reply to a [`ReplicaReadVouched`](Self::ReplicaReadVouched): one page, and
    /// what the copy is as of this page, all read under one lock of the copy.
    ReplicaReadVouchedChunk {
        /// The `req_id` of the request answered.
        req_id: u64,
        /// The copy's truncation low-water for the key.
        watermark: u64,
        /// Whether the key is gap-free on the copy. Nothing else: no stamp, no set.
        gap_free: bool,
        /// This page's entries, in offset order.
        entries: Vec<ReplicaEntryWire>,
        /// Whether entries remain above this page's last offset.
        more: bool,
        /// Whether the copy's store has its fences from the lease state and has kept
        /// its rows since.
        filled: bool,
        /// The epoch from which the copy of the key's group stands.
        start: u64,
        /// The set the copy's caught-up stamp names for the group; empty without one.
        stamp: Vec<String>,
    },
    /// Ask a replica for a page of the keys its copy holds of one placement group,
    /// with what the copy is (ADR 0094 D4): for a holder that carries a group's keys
    /// forward. The listing a key discovery asks for ([`ReplicaKeys`](Self::ReplicaKeys))
    /// is of the whole store, in one frame, and says nothing of the copy.
    ReplicaGroupKeys {
        /// Correlates the reply with this request.
        req_id: u64,
        /// The placement group.
        group: u64,
        /// The cursor: the page holds keys after it, in key order. Empty for the
        /// first page.
        after: String,
        /// About how many bytes of key text the page may walk.
        max_bytes: u32,
    },
    /// The reply to a [`ReplicaGroupKeys`](Self::ReplicaGroupKeys): one page, and what
    /// the copy is as of this page, all read under one lock of the copy.
    ReplicaGroupKeysReply {
        /// The `req_id` of the request answered.
        req_id: u64,
        /// This page's keys, in key order: every key with an entry or a truncation
        /// mark above 0. A page may hold none and still be followed by more.
        keys: Vec<String>,
        /// The cursor for the next page; none when the group has no more.
        next: Option<String>,
        /// Whether the copy's store has its fences from the lease state and has kept
        /// its rows since.
        filled: bool,
        /// The epoch from which the copy of the group stands.
        start: u64,
        /// The set the copy's caught-up stamp names for the group; empty without one.
        stamp: Vec<String>,
    },
}

impl PeerMessage {
    /// This frame carrying `origin` as an [`OriginPublish`](Self::OriginPublish), when
    /// it is one of the five publish-carrying frames; any other frame unchanged.
    #[must_use]
    pub fn with_origin(self, origin: WireOrigin) -> Self {
        let (shape, topic, payload, qos, message_expiry, app) = match self {
            Self::Publish {
                topic,
                payload,
                qos,
                retain,
                message_expiry,
                app,
            } => (
                ForwardShape::Publish { retain },
                topic,
                payload,
                qos,
                message_expiry,
                app,
            ),
            Self::PublishAcked {
                seq,
                topic,
                payload,
                qos,
                retain,
                message_expiry,
                app,
            } => (
                ForwardShape::PublishAcked { seq, retain },
                topic,
                payload,
                qos,
                message_expiry,
                app,
            ),
            Self::PublishAckedTagged {
                seq,
                origin,
                replay,
                topic,
                payload,
                qos,
                retain,
                message_expiry,
                app,
            } => (
                ForwardShape::PublishAckedTagged {
                    seq,
                    origin,
                    replay,
                    retain,
                },
                topic,
                payload,
                qos,
                message_expiry,
                app,
            ),
            Self::SharedDeliver {
                client,
                topic,
                payload,
                qos,
                message_expiry,
                app,
            } => (
                ForwardShape::SharedDeliver { client },
                topic,
                payload,
                qos,
                message_expiry,
                app,
            ),
            Self::SharedDeliverAcked {
                seq,
                client,
                topic,
                payload,
                qos,
                message_expiry,
                app,
            } => (
                ForwardShape::SharedDeliverAcked { seq, client },
                topic,
                payload,
                qos,
                message_expiry,
                app,
            ),
            other => return other,
        };
        Self::OriginPublish(Box::new(OriginFrame {
            origin,
            shape,
            topic,
            payload,
            qos,
            message_expiry,
            app,
        }))
    }

    /// The frame an [`OriginPublish`](Self::OriginPublish) stands for, and its origin;
    /// any other frame unchanged, with `None`.
    #[must_use]
    pub fn into_plain(self) -> (Self, Option<WireOrigin>) {
        let Self::OriginPublish(frame) = self else {
            return (self, None);
        };
        let OriginFrame {
            origin,
            shape,
            topic,
            payload,
            qos,
            message_expiry,
            app,
        } = *frame;
        let plain = match shape {
            ForwardShape::Publish { retain } => Self::Publish {
                topic,
                payload,
                qos,
                retain,
                message_expiry,
                app,
            },
            ForwardShape::PublishAcked { seq, retain } => Self::PublishAcked {
                seq,
                topic,
                payload,
                qos,
                retain,
                message_expiry,
                app,
            },
            ForwardShape::PublishAckedTagged {
                seq,
                origin,
                replay,
                retain,
            } => Self::PublishAckedTagged {
                seq,
                origin,
                replay,
                topic,
                payload,
                qos,
                retain,
                message_expiry,
                app,
            },
            ForwardShape::SharedDeliver { client } => Self::SharedDeliver {
                client,
                topic,
                payload,
                qos,
                message_expiry,
                app,
            },
            ForwardShape::SharedDeliverAcked { seq, client } => Self::SharedDeliverAcked {
                seq,
                client,
                topic,
                payload,
                qos,
                message_expiry,
                app,
            },
        };
        (plain, Some(origin))
    }
}

/// What a node did with a forward it was asked to take responsibility for
/// (0041-T12, issue #238) — the payload of
/// [`PublishVerdict`](PeerMessage::PublishVerdict).
///
/// The three arms are exactly the three things the origin can honestly tell its
/// publisher: release the ack, tell it the stated refusal, or say nothing at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForwardVerdict {
    /// The receiver's local fan-out completed, durable enqueues included — the
    /// origin may release the publisher's acknowledgement.
    Stored,
    /// A stated policy refused it and **nothing was stored** on the receiver, so the
    /// origin can tell its publisher a reason it can act on. `code` is the refusal's
    /// stable wire code (see the sender's `PublishRefusal::wire_code`); a code this
    /// build does not know is treated as [`Failed`](Self::Failed) — an unknown
    /// refusal must never become the positive claim "nothing was stored".
    Refused {
        /// The stable refusal code (1 = brownout, 2 = retained quota, 3 = the named
        /// `$share` member is gone — [`REFUSAL_SHARED_MEMBER_GONE`], 4 = the named
        /// `$share` member's append lane is full — [`REFUSAL_SHARED_LANE_FULL`];
        /// 0 reserved).
        code: u16,
    },
    /// A terminal failure, or an answer this build cannot interpret: the origin
    /// withholds the acknowledgement. Weaker than `Refused` on purpose — it claims
    /// nothing about what was or was not stored.
    Failed,
    /// [`Stored`](Self::Stored), and the receiver's fan-out matched at least one
    /// subscriber: the message reached someone (proto 11, #738). `Stored` alone
    /// cannot say that — a receiver whose view is settled answers `Stored` for a
    /// fan-out that matched nobody — so only this variant is evidence the origin
    /// may release a held ack on. Appended last, so earlier variants keep their tags.
    Reached,
}

/// The hand-rolled codec for the two ADR 0038 **frozen** bootstrap frames.
///
/// [`PeerMessage::Hello`] and [`PeerMessage::ProxyHello`] are decoded *before*
/// any protocol version is negotiated, and their encodings are pinned byte for
/// byte (the `the_frozen_frames_encode_byte_for_byte_stably` test) — so when
/// the body codec moved to postcard (ADR 0052), these two frames could not
/// move with it. Their pinned layout — a `u32`-LE variant tag, `u64`-LE
/// length-prefixed strings, one-byte `Option` tags — is reproduced here by
/// hand; it happens to be the layout the original codec produced, but the
/// bytes are the contract, not any library.
///
/// The decoders are strict: every inner length is checked against the
/// remaining body, strings must be valid UTF-8, and the body must be consumed
/// exactly — a frame that lies about a length is malformed, never a panic or
/// an over-read.
mod frozen {
    use super::PeerMessage;

    /// First byte of a frozen frame body (the low byte of the `u32`-LE variant
    /// tag). The other three tag bytes are zero.
    pub(super) const HELLO_TAG: u8 = 0;
    /// See [`HELLO_TAG`].
    pub(super) const PROXY_HELLO_TAG: u8 = 8;

    fn put_str(out: &mut Vec<u8>, s: &str) {
        out.extend_from_slice(&(s.len() as u64).to_le_bytes());
        out.extend_from_slice(s.as_bytes());
    }

    fn put_opt_str(out: &mut Vec<u8>, s: Option<&str>) {
        match s {
            None => out.push(0),
            Some(s) => {
                out.push(1);
                put_str(out, s);
            }
        }
    }

    pub(super) fn encode_hello(node_id: &str, proto_min: u32, proto_max: u32) -> Vec<u8> {
        let mut out = Vec::with_capacity(4 + 8 + node_id.len() + 8);
        out.extend_from_slice(&u32::from(HELLO_TAG).to_le_bytes());
        put_str(&mut out, node_id);
        out.extend_from_slice(&proto_min.to_le_bytes());
        out.extend_from_slice(&proto_max.to_le_bytes());
        out
    }

    pub(super) fn encode_proxy_hello(identity: Option<&str>, via: Option<&str>) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&u32::from(PROXY_HELLO_TAG).to_le_bytes());
        put_opt_str(&mut out, identity);
        put_opt_str(&mut out, via);
        out
    }

    /// A bounds-checked cursor over a frozen frame body.
    struct Reader<'a>(&'a [u8]);

    impl<'a> Reader<'a> {
        fn take(&mut self, n: usize) -> Option<&'a [u8]> {
            (n <= self.0.len()).then(|| {
                let (head, rest) = self.0.split_at(n);
                self.0 = rest;
                head
            })
        }

        fn u32_le(&mut self) -> Option<u32> {
            self.take(4)
                .map(|b| u32::from_le_bytes(b.try_into().unwrap()))
        }

        fn string(&mut self) -> Option<String> {
            let len = self
                .take(8)
                .map(|b| u64::from_le_bytes(b.try_into().unwrap()))?;
            let len = usize::try_from(len).ok()?;
            let bytes = self.take(len)?;
            String::from_utf8(bytes.to_vec()).ok()
        }

        // The nesting is the point: outer `None` = malformed frame, inner
        // `Option` = the wire field's own optionality.
        #[allow(clippy::option_option)]
        fn opt_string(&mut self) -> Option<Option<String>> {
            match self.take(1)? {
                [0] => Some(None),
                [1] => self.string().map(Some),
                _ => None,
            }
        }

        fn finish(self) -> Option<()> {
            self.0.is_empty().then_some(())
        }
    }

    /// Decode a frozen frame body (including its 4-byte variant tag).
    /// `None` = malformed (fail closed).
    pub(super) fn decode(body: &[u8]) -> Option<PeerMessage> {
        let mut r = Reader(body);
        let msg = match r.u32_le()? {
            tag if tag == u32::from(HELLO_TAG) => PeerMessage::Hello {
                node_id: r.string()?,
                proto_min: r.u32_le()?,
                proto_max: r.u32_le()?,
            },
            tag if tag == u32::from(PROXY_HELLO_TAG) => PeerMessage::ProxyHello {
                identity: r.opt_string()?,
                via: r.opt_string()?,
            },
            _ => return None,
        };
        r.finish()?;
        Some(msg)
    }
}

/// Errors from peer-frame coding.
#[derive(Debug, thiserror::Error)]
pub enum PeerCodecError {
    /// The frame body could not be (de)serialized.
    #[error("peer frame serialization error: {0}")]
    Serde(String),
    /// A peer announced a frame larger than [`MAX_FRAME`].
    #[error("peer frame exceeds maximum size")]
    FrameTooLarge,
}

/// Encode a message as a length-prefixed frame appended to `out`.
///
/// # Errors
/// Returns [`PeerCodecError::Serde`] if serialization fails.
/// A postcard sink that appends straight into a caller-owned `Vec`.
///
/// `serialize_with_flavor` needs a `Flavor` that owns its sink, and `&mut Vec<u8>`
/// does not implement `Extend<u8>`, so the borrow is wrapped here. This is what
/// lets [`encode`] serialize a frame body IN PLACE instead of building a throwaway
/// `Vec` with `to_allocvec` and then copying it in — two costs paid on every frame
/// the peer bus writes.
struct AppendTo<'a>(&'a mut Vec<u8>);

impl postcard::ser_flavors::Flavor for AppendTo<'_> {
    type Output = ();

    #[inline]
    fn try_push(&mut self, data: u8) -> postcard::Result<()> {
        self.0.push(data);
        Ok(())
    }

    #[inline]
    fn try_extend(&mut self, data: &[u8]) -> postcard::Result<()> {
        self.0.extend_from_slice(data);
        Ok(())
    }

    #[inline]
    fn finalize(self) -> postcard::Result<Self::Output> {
        Ok(())
    }
}

pub fn encode(msg: &PeerMessage, out: &mut Vec<u8>) -> Result<(), PeerCodecError> {
    // The frozen bootstrap frames keep their pinned pre-negotiation bytes
    // (ADR 0038 T4) and are produced by a hand-rolled codec that returns an owned
    // Vec, so they take the copying path. They are two frames per link at
    // handshake, not per message.
    let frozen_body = match msg {
        PeerMessage::Hello {
            node_id,
            proto_min,
            proto_max,
        } => Some(frozen::encode_hello(node_id, *proto_min, *proto_max)),
        PeerMessage::ProxyHello { identity, via } => Some(frozen::encode_proxy_hello(
            identity.as_deref(),
            via.as_deref(),
        )),
        _ => None,
    };
    if let Some(body) = frozen_body {
        if body.len() > MAX_FRAME {
            return Err(PeerCodecError::FrameTooLarge);
        }
        let len = u32::try_from(body.len()).map_err(|_| PeerCodecError::FrameTooLarge)?;
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(&body);
        return Ok(());
    }

    // Everything else serializes DIRECTLY into `out`: reserve the 4-byte length,
    // append the body, then patch the prefix once the length is known.
    let start = out.len();
    out.extend_from_slice(&[0u8; 4]);
    if let Err(e) = postcard::serialize_with_flavor(msg, AppendTo(out)) {
        out.truncate(start);
        return Err(PeerCodecError::Serde(e.to_string()));
    }
    let body_len = out.len() - start - 4;
    // Enforce the frame bound on the SENDING side too: an oversized frame would not
    // fail here but on the receiver, which tears down the link — and a sender that
    // retries on reconnect (e.g. a link-up back-fill) would then kill the link in a
    // loop. Failing the send keeps the link (and every other message on it) alive.
    //
    // The partial body is truncated away first, so a refused frame leaves `out`
    // exactly as it was — which is what makes it safe to keep BATCHING into the
    // same buffer after one frame is rejected.
    if body_len > MAX_FRAME {
        out.truncate(start);
        return Err(PeerCodecError::FrameTooLarge);
    }
    let len = u32::try_from(body_len).map_err(|_| {
        out.truncate(start);
        PeerCodecError::FrameTooLarge
    })?;
    out[start..start + 4].copy_from_slice(&len.to_be_bytes());
    Ok(())
}

/// The pre-#7 encoder, kept as a byte-equivalence ORACLE for the tests below.
///
/// The in-place rewrite changes how a frame is built, not what it contains, and
/// this is a WIRE FORMAT — a peer that decoded the old bytes must decode the new
/// ones identically or a rolling upgrade tears links down. Asserting equality
/// against the previous implementation is stronger than asserting a round-trip,
/// because a round-trip would also pass if BOTH sides changed.
#[cfg(test)]
fn encode_legacy(msg: &PeerMessage, out: &mut Vec<u8>) -> Result<(), PeerCodecError> {
    let body = match msg {
        // The two frozen bootstrap frames keep their pinned pre-negotiation
        // bytes (ADR 0038 T4) — see [`frozen`].
        PeerMessage::Hello {
            node_id,
            proto_min,
            proto_max,
        } => frozen::encode_hello(node_id, *proto_min, *proto_max),
        PeerMessage::ProxyHello { identity, via } => {
            frozen::encode_proxy_hello(identity.as_deref(), via.as_deref())
        }
        msg => postcard::to_allocvec(msg).map_err(|e| PeerCodecError::Serde(e.to_string()))?,
    };
    // Enforce the frame bound on the SENDING side too: an oversized frame would not
    // fail here but on the receiver, which tears down the link — and a sender that
    // retries on reconnect (e.g. a link-up back-fill) would then kill the link in a
    // loop. Failing the send keeps the link (and every other message on it) alive.
    if body.len() > MAX_FRAME {
        return Err(PeerCodecError::FrameTooLarge);
    }
    let len = u32::try_from(body.len()).map_err(|_| PeerCodecError::FrameTooLarge)?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&body);
    Ok(())
}

/// Try to decode one frame from the front of `buf`, consuming it on success.
///
/// Returns `Ok(None)` if `buf` does not yet hold a complete frame.
///
/// # Errors
/// [`PeerCodecError::FrameTooLarge`] or [`PeerCodecError::Serde`] on a bad frame.
pub fn decode(buf: &mut BytesMut) -> Result<Option<PeerMessage>, PeerCodecError> {
    if buf.len() < 4 {
        return Ok(None);
    }
    let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if len > MAX_FRAME {
        return Err(PeerCodecError::FrameTooLarge);
    }
    if buf.len() < 4 + len {
        return Ok(None);
    }
    buf.advance(4);
    let body = buf.split_to(len);
    // Dispatch on the first byte: the frozen bootstrap frames carry a u32-LE
    // variant tag whose low byte is 0 (Hello) or 8 (ProxyHello); postcard
    // bodies start with the variant index as a varint, and the encoder never
    // emits variants 0 or 8 through postcard, so the spaces are disjoint.
    let msg = match body.first() {
        Some(&frozen::HELLO_TAG | &frozen::PROXY_HELLO_TAG) => frozen::decode(&body)
            .ok_or_else(|| PeerCodecError::Serde("malformed frozen bootstrap frame".into()))?,
        _ => match postcard::take_from_bytes(&body) {
            // Strict: a valid message followed by trailing bytes is a
            // malformed frame, not a message plus slack.
            Ok((msg, [])) => msg,
            Ok(_) => {
                return Err(PeerCodecError::Serde(
                    "trailing bytes after peer frame body".into(),
                ))
            }
            Err(e) => return Err(PeerCodecError::Serde(e.to_string())),
        },
    };
    Ok(Some(msg))
}

#[cfg(test)]
mod tests {
    use super::{
        decode, encode, encode_legacy, negotiate_proto, ForwardVerdict, PeerCodecError,
        PeerMessage, ReplicaEntryWire, RetainedWireEntry, SharedGroupWire, SharedMemberWire,
        WireAppProps, WireOrigin, MAX_FRAME, PROTO_AGREED_SETS, PROTO_FORWARD_REACHED,
        PROTO_INCOMPLETE_INTEREST, PROTO_MAX, PROTO_MESSAGE_ORIGIN, PROTO_MIN,
        PROTO_OWNERSHIP_DOMAIN, PROTO_PUBLISH_ORIGIN, PROTO_REPLICATION_FACTOR,
        PROTO_REPLICA_READ_PAGED, PROTO_RULE_STATE, PROTO_SHARED_LANE_FULL,
        REFUSAL_SHARED_LANE_FULL, REFUSAL_SHARED_MEMBER_GONE, STATE_PARTS,
    };
    use bytes::BytesMut;

    fn roundtrip(msg: &PeerMessage) {
        let mut out = Vec::new();
        encode(msg, &mut out).unwrap();
        let mut buf = BytesMut::from(&out[..]);
        assert_eq!(decode(&mut buf).unwrap().as_ref(), Some(msg));
        assert!(buf.is_empty());

        // The in-place encoder must be BYTE-IDENTICAL to the one it replaced.
        // This is a wire format: a peer running the previous build has to decode
        // these bytes during a rolling upgrade. Asserting against the old
        // implementation is stronger than the round-trip above, which would still
        // pass if encode and decode changed together.
        //
        // Every variant `roundtrips_all_variants` constructs is checked here for
        // free, which is why the assertion lives in this helper rather than in a
        // test of its own.
        let mut legacy = Vec::new();
        encode_legacy(msg, &mut legacy).unwrap();
        assert_eq!(
            out, legacy,
            "in-place encoding changed the bytes for {msg:?}"
        );

        // Appending into a NON-EMPTY buffer must not disturb what is already there
        // and must produce the same frame — the property batching depends on.
        let mut batched = vec![0xAA, 0xBB, 0xCC];
        encode(msg, &mut batched).unwrap();
        assert_eq!(&batched[..3], &[0xAA, 0xBB, 0xCC], "prefix was disturbed");
        assert_eq!(&batched[3..], &out[..], "framing differed mid-buffer");
    }

    // One roundtrip per wire variant — the length tracks the enum, not complexity.
    #[allow(clippy::too_many_lines)]
    #[test]
    fn roundtrips_all_variants() {
        roundtrip(&PeerMessage::Hello {
            node_id: "node-a".into(),
            proto_min: PROTO_MIN,
            proto_max: PROTO_MAX,
        });
        roundtrip(&PeerMessage::Interest {
            filters: vec!["a/#".into(), "b/+/c".into()],
        });
        roundtrip(&PeerMessage::IncompleteInterest {
            filters: vec!["a/#".into(), "b/+/c".into()],
        });
        roundtrip(&PeerMessage::Publish {
            topic: "sensors/temp".into(),
            payload: b"21.5C".to_vec(),
            qos: 1,
            retain: false,
            message_expiry: Some(30),
            app: WireAppProps {
                payload_format: Some(1),
                content_type: Some("text/plain".into()),
                response_topic: Some("resp/x".into()),
                correlation_data: Some(b"\x00corr".to_vec()),
                user_properties: vec![("trace".into(), "abc".into()), ("hop".into(), "1".into())],
            },
        });
        roundtrip(&PeerMessage::SharedInterest {
            groups: vec![SharedGroupWire {
                group: "grp".into(),
                filter: "t/+".into(),
                members: vec![
                    SharedMemberWire {
                        client: "c1".into(),
                        qos: 1,
                        online: true,
                    },
                    SharedMemberWire {
                        client: "c2".into(),
                        qos: 0,
                        online: false,
                    },
                ],
            }],
        });
        roundtrip(&PeerMessage::SharedDeliver {
            client: "c1".into(),
            topic: "t/x".into(),
            payload: b"hi".to_vec(),
            qos: 2,
            message_expiry: None,
            app: WireAppProps {
                user_properties: vec![("k".into(), "v".into())],
                ..Default::default()
            },
        });
        roundtrip(&PeerMessage::RetainedSnapshot {
            messages: vec![
                RetainedWireEntry {
                    topic: "t/a".into(),
                    payload: b"v".to_vec(),
                    qos: 1,
                    epoch: 7,
                    offset: 42,
                    expires_at: Some(1_755_000_000),
                    props: WireAppProps {
                        content_type: Some("application/cbor".into()),
                        user_properties: vec![("origin".into(), "n1".into())],
                        ..Default::default()
                    },
                },
                RetainedWireEntry {
                    topic: "$SYS/x".into(),
                    payload: b"w".to_vec(),
                    ..Default::default()
                },
                RetainedWireEntry {
                    topic: "t/cleared".into(), // a committed clear
                    epoch: 7,
                    offset: 43,
                    ..Default::default()
                },
            ],
        });
        roundtrip(&PeerMessage::RetainedDigest {
            count: 42,
            hash: 0xdead_beef_cafe_f00d,
            value_hash: 0x0123_4567_89ab_cdef,
        });
        roundtrip(&PeerMessage::RetainedRequest);
        roundtrip(&PeerMessage::ProxyHello {
            identity: Some("device-7".into()),
            via: Some("node-a".into()),
        });
        roundtrip(&PeerMessage::ProxyHello {
            identity: None,
            via: None,
        });
        roundtrip(&PeerMessage::Replicate {
            req_id: 42,
            epoch: 7,
            op: crate::cluster_log::ReplOp::Append {
                key: "client-x".into(),
                offset: 3,
                seq: 3,
                record: b"payload".to_vec(),
            },
            queued: crate::peer::Queued::default(),
        });
        roundtrip(&PeerMessage::ReplicateAck {
            req_id: 42,
            accepted: true,
            queued: crate::peer::Queued::default(),
        });
        roundtrip(&PeerMessage::RaftRpc {
            req_id: 7,
            payload: vec![1, 2, 3, 4],
        });
        roundtrip(&PeerMessage::RaftRpcReply {
            req_id: 7,
            payload: vec![9, 8, 7],
        });
        roundtrip(&PeerMessage::ReplicaRead {
            req_id: 3,
            key: "q/client-x".into(),
        });
        roundtrip(&PeerMessage::ReplicaReadReply {
            req_id: 3,
            watermark: 4,
            complete: true,
            entries: vec![
                ReplicaEntryWire {
                    offset: 1,
                    epoch: 7,
                    seq: 1,
                    record: vec![1, 2],
                },
                ReplicaEntryWire {
                    offset: 2,
                    epoch: 7,
                    seq: 2,
                    record: vec![3, 4],
                },
            ],
        });
        roundtrip(&PeerMessage::RetainedCommit {
            topic: "dev/1/state".into(),
            payload: b"open".to_vec(),
            qos: 1,
            props: WireAppProps {
                payload_format: Some(1),
                content_type: Some("application/json".into()),
                ..Default::default()
            },
            seq: 9,
            expires_at: Some(1_755_000_000),
        });
        roundtrip(&PeerMessage::RetainedCommit {
            topic: "dev/1/state".into(),
            payload: Vec::new(), // a clear (versioned tombstone)
            qos: 0,
            props: WireAppProps::default(),
            seq: 10,
            expires_at: None,
        });
        roundtrip(&PeerMessage::RetainedCommitAck {
            seq: 9,
            token: Some((7, 42)),
        });
        roundtrip(&PeerMessage::RetainedCommitAck {
            seq: 10,
            token: None, // NACK: not the owner, re-route
        });
        roundtrip(&PeerMessage::RetainedUpdate {
            topic: "dev/1/state".into(),
            payload: b"open".to_vec(),
            qos: 1,
            epoch: 7,
            offset: 42,
            props: WireAppProps {
                response_topic: Some("replies/dev1".into()),
                correlation_data: Some(vec![1, 2]),
                ..Default::default()
            },
            expires_at: Some(1_755_000_000),
        });
        roundtrip(&PeerMessage::RetainedUpdate {
            topic: "dev/1/state".into(),
            payload: Vec::new(), // a committed clear
            qos: 0,
            epoch: 7,
            offset: 43,
            props: WireAppProps::default(),
            expires_at: None,
        });
    }

    /// 0041-T12 / issue #238 — the proto-7 additive frames, and the guard that they
    /// were APPENDED rather than inserted.
    ///
    /// postcard tags struct variants by position, so an inserted variant silently
    /// re-tags every later frame: two builds would both announce `(6, 7)`, negotiate
    /// 7, and then misread every frame after the insertion point with no handshake
    /// signal at all. `PROTO_MIN` cannot catch that class, so the byte is pinned.
    #[test]
    fn publish_verdict_and_shared_deliver_acked_roundtrip_at_stable_variant_indices() {
        for verdict in [
            ForwardVerdict::Stored,
            ForwardVerdict::Refused { code: 1 },
            ForwardVerdict::Refused { code: 0xFFFF },
            ForwardVerdict::Failed,
            ForwardVerdict::Reached,
        ] {
            roundtrip(&PeerMessage::PublishVerdict { seq: 9, verdict });
        }
        roundtrip(&PeerMessage::SharedDeliverAcked {
            seq: 4,
            client: "c1".into(),
            topic: "t/x".into(),
            payload: b"hi".to_vec(),
            qos: 1,
            message_expiry: Some(30),
            app: WireAppProps {
                user_properties: vec![("k".into(), "v".into())],
                ..Default::default()
            },
        });

        // The postcard variant tag is the first body byte for every index < 128.
        let tag = |msg: &PeerMessage| {
            let mut out = Vec::new();
            encode(msg, &mut out).unwrap();
            out[4] // after the u32 length prefix
        };
        // Pinned: existing frames keep the indices they shipped with...
        assert_eq!(
            tag(&PeerMessage::Publish {
                topic: "t".into(),
                payload: Vec::new(),
                qos: 0,
                retain: false,
                message_expiry: None,
                app: WireAppProps::default(),
            }),
            2
        );
        assert_eq!(
            tag(&PeerMessage::SharedDeliver {
                client: "c".into(),
                topic: "t".into(),
                payload: Vec::new(),
                qos: 0,
                message_expiry: None,
                app: WireAppProps::default(),
            }),
            7
        );
        assert_eq!(
            tag(&PeerMessage::PublishAcked {
                seq: 1,
                topic: "t".into(),
                payload: Vec::new(),
                qos: 0,
                retain: false,
                message_expiry: None,
                app: WireAppProps::default(),
            }),
            18
        );
        assert_eq!(tag(&PeerMessage::PublishAck { seq: 1, ok: true }), 19);
        assert_eq!(
            tag(&PeerMessage::ReplicaCatchUpTo {
                key: "k".into(),
                target: "n".into(),
            }),
            23
        );
        // ...and the proto-7 additions are the two positions AFTER the last of them.
        assert_eq!(
            tag(&PeerMessage::PublishVerdict {
                seq: 1,
                verdict: ForwardVerdict::Stored,
            }),
            24
        );
        assert_eq!(
            tag(&PeerMessage::SharedDeliverAcked {
                seq: 1,
                client: "c".into(),
                topic: "t".into(),
                payload: Vec::new(),
                qos: 0,
                message_expiry: None,
                app: WireAppProps::default(),
            }),
            25
        );

        // Per-link gating is what makes the addition safe: a proto-6 peer negotiates
        // 6 and never sees a proto-7 frame. Asserted through THIS build's announced
        // range — not literal tuples — so reverting `PROTO_MAX` to 6 (losing the
        // verdict frames on every link) fails here rather than only in a live mesh.
        assert_eq!(negotiate_proto((PROTO_MIN, PROTO_MAX), (6, 6)), Some(6));
        assert_eq!(negotiate_proto((6, 6), (PROTO_MIN, PROTO_MAX)), Some(6));
        // A proto-7 peer (a pre-0073 build) negotiates 7 and keeps its verdict
        // frames; the capability marker only exists at 8.
        assert_eq!(negotiate_proto((PROTO_MIN, PROTO_MAX), (6, 7)), Some(7));
        // A proto-8 peer (a pre-0080 build) negotiates 8: it keeps the scale-out
        // capability, and is what holds the replication-factor commands back.
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (6, PROTO_OWNERSHIP_DOMAIN)),
            Some(PROTO_OWNERSHIP_DOMAIN),
            "a pre-0080 build keeps the proto-8 scale-out capability (ADR 0073)"
        );
    }

    /// #758: the proto-10 paged-read frames round-trip and are APPENDED after every
    /// earlier frame (a variant inserted anywhere else re-tags the frames after it).
    #[test]
    fn paged_replica_read_frames_roundtrip_at_appended_indices() {
        let from = PeerMessage::ReplicaReadFrom {
            req_id: 7,
            key: "q/c".into(),
            after: 41,
            max_bytes: 4 << 20,
        };
        let chunk = PeerMessage::ReplicaReadChunk {
            req_id: 7,
            watermark: 3,
            complete: true,
            entries: vec![ReplicaEntryWire {
                offset: 42,
                epoch: 5,
                seq: 1,
                record: b"r".to_vec(),
            }],
            more: false,
        };
        roundtrip(&from);
        roundtrip(&chunk);
        let tag = |msg: &PeerMessage| {
            let mut out = Vec::new();
            encode(msg, &mut out).unwrap();
            out[4]
        };
        assert_eq!(tag(&from), 26);
        assert_eq!(tag(&chunk), 27);

        // Gated per link: a proto-9 peer (a pre-#758 build) negotiates 9, keeping
        // the replication-factor commands and the one-frame read.
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (6, PROTO_REPLICATION_FACTOR)),
            Some(PROTO_REPLICATION_FACTOR),
            "a pre-#758 build keeps the proto-9 replication-factor capability (ADR 0080)"
        );
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (6, PROTO_REPLICA_READ_PAGED)),
            Some(PROTO_REPLICA_READ_PAGED),
            "a pre-#738 build keeps the proto-10 paged recovery read (#758)"
        );
    }

    /// Proto 11 (#738): `ForwardVerdict::Reached` is appended after `Failed`, so the
    /// three earlier verdicts keep their tags, and this build announces 11.
    #[test]
    fn the_reached_verdict_is_appended_and_announced_at_proto_11() {
        let tag = |v: ForwardVerdict| {
            let mut buf = Vec::new();
            encode(
                &PeerMessage::PublishVerdict { seq: 0, verdict: v },
                &mut buf,
            )
            .unwrap();
            // Frame: 4-byte length, the message tag, `seq` (a one-byte varint 0),
            // then the verdict's tag.
            buf[6]
        };
        assert_eq!(tag(ForwardVerdict::Stored), 0);
        assert_eq!(tag(ForwardVerdict::Failed), 2);
        assert_eq!(tag(ForwardVerdict::Reached), 3);
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (PROTO_MIN, PROTO_FORWARD_REACHED)),
            Some(PROTO_FORWARD_REACHED),
            "a pre-#784 build keeps the proto-11 reached verdict (#738)"
        );
    }

    /// Proto 12 (#784): the tagged forward round-trips, is APPENDED after every
    /// earlier frame, and this build announces 12 — while a proto-11 peer still
    /// negotiates 11 and is sent the untagged `PublishAcked`.
    #[test]
    fn the_tagged_forward_is_appended_and_announced_at_proto_12() {
        let msg = PeerMessage::PublishAckedTagged {
            seq: 9,
            origin: 0x7fff_0000_0001,
            replay: true,
            topic: "q/1".into(),
            payload: b"m".to_vec(),
            qos: 1,
            retain: false,
            message_expiry: Some(5),
            app: WireAppProps::default(),
        };
        roundtrip(&msg);
        let mut out = Vec::new();
        encode(&msg, &mut out).unwrap();
        assert_eq!(out[4], 28, "appended after ReplicaReadChunk (27)");
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (PROTO_MIN, PROTO_PUBLISH_ORIGIN)),
            Some(PROTO_PUBLISH_ORIGIN),
            "a pre-message-events build keeps the proto-12 tagged forward (#784)"
        );
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (PROTO_MIN, PROTO_FORWARD_REACHED)),
            Some(PROTO_FORWARD_REACHED)
        );
    }

    fn origin() -> WireOrigin {
        WireOrigin {
            id: 0x0006_5D7F_9D39_05CE_4259_0000_16A4_0002,
            clientid: "pub1".into(),
            username: Some("pubuser".into()),
            peer: Some("10.1.2.3:51000".parse().unwrap()),
            received_at_ms: 1_791_652_540_253,
            republished: false,
            republish_depth: 0,
        }
    }

    /// Each publish-carrying frame, with every field non-default.
    fn publish_carrying_frames() -> Vec<PeerMessage> {
        let app = WireAppProps {
            content_type: Some("application/json".into()),
            user_properties: vec![("k".into(), "v".into())],
            ..WireAppProps::default()
        };
        vec![
            PeerMessage::Publish {
                topic: "t/a".into(),
                payload: b"p".to_vec(),
                qos: 1,
                retain: true,
                message_expiry: Some(60),
                app: app.clone(),
            },
            PeerMessage::PublishAcked {
                seq: 7,
                topic: "t/a".into(),
                payload: b"p".to_vec(),
                qos: 2,
                retain: true,
                message_expiry: Some(60),
                app: app.clone(),
            },
            PeerMessage::PublishAckedTagged {
                seq: 8,
                origin: 99,
                replay: true,
                topic: "t/a".into(),
                payload: b"p".to_vec(),
                qos: 1,
                retain: true,
                message_expiry: Some(60),
                app: app.clone(),
            },
            PeerMessage::SharedDeliver {
                client: "m1".into(),
                topic: "t/a".into(),
                payload: b"p".to_vec(),
                qos: 1,
                message_expiry: Some(60),
                app: app.clone(),
            },
            PeerMessage::SharedDeliverAcked {
                seq: 9,
                client: "m1".into(),
                topic: "t/a".into(),
                payload: b"p".to_vec(),
                qos: 1,
                message_expiry: Some(60),
                app,
            },
        ]
    }

    /// Proto 13 (ADR 0083): the two message-event frames round-trip, are APPENDED
    /// after every earlier frame, and this build announces 13 — while a proto-12 peer
    /// still negotiates 12 and is sent neither.
    #[test]
    fn the_message_event_frames_are_appended_and_announced_at_proto_13() {
        let wanted = PeerMessage::MessageEvents { wanted: true };
        roundtrip(&wanted);
        roundtrip(&PeerMessage::MessageEvents { wanted: false });
        let mut out = Vec::new();
        encode(&wanted, &mut out).unwrap();
        assert_eq!(out[4], 29, "appended after PublishAckedTagged (28)");
        assert_eq!(&out[5..], [1], "one byte: wanted");

        let carried = publish_carrying_frames().remove(0).with_origin(origin());
        roundtrip(&carried);
        let mut out = Vec::new();
        encode(&carried, &mut out).unwrap();
        assert_eq!(out[4], 30, "appended after MessageEvents (29)");

        assert_eq!(PROTO_MESSAGE_ORIGIN, 13);
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (PROTO_MIN, PROTO_MESSAGE_ORIGIN)),
            Some(PROTO_MESSAGE_ORIGIN),
            "this build must still speak the proto-13 message-event frames"
        );
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (PROTO_MIN, PROTO_PUBLISH_ORIGIN)),
            Some(PROTO_PUBLISH_ORIGIN),
            "a proto-12 peer keeps negotiating 12"
        );
    }

    /// Proto 14 (ADR 0085): the four rule-state frames round-trip, are APPENDED after
    /// every earlier frame with their bytes pinned, and a proto-14 peer negotiates 14
    /// and with it the frames — while a proto-13 peer still negotiates 13 and is sent
    /// none of them.
    #[test]
    fn the_rule_state_frames_are_appended_and_announced_at_proto_14() {
        let keys = PeerMessage::StateKeys {
            namespace: "ns".into(),
            declaration: 0x0102,
            entries: vec![(b"k".to_vec(), vec![1, 2, 3]), (b"kk".to_vec(), Vec::new())],
        };
        roundtrip(&keys);
        let mut out = Vec::new();
        encode(&keys, &mut out).unwrap();
        assert_eq!(out[4], 31, "appended after OriginPublish (30)");
        assert_eq!(
            &out[5..],
            [2, b'n', b's', 0x82, 0x02, 2, 1, b'k', 3, 1, 2, 3, 2, b'k', b'k', 0],
            "a name, the fingerprint as a varint, then length-prefixed pairs"
        );

        let root = PeerMessage::StateDigest {
            namespace: "ns".into(),
            declaration: 1,
            root: 7,
            parts: Vec::new(),
        };
        roundtrip(&root);
        let mut out = Vec::new();
        encode(&root, &mut out).unwrap();
        assert_eq!(out[4], 32, "appended after StateKeys (31)");
        assert_eq!(&out[5..], [2, b'n', b's', 1, 7, 0]);
        roundtrip(&PeerMessage::StateDigest {
            namespace: "rule:r".into(),
            declaration: u64::MAX,
            root: u64::MAX,
            parts: vec![u64::MAX; STATE_PARTS],
        });

        let want = PeerMessage::StateWant {
            namespace: "ns".into(),
            declaration: 1,
            parts: vec![0b101, 0],
        };
        roundtrip(&want);
        let mut out = Vec::new();
        encode(&want, &mut out).unwrap();
        assert_eq!(out[4], 33, "appended after StateDigest (32)");
        assert_eq!(&out[5..], [2, b'n', b's', 1, 2, 5, 0]);

        let expiry = PeerMessage::StateExpiry {
            namespace: "ns".into(),
            declaration: 1,
            raises: true,
            swept: 300,
        };
        roundtrip(&expiry);
        let mut out = Vec::new();
        encode(&expiry, &mut out).unwrap();
        assert_eq!(out[4], 34, "appended after StateWant (33)");
        assert_eq!(
            &out[5..],
            [2, b'n', b's', 1, 1, 0xac, 0x02],
            "a name, the fingerprint, whether it raises, how far it has got"
        );
        roundtrip(&PeerMessage::StateExpiry {
            namespace: "rule:r".into(),
            declaration: u64::MAX,
            raises: false,
            swept: u64::MAX,
        });

        // The fuzz target's seeds (`fuzz/seeds/peer_decode`) are these frames, so that
        // it starts from inputs that reach them.
        for (seed, name) in [
            (
                &include_bytes!("../fuzz/seeds/peer_decode/state_keys.bin")[..],
                "StateKeys",
            ),
            (
                include_bytes!("../fuzz/seeds/peer_decode/state_digest_root.bin"),
                "StateDigest",
            ),
            (
                include_bytes!("../fuzz/seeds/peer_decode/state_digest_parts.bin"),
                "StateDigest",
            ),
            (
                include_bytes!("../fuzz/seeds/peer_decode/state_want.bin"),
                "StateWant",
            ),
            (
                include_bytes!("../fuzz/seeds/peer_decode/state_expiry.bin"),
                "StateExpiry",
            ),
        ] {
            let mut buf = BytesMut::from(seed);
            let frame = decode(&mut buf).unwrap().unwrap();
            assert!(buf.is_empty());
            assert!(format!("{frame:?}").starts_with(name), "{frame:?}");
        }

        assert_eq!(PROTO_RULE_STATE, 14);
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (PROTO_MIN, PROTO_RULE_STATE)),
            Some(PROTO_RULE_STATE),
            "a proto-14 peer keeps negotiating 14, and with it the rule-state frames"
        );
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (PROTO_MIN, PROTO_MESSAGE_ORIGIN)),
            Some(PROTO_MESSAGE_ORIGIN),
            "a proto-13 peer keeps negotiating 13"
        );
    }

    /// Every publish-carrying frame survives the trip through `OriginPublish` with
    /// every field intact, on the wire too; a frame that carries no publish is never
    /// wrapped, and a plain frame unwraps to itself.
    #[test]
    fn a_frame_carrying_its_origin_unwraps_to_the_same_frame() {
        for frame in publish_carrying_frames() {
            let carried = frame.clone().with_origin(origin());
            assert!(
                matches!(carried, PeerMessage::OriginPublish(_)),
                "{frame:?} was not wrapped"
            );
            let mut wire = BytesMut::new();
            let mut out = Vec::new();
            encode(&carried, &mut out).unwrap();
            wire.extend_from_slice(&out);
            let decoded = decode(&mut wire).unwrap().unwrap();
            assert_eq!(decoded.into_plain(), (frame.clone(), Some(origin())));
            assert_eq!(frame.clone().into_plain(), (frame, None));
        }
        let interest = PeerMessage::Interest {
            filters: vec!["a/#".into()],
        };
        assert_eq!(interest.clone().with_origin(origin()), interest);
    }

    /// An origin with nothing optional set round-trips too (no username, no address,
    /// a republished message).
    #[test]
    fn an_origin_without_a_username_or_an_address_round_trips() {
        let bare = WireOrigin {
            username: None,
            peer: None,
            republished: true,
            republish_depth: 3,
            ..origin()
        };
        let v6 = WireOrigin {
            peer: Some("[2001:db8::1]:1883".parse().unwrap()),
            ..origin()
        };
        for o in [bare, v6] {
            let frame = publish_carrying_frames().remove(3).with_origin(o.clone());
            let mut out = Vec::new();
            encode(&frame, &mut out).unwrap();
            let mut wire = BytesMut::from(&out[..]);
            let (_, got) = decode(&mut wire).unwrap().unwrap().into_plain();
            assert_eq!(got, Some(o));
        }
    }

    /// ADR 0038 T4: the two **frozen** frames' encodings, pinned byte for byte.
    /// `Hello` and `ProxyHello` are the bootstrap frames any two builds, of any
    /// versions, must exchange before a protocol is negotiated — if this test
    /// fails, the change is a cross-version wire break that no proto bump can
    /// carry, not something to fix by updating the expected bytes. (bincode
    /// encodes the enum variant *index*, so this also pins the rule that new
    /// frames are APPENDED to [`PeerMessage`], never inserted or reordered.)
    #[test]
    fn the_frozen_frames_encode_byte_for_byte_stably() {
        let mut hello = Vec::new();
        encode(
            &PeerMessage::Hello {
                node_id: "n1".into(),
                proto_min: 1,
                proto_max: 1,
            },
            &mut hello,
        )
        .unwrap();
        #[rustfmt::skip]
        let expected_hello = [
            0, 0, 0, 22,                          // frame length (u32 BE)
            0, 0, 0, 0,                           // variant index: Hello = 0
            2, 0, 0, 0, 0, 0, 0, 0, b'n', b'1',   // node_id (u64 LE len + bytes)
            1, 0, 0, 0,                           // proto_min (u32 LE)
            1, 0, 0, 0,                           // proto_max (u32 LE)
        ];
        assert_eq!(hello, expected_hello);

        let mut proxy = Vec::new();
        encode(
            &PeerMessage::ProxyHello {
                identity: Some("client-a".into()),
                via: Some("node-b".into()),
            },
            &mut proxy,
        )
        .unwrap();
        #[rustfmt::skip]
        let expected_proxy = [
            0, 0, 0, 36,                          // frame length (u32 BE)
            8, 0, 0, 0,                           // variant index: ProxyHello = 8
            1,                                    // identity: Some
            8, 0, 0, 0, 0, 0, 0, 0,               // identity length (u64 LE)
            b'c', b'l', b'i', b'e', b'n', b't', b'-', b'a',
            1,                                    // via: Some
            6, 0, 0, 0, 0, 0, 0, 0,               // via length (u64 LE)
            b'n', b'o', b'd', b'e', b'-', b'b',
        ];
        assert_eq!(proxy, expected_proxy);
    }

    /// A frozen-layout frame that lies about an inner length (a `node_id`
    /// length larger than the remaining body) is rejected as malformed —
    /// never an over-read or a panic (ADR 0052 strict decoders).
    #[test]
    fn a_frozen_frame_with_a_lying_inner_length_is_rejected() {
        #[rustfmt::skip]
        let mut lying = BytesMut::from(&[
            0, 0, 0, 14,                              // frame length (u32 BE)
            0, 0, 0, 0,                               // variant tag: Hello
            255, 0, 0, 0, 0, 0, 0, 0, b'n', b'1',     // node_id CLAIMS 255 bytes
        ][..]);
        assert!(matches!(decode(&mut lying), Err(PeerCodecError::Serde(_))));

        // A frozen body with valid fields but trailing garbage is also malformed.
        let mut trailing = Vec::new();
        encode(
            &PeerMessage::Hello {
                node_id: "n1".into(),
                proto_min: 1,
                proto_max: 1,
            },
            &mut trailing,
        )
        .unwrap();
        let body_len = trailing.len() - 4;
        trailing.push(0xAA); // one byte past the pinned layout
        trailing[..4].copy_from_slice(&u32::try_from(body_len + 1).unwrap().to_be_bytes());
        let mut buf = BytesMut::from(&trailing[..]);
        assert!(matches!(decode(&mut buf), Err(PeerCodecError::Serde(_))));
    }

    /// Trailing bytes after a valid postcard body are a malformed frame
    /// (ADR 0052): the decoder consumes the body exactly or rejects it.
    #[test]
    fn trailing_bytes_after_a_postcard_body_are_rejected() {
        let mut out = Vec::new();
        encode(&PeerMessage::RetainedRequest, &mut out).unwrap();
        let body_len = out.len() - 4;
        out.push(0x00);
        out[..4].copy_from_slice(&u32::try_from(body_len + 1).unwrap().to_be_bytes());
        let mut buf = BytesMut::from(&out[..]);
        assert!(matches!(decode(&mut buf), Err(PeerCodecError::Serde(_))));
    }

    /// Proto 15 (issue #1219) adds a refusal code and nothing else. The code is a
    /// value of a field every proto ≥ 7 build decodes, so the frame's bytes are the
    /// proto-7 frame's; the number is what tells a build that re-selects on the code
    /// from v1.3.0, which speaks 14 and would withhold on it.
    #[test]
    fn the_lane_full_refusal_is_announced_at_proto_15_with_no_new_frame() {
        assert_eq!(REFUSAL_SHARED_LANE_FULL, 4);
        assert_ne!(REFUSAL_SHARED_LANE_FULL, REFUSAL_SHARED_MEMBER_GONE);
        assert_eq!(PROTO_SHARED_LANE_FULL, 15);
        assert!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (PROTO_MIN, PROTO_MAX))
                >= Some(PROTO_SHARED_LANE_FULL),
            "this build must announce that it re-selects on the lane-full refusal"
        );
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (PROTO_MIN, PROTO_SHARED_LANE_FULL)),
            Some(PROTO_SHARED_LANE_FULL),
            "a main-15 peer keeps negotiating 15"
        );
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (PROTO_MIN, PROTO_RULE_STATE)),
            Some(PROTO_RULE_STATE),
            "a v1.3.0 peer keeps negotiating 14"
        );
        let refusal = PeerMessage::PublishVerdict {
            seq: 0,
            verdict: ForwardVerdict::Refused {
                code: REFUSAL_SHARED_LANE_FULL,
            },
        };
        roundtrip(&refusal);
        let bytes = |m: &PeerMessage| {
            let mut buf = Vec::new();
            encode(m, &mut buf).unwrap();
            buf
        };
        let brownout = bytes(&PeerMessage::PublishVerdict {
            seq: 0,
            verdict: ForwardVerdict::Refused { code: 1 },
        });
        let lane_full = bytes(&refusal);
        // Same frame, same verdict tag; only the code's one byte differs.
        assert_eq!(lane_full.len(), brownout.len());
        assert_eq!(lane_full[..7], brownout[..7]);
        assert_eq!((brownout[7], lane_full[7]), (1, 4));
        assert_eq!(lane_full[8..], brownout[8..]);
    }

    /// Proto 17 (ADR 0094) appends the read that carries a copy's facts and its reply,
    /// at 36 and 37, after `IncompleteInterest`: every older frame keeps its bytes.
    /// A build that does not know them ends the link on either, so they are sent
    /// only on a link that negotiated 17.
    #[test]
    fn the_vouched_read_is_appended_at_36_and_37() {
        let ask = PeerMessage::ReplicaReadVouched {
            req_id: 7,
            key: "q/k".into(),
            after: 3,
            max_bytes: 4096,
        };
        let answer = PeerMessage::ReplicaReadVouchedChunk {
            req_id: 7,
            watermark: 3,
            gap_free: true,
            entries: vec![ReplicaEntryWire {
                offset: 4,
                epoch: 9,
                seq: 2,
                record: b"m".to_vec(),
            }],
            more: false,
            filled: true,
            start: 5,
            stamp: vec!["a".into(), "b".into()],
        };
        roundtrip(&ask);
        roundtrip(&answer);
        let bytes = |frame: &PeerMessage| {
            let mut out = Vec::new();
            encode(frame, &mut out).unwrap();
            out[4..].to_vec()
        };
        assert_eq!(bytes(&ask), [36, 7, 3, b'q', b'/', b'k', 3, 0x80, 0x20]);
        assert_eq!(
            bytes(&answer),
            [37, 7, 3, 1, 1, 4, 9, 2, 1, b'm', 0, 1, 5, 2, 1, b'a', 1, b'b']
        );
        // The fuzz target's seed for it (`fuzz/seeds/peer_decode`) is the request.
        let mut seed =
            BytesMut::from(&include_bytes!("../fuzz/seeds/peer_decode/vouched_read.bin")[..]);
        assert_eq!(decode(&mut seed).unwrap(), Some(ask));
        assert!(seed.is_empty());
    }

    /// Proto 17 (ADR 0094) also appends the listing of a group's keys and its reply,
    /// at 38 and 39, after the read that carries a copy's facts: every older frame
    /// keeps its bytes. They are sent only on a link that negotiated 17.
    #[test]
    fn the_group_listing_is_appended_at_38_and_39() {
        let ask = PeerMessage::ReplicaGroupKeys {
            req_id: 7,
            group: 3,
            after: "q/k".into(),
            max_bytes: 4096,
        };
        let answer = PeerMessage::ReplicaGroupKeysReply {
            req_id: 7,
            keys: vec!["q/a".into(), "q/b".into()],
            next: Some("q/b".into()),
            filled: true,
            start: 5,
            stamp: vec!["a".into(), "b".into()],
        };
        let last = PeerMessage::ReplicaGroupKeysReply {
            req_id: 8,
            keys: Vec::new(),
            next: None,
            filled: false,
            start: 0,
            stamp: Vec::new(),
        };
        let bytes = |frame: &PeerMessage| {
            roundtrip(frame);
            let mut out = Vec::new();
            encode(frame, &mut out).unwrap();
            out[4..].to_vec()
        };
        assert_eq!(bytes(&ask), [38, 7, 3, 3, b'q', b'/', b'k', 0x80, 0x20]);
        let (a, b) = ([3, b'q', b'/', b'a'], [3, b'q', b'/', b'b']);
        let mut expected = vec![39, 7, 2];
        expected.extend(a.iter().chain(&b));
        expected.push(1);
        expected.extend(b);
        expected.extend([1, 5, 2, 1, b'a', 1, b'b']);
        assert_eq!(bytes(&answer), expected);
        assert_eq!(bytes(&last), [39, 8, 0, 0, 0, 0, 0]);
        // The fuzz target's seed for it (`fuzz/seeds/peer_decode`) is the request.
        let mut seed =
            BytesMut::from(&include_bytes!("../fuzz/seeds/peer_decode/group_keys.bin")[..]);
        assert_eq!(decode(&mut seed).unwrap(), Some(ask));
        assert!(seed.is_empty());
    }

    /// No build offers proto 17 yet: it is the version after the newest one a link
    /// can negotiate, and a link with a node that offers it settles on 16.
    #[test]
    fn proto_17_is_not_offered_yet() {
        assert_eq!(PROTO_AGREED_SETS, PROTO_MAX + 1);
        let ours = (PROTO_MIN, PROTO_MAX);
        assert_eq!(
            negotiate_proto(ours, (PROTO_MIN, PROTO_AGREED_SETS)),
            Some(16)
        );
        assert_eq!(negotiate_proto(ours, ours), Some(16));
    }

    /// Proto 16 (stress seed 6) appends one frame, `IncompleteInterest`, after
    /// `StateExpiry`: postcard tags a variant by its index, so appending is what keeps
    /// every older frame's bytes. Builds speaking 15 (main before this change) or 14
    /// (v1.3.0) decode strictly and would end the link on index 35, so the frame is
    /// only ever put on a link that negotiated 16.
    #[test]
    fn incomplete_interest_is_appended_at_index_35_under_proto_16() {
        let frame = PeerMessage::IncompleteInterest {
            filters: vec!["st/6/1".into()],
        };
        roundtrip(&frame);
        roundtrip(&PeerMessage::IncompleteInterest { filters: vec![] });
        let mut out = Vec::new();
        encode(&frame, &mut out).unwrap();
        assert_eq!(out[4], 35, "appended after StateExpiry (34)");
        assert_eq!(&out[5..], [1, 6, b's', b't', b'/', b'6', b'/', b'1']);
        // Same body as the complete frame, under the next tag.
        let mut complete = Vec::new();
        encode(
            &PeerMessage::Interest {
                filters: vec!["st/6/1".into()],
            },
            &mut complete,
        )
        .unwrap();
        assert_eq!(complete[5..], out[5..]);
        // The fuzz target's seed for it (`fuzz/seeds/peer_decode`) is this frame.
        let mut seed = BytesMut::from(
            &include_bytes!("../fuzz/seeds/peer_decode/incomplete_interest.bin")[..],
        );
        assert_eq!(
            decode(&mut seed).unwrap(),
            Some(PeerMessage::IncompleteInterest {
                filters: vec!["st/#".into()]
            })
        );
        assert!(seed.is_empty());

        assert_eq!(PROTO_INCOMPLETE_INTEREST, 16);
        assert_eq!(PROTO_MAX, PROTO_INCOMPLETE_INTEREST);
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (PROTO_MIN, PROTO_MAX)),
            Some(PROTO_INCOMPLETE_INTEREST)
        );
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (PROTO_MIN, PROTO_SHARED_LANE_FULL)),
            Some(15),
            "a main-15 peer negotiates 15 and is never sent the frame"
        );
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (PROTO_MIN, PROTO_RULE_STATE)),
            Some(14),
            "a v1.3.0 peer negotiates 14 and is never sent the frame"
        );
    }

    /// ADR 0038: version negotiation picks the newest version both sides speak,
    /// and disjoint ranges yield `None` — the caller rejects the link, fail closed.
    #[test]
    fn proto_negotiation_picks_the_newest_common_version_or_rejects() {
        // Identical single-version builds (today's fleet).
        assert_eq!(negotiate_proto((1, 1), (1, 1)), Some(1));
        // Overlapping ranges: newest common wins.
        assert_eq!(negotiate_proto((1, 3), (2, 5)), Some(3));
        assert_eq!(negotiate_proto((2, 5), (1, 3)), Some(3));
        // Touching at one version.
        assert_eq!(negotiate_proto((1, 2), (2, 4)), Some(2));
        // Disjoint: an old build meets a too-new build (or vice versa).
        assert_eq!(negotiate_proto((1, 1), (2, 3)), None);
        assert_eq!(negotiate_proto((4, 6), (1, 3)), None);
        // This build's own constants form a valid range.
        assert_eq!(
            negotiate_proto((PROTO_MIN, PROTO_MAX), (PROTO_MIN, PROTO_MAX)),
            Some(PROTO_MAX)
        );
    }

    /// The frame bound is enforced on the SENDING side (0014-T8): a message that
    /// would exceed [`MAX_FRAME`] fails `encode` instead of being written and
    /// killing the link at the receiver.
    #[test]
    fn an_oversized_frame_is_rejected_at_encode() {
        let msg = PeerMessage::RetainedSnapshot {
            messages: vec![RetainedWireEntry {
                topic: "t".into(),
                payload: vec![0u8; MAX_FRAME + 1],
                ..Default::default()
            }],
        };
        let mut out = Vec::new();
        assert!(matches!(
            encode(&msg, &mut out),
            Err(PeerCodecError::FrameTooLarge)
        ));
        assert!(
            out.is_empty(),
            "nothing may be emitted for a rejected frame"
        );
    }

    #[test]
    fn partial_frame_returns_none() {
        let mut out = Vec::new();
        encode(
            &PeerMessage::Hello {
                node_id: "x".into(),
                proto_min: PROTO_MIN,
                proto_max: PROTO_MAX,
            },
            &mut out,
        )
        .unwrap();
        let mut buf = BytesMut::new();
        for &b in &out[..out.len() - 1] {
            buf.extend_from_slice(&[b]);
            assert_eq!(decode(&mut buf).unwrap(), None);
        }
        buf.extend_from_slice(&[out[out.len() - 1]]);
        assert!(decode(&mut buf).unwrap().is_some());
    }

    #[test]
    fn two_frames_in_one_buffer() {
        let mut out = Vec::new();
        encode(
            &PeerMessage::Hello {
                node_id: "a".into(),
                proto_min: PROTO_MIN,
                proto_max: PROTO_MAX,
            },
            &mut out,
        )
        .unwrap();
        encode(
            &PeerMessage::Publish {
                topic: "t".into(),
                payload: vec![1, 2, 3],
                qos: 0,
                retain: false,
                message_expiry: None,
                app: WireAppProps::default(),
            },
            &mut out,
        )
        .unwrap();
        let mut buf = BytesMut::from(&out[..]);
        assert!(matches!(
            decode(&mut buf).unwrap(),
            Some(PeerMessage::Hello { .. })
        ));
        assert!(matches!(
            decode(&mut buf).unwrap(),
            Some(PeerMessage::Publish { .. })
        ));
        assert_eq!(decode(&mut buf).unwrap(), None);
    }

    /// `Queued::sampled` stamps the first frame on a thread (a lone durable publish
    /// still feeds both stages), then about one in 16 at random: never a fixed
    /// stride, which an append's back-to-back per-follower fan-out could alias
    /// onto the same link every time (#662).
    #[test]
    fn queued_sampling_stamps_the_first_then_about_one_in_16_without_a_stride() {
        // A fresh thread, so this is its first call whatever ran before.
        std::thread::spawn(|| {
            assert!(
                super::Queued::sampled().stamped_at().is_some(),
                "the first call on a thread must be stamped"
            );
            let calls = 16_000u32;
            let (mut even, mut odd) = (0u32, 0u32);
            for i in 0..calls {
                if super::Queued::sampled().stamped_at().is_some() {
                    if i % 2 == 0 {
                        even += 1;
                    } else {
                        odd += 1;
                    }
                }
            }
            let stamped = even + odd;
            assert!(
                (calls / 32..=calls / 8).contains(&stamped),
                "{stamped} of {calls} stamped, want about 1 in 16"
            );
            assert!(
                even > 0 && odd > 0,
                "stamps fell on one parity only (even {even}, odd {odd}): a stride"
            );
        })
        .join()
        .unwrap();
    }
}
