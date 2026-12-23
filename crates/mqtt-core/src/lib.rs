//! Broker core domain logic: client sessions, the subscription tree, retained
//! message store, and `QoS` delivery state machines.
//!
//! This crate is transport- and storage-agnostic. State backends are injected via
//! traits (see [`mqtt-storage`](../mqtt_storage)) so the same core runs single-node,
//! embedded, or clustered without change.

pub use mqtt_codec::QoS;

pub mod filter_index;
pub mod subscriptions;
pub use subscriptions::SubscriptionTable;

pub mod shared;
pub use shared::{
    is_shared_filter, parse_shared, SharedGroup, SharedGroupPresence, SharedSubscriptionTable,
};

pub mod secrets;
pub use secrets::read_secret_file;

pub mod retry;
pub use retry::Backoff;

/// Lowercase hex encoding of `bytes` (std-only; the workspace has no `hex` crate
/// by design). The shared formatter under every digest/fingerprint rendered as
/// hex — the hashing itself stays with the caller so this crate takes no crypto
/// dependency.
#[must_use]
pub fn hex_lower(bytes: &[u8]) -> String {
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
            use std::fmt::Write;
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// A normalized topic name (no wildcards) as published.
pub type TopicName = String;

/// A map keyed by a client id, a node id, a filter or a topic level, hashed with a keyed
/// fast hasher (ADR 0092 T3). SipHash-1-3 on those keys was 10% of the hub task's time,
/// a dozen lookups per message; `ahash` seeds every map at construction, so a client
/// that chooses its id cannot predict its bucket.
pub type FastMap<K, V> = std::collections::HashMap<K, V, ahash::RandomState>;
/// The set form of [`FastMap`].
pub type FastSet<K> = std::collections::HashSet<K, ahash::RandomState>;

/// A topic filter that may contain `+` (single level) or `#` (multi level) wildcards.
pub type TopicFilter = String;

/// An **interned** topic filter: one allocation per distinct filter, shared by the
/// subscription table's key, the match trie's terminal, and every per-client
/// subscription record that names it.
///
/// The same reasoning as [`ClientId`] (issue #446), applied to the other string the
/// hot path clones constantly. A filter previously cost one `String` in `by_filter`,
/// a second in the trie terminal, and one more per subscribing client; at fleet scale
/// — millions of devices on a handful of filter shapes — those copies dominate.
///
/// **Never compare these with `Arc::ptr_eq`.** Interning is best-effort: two `Arc`s
/// with equal contents can legitimately coexist (a filter re-interned while the last
/// subscriber was being removed), so equality is always by value.
pub type FilterKey = std::sync::Arc<str>;

/// Stable identifier for a connected client.
///
/// Interned as `Arc<str>` (issue #446): the id is cloned on nearly every hot-path
/// map touch (inflight table, subscription sets, per-delivery bookkeeping), and an
/// `Arc<str>` clone is a refcount bump rather than a string allocation. `Arc<str>`
/// hashes and orders by its `str` content exactly as `String` does, so map keys and
/// on-disk keys derived from it are byte-identical — no schema change.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ClientId(pub std::sync::Arc<str>);

impl ClientId {
    /// The id as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<String> for ClientId {
    fn from(s: String) -> Self {
        ClientId(std::sync::Arc::from(s))
    }
}

impl From<&str> for ClientId {
    fn from(s: &str) -> Self {
        ClientId(std::sync::Arc::from(s))
    }
}

impl std::fmt::Display for ClientId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// A subscription request from a client.
#[derive(Debug, Clone)]
pub struct Subscription {
    /// The topic filter to match published messages against.
    pub filter: TopicFilter,
    /// Maximum `QoS` the broker may use to deliver matching messages.
    pub max_qos: QoS,
    /// MQTT 5 no-local: do not echo a client's own publications back to it.
    pub no_local: bool,
    /// The MQTT 5 Subscription Identifier this subscription was made with, if any
    /// (issue #266, §3.8.2.1.2). Survives reconnect as session state (§4.1);
    /// `None` = the subscription carries no id and deliveries attach no property.
    pub sub_id: Option<u32>,
}

/// The MQTT 5 **application properties** a publisher sets that the broker forwards to
/// subscribers unaltered (ADR 0030): the message-level properties that are part of the
/// Application Message, not connection- or subscription-scoped (Topic Alias / Subscription
/// Identifier are excluded; Message Expiry is handled separately for its decrement). Empty
/// for v3.1.1 / a publish without any.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AppProperties {
    /// `0x01` Payload Format Indicator (0 = bytes, 1 = UTF-8).
    pub payload_format: Option<u8>,
    /// `0x03` Content Type (a MIME-ish description of the payload).
    pub content_type: Option<String>,
    /// `0x08` Response Topic (request/response).
    pub response_topic: Option<String>,
    /// `0x09` Correlation Data (opaque request/response correlation token).
    pub correlation_data: Option<bytes::Bytes>,
    /// User Properties, in wire order (`0x26`, repeatable).
    pub user_properties: Vec<(String, String)>,
    /// Who published the message ([`Origin`]), carried with it for the rule engine's
    /// message events (ADR 0083). Not an MQTT property and never on a client's wire:
    /// it rides here because this block is what travels with a message through every
    /// delivery path. `None` unless a rule somewhere in the cluster selects a message
    /// event, so a broker without such rules never allocates one.
    pub origin: Option<std::sync::Arc<Origin>>,
}

/// Who published a message and when, as the rule engine's message events report it
/// (`$events/message/delivered`, `acked`, `dropped`, `delivery_dropped`; ADR 0083):
/// EMQX's message `id`, `from`, and its `username`/`peerhost` headers and `timestamp`.
///
/// One allocation per publish, shared by every delivery of it, made only while a rule
/// selects one of those events on this node or a peer asked for it. It is kept in
/// memory with the message — in the in-flight table, the flow-control backlog, the
/// in-memory offline queue and retained store — but is not part of the durable record:
/// a message read back from disk has none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Origin {
    /// The message id: 128 bits, unique per publish. Rendered as 32 hex digits.
    pub id: u128,
    /// The publisher's client id (for a rule's republish, the rule's id).
    pub clientid: String,
    /// The publisher's CONNECT username, when it sent one.
    pub username: Option<String>,
    /// The publisher's address, when its listener knew it.
    pub peer: Option<std::net::SocketAddr>,
    /// When the broker received the publish, milliseconds since the Unix epoch.
    pub received_at_ms: i64,
    /// Whether a rule republished it: `clientid` is then that rule's id (EMQX's
    /// `republish_by` header), and that rule does not republish again from an event
    /// about it.
    pub republished: bool,
    /// How many republishes the message is from the publish, Will or event that
    /// started its chain, events about it included: what stops rules that republish
    /// into each other through the message events.
    pub republish_depth: u32,
}

impl AppProperties {
    /// The bytes this property block contributes to a byte-based queue bound
    /// (issue #241): the sum of the payload-carrying halves, with no per-property
    /// wire framing.
    ///
    /// These bytes are **publisher-controlled and forwarded verbatim** (ADR 0030), so a
    /// byte cap that counted only the PUBLISH payload could be evaded by a factor of
    /// hundreds — a 20-byte payload with 8 KiB of user properties is 8 KiB of resident
    /// memory. Deliberately **not** the encoded property-block length: the encoding is
    /// version-dependent, and one queued message is delivered to subscribers on
    /// different protocol versions, so "the encoded size" is not a property of the
    /// queued entry at all. The single definition every byte bound shares — one
    /// definition is how a RAM cap and a future disk cap stay able to agree about the
    /// same message.
    #[must_use]
    pub fn accounted_bytes(&self) -> usize {
        usize::from(self.payload_format.is_some())
            + self.content_type.as_ref().map_or(0, String::len)
            + self.response_topic.as_ref().map_or(0, String::len)
            + self.correlation_data.as_ref().map_or(0, bytes::Bytes::len)
            + self
                .user_properties
                .iter()
                .map(|(k, v)| k.len() + v.len())
                .sum::<usize>()
    }

    /// Whether there is nothing here to carry: no forwardable application property (the
    /// common case) and no [`Origin`].
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.payload_format.is_none()
            && self.content_type.is_none()
            && self.response_topic.is_none()
            && self.correlation_data.is_none()
            && self.user_properties.is_empty()
            && self.origin.is_none()
    }
}

/// A message in flight through the broker.
#[derive(Debug, Clone)]
pub struct Message {
    /// Destination topic (no wildcards).
    pub topic: TopicName,
    /// Opaque application payload.
    pub payload: bytes::Bytes,
    /// Delivery `QoS`.
    pub qos: QoS,
    /// Whether the broker should retain this message for the topic.
    pub retain: bool,
    /// The publisher's forwardable MQTT 5 application properties (ADR 0030).
    pub app: AppProperties,
    /// Absolute expiry deadline (Unix epoch seconds), from the publisher's MQTT 5
    /// Message Expiry Interval (issue #227). `None` = never expires (every v3.1.1
    /// publish). Stored with a retained copy so the value is deleted — cluster-wide,
    /// by the same absolute instant — once the interval passes, and so a replay can
    /// send the REMAINING interval as [MQTT-3.3.2-6] requires. Stores persist it;
    /// judging it against a clock is the broker's job, not the store's.
    pub expires_at: Option<u64>,
}

impl Message {
    /// A message with no application properties — the common constructor for internally
    /// generated messages (retained reconstructions, tests) that carry none.
    #[must_use]
    pub fn new(topic: TopicName, payload: bytes::Bytes, qos: QoS, retain: bool) -> Self {
        Self {
            topic,
            payload,
            qos,
            retain,
            app: AppProperties::default(),
            expires_at: None,
        }
    }

    /// The same message carrying an absolute expiry deadline (issue #227).
    #[must_use]
    pub fn with_expires_at(mut self, expires_at: Option<u64>) -> Self {
        self.expires_at = expires_at;
        self
    }
}

/// Whether `filter` is a **structurally valid** topic filter [MQTT-4.7.1].
///
/// Validity is separate from matching: [`topic_matches`] answers "does this filter
/// select that topic", and for a malformed filter the answer is simply "no" — which
/// is why an unvalidated filter is invisible at the matching layer. It is accepted,
/// stored, matches nothing, and the subscriber sees silence rather than a refusal.
/// The rules:
///
/// - at least one character (a zero-length filter is never legal),
/// - `#` is a whole level and must be the LAST level (`sport/#/x` and `sport/tennis#`
///   are both invalid — the second because `#` shares its level with other characters),
/// - `+` is a whole level (`sport+` is invalid),
/// - no `U+0000` (the decoder also enforces this for every string field).
///
/// Shared filters (`$share/...`) are *not* unwrapped here; callers validate the share
/// envelope first (see `parse_shared`) and pass the inner filter.
#[must_use]
pub fn valid_filter(filter: &str) -> bool {
    if filter.is_empty() || filter.contains('\0') {
        return false;
    }
    let mut levels = filter.split('/').peekable();
    while let Some(level) = levels.next() {
        let is_last = levels.peek().is_none();
        if level.contains('#') && (level != "#" || !is_last) {
            return false;
        }
        if level.contains('+') && level != "+" {
            return false;
        }
    }
    true
}

/// Whether `topic` is a **structurally valid** topic NAME for a PUBLISH
/// [MQTT-4.7.3-1]: at least one character, no wildcards, no `U+0000`.
#[must_use]
pub fn valid_topic_name(topic: &str) -> bool {
    !topic.is_empty() && !topic.contains(['+', '#', '\0'])
}

/// The one pattern in `$SYS/` that is not reserved: a Mosquitto bridge's connection
/// state. It is outside mqttd's own `$SYS/brokers/`, so nothing the broker publishes can
/// be forged through it.
const BRIDGE_STATE: &str = "$SYS/broker/connection/+/state";

/// Whether `topic` is `$SYS` itself or below `$SYS/`.
fn in_sys(topic: &str) -> bool {
    topic == "$SYS" || topic.starts_with("$SYS/")
}

/// Whether `topic` is in the broker's reserved `$SYS` tree (ADR 0084): `$SYS` itself or
/// anything below `$SYS/`, except `$SYS/broker/connection/<id>/state`. Only the broker
/// publishes there — a client PUBLISH, a Will and a rule republish to such a topic are
/// refused, and the hub drops one on every path but its own `$SYS` publisher.
///
/// The exception is where a Mosquitto bridge with notifications on (its default) puts a
/// retained Will when it connects, and then publishes "1". Mosquitto allows clients
/// exactly this pattern, so mqttd does too, and the ACL decides it like any other topic.
/// Reserving it would refuse the bridge's whole CONNECT.
///
/// The one predicate every one of those checks uses, so they cannot disagree. A check on
/// a filter or on a topic prefix uses [`is_reserved_filter`] or [`is_reserved_prefix`],
/// which keep the same exception. It is case-sensitive, as topic names are: `$sys/x`
/// and `$SYSTEM/x` are ordinary topics.
#[must_use]
pub fn is_reserved_topic(topic: &str) -> bool {
    in_sys(topic) && !topic_matches(BRIDGE_STATE, topic)
}

/// Whether every topic `filter` matches is reserved ([`is_reserved_topic`]), so it can
/// only ever match what the broker itself publishes. `$SYS/#` is not: it also matches a
/// Mosquitto bridge's connection state.
#[must_use]
pub fn is_reserved_filter(filter: &str) -> bool {
    in_sys(filter) && !filters_overlap(filter, BRIDGE_STATE)
}

/// Whether every topic that starts with `prefix` is reserved ([`is_reserved_topic`]),
/// whatever follows it: what a topic template with this literal prefix renders is then
/// always refused.
#[must_use]
pub fn is_reserved_prefix(prefix: &str) -> bool {
    prefix.starts_with("$SYS/") && !continues_into(BRIDGE_STATE, prefix)
}

/// Whether some topic that starts with `prefix` matches `filter`. The last level of
/// `prefix` may go on; every level before it is whole.
fn continues_into(filter: &str, prefix: &str) -> bool {
    let mut levels = filter.split('/');
    let mut given = prefix.split('/').peekable();
    while let Some(level) = given.next() {
        let last = given.peek().is_none();
        match levels.next() {
            Some("#") => return true,
            Some("+") => {}
            Some(f) if last => return f.starts_with(level),
            Some(f) if f == level => {}
            _ => return false,
        }
    }
    true
}

/// Returns whether a wildcard topic `filter` matches a concrete `topic`.
///
/// Implements MQTT topic-matching rules including `+`/`#` wildcards and the
/// `$`-prefixed system-topic exclusion.
#[must_use]
// The `+`-wildcard and literal-equal cases are distinct matching rules that
// happen to share a "keep walking" body; keeping them separate aids readability.
#[allow(clippy::match_same_arms)]
pub fn topic_matches(filter: &str, topic: &str) -> bool {
    // System topics ($SYS, $share, ...) are not matched by leading wildcards.
    if topic.starts_with('$') && matches!(filter.chars().next(), Some('+' | '#')) {
        return false;
    }

    let mut f = filter.split('/');
    let mut t = topic.split('/');

    loop {
        match (f.next(), t.next()) {
            // `#` matches this level and all deeper levels.
            (Some("#"), _) => return true,
            // `+` matches exactly one level; a literal level must be equal.
            (Some("+"), Some(_)) => {}
            (Some(fl), Some(tl)) if fl == tl => {}
            // Both filter and topic exhausted at the same depth: a match.
            (None, None) => return true,
            // Any length/value mismatch: not a match.
            _ => return false,
        }
    }
}

/// Returns whether every topic matched by `request` is also matched by
/// `pattern` (filter subsumption). Used for ACL **allow** rules: a granted
/// pattern must cover the requested subscription entirely.
#[must_use]
// As in `topic_matches`: the "covered, stop" arms are distinct rules that
// happen to share a body; keeping them separate aids readability.
#[allow(clippy::match_same_arms)]
pub fn filter_covers(pattern: &str, request: &str) -> bool {
    // Mirror `topic_matches`: leading wildcards never reach `$`-rooted topics,
    // so they cannot cover a `$`-rooted request either.
    if request.starts_with('$') && matches!(pattern.chars().next(), Some('+' | '#')) {
        return false;
    }

    let mut p = pattern.split('/');
    let mut r = request.split('/');

    loop {
        match (p.next(), r.next()) {
            // `#` covers this level and everything below, including the
            // request ending exactly here (as "a/#" matches "a").
            (Some("#"), _) => return true,
            // A request `#` here matches deeper topics than any non-`#`
            // pattern level can.
            (Some(_), Some("#")) => return false,
            // `+` covers any single request level: a literal or `+` itself.
            (Some("+"), Some(_)) => {}
            // A literal covers only the identical literal (`+` was consumed
            // by the arm above, so `rl` here is never a wildcard).
            (Some(pl), Some(rl)) if pl == rl => {}
            // Both exhausted at the same depth: covered.
            (None, None) => return true,
            // Any other length/value mismatch: not covered.
            _ => return false,
        }
    }
}

/// Returns whether some concrete topic is matched by **both** filters. Used
/// for ACL **deny** rules: a denied pattern blocks any subscription that could
/// receive a matching message, however broad.
#[must_use]
// As in `topic_matches`: the "overlap found, stop" arms are distinct rules
// that happen to share a body; keeping them separate aids readability.
#[allow(clippy::match_same_arms)]
pub fn filters_overlap(a: &str, b: &str) -> bool {
    // Mirror `topic_matches`: a leading-wildcard filter matches no `$`-rooted
    // topic, so it shares nothing with a `$`-literal-rooted filter.
    fn dollar_disjoint(wild: &str, rooted: &str) -> bool {
        rooted.starts_with('$') && matches!(wild.chars().next(), Some('+' | '#'))
    }
    if dollar_disjoint(a, b) || dollar_disjoint(b, a) {
        return false;
    }

    let mut ai = a.split('/');
    let mut bi = b.split('/');

    loop {
        match (ai.next(), bi.next()) {
            // `#` on either side matches everything from here down, including
            // the other side being exhausted (as "a/#" matches "a").
            (Some("#"), _) | (_, Some("#")) => return true,
            // `+` is compatible with any single level on the other side.
            (Some("+"), Some(_)) | (Some(_), Some("+")) => {}
            // Identical literals: keep walking.
            (Some(al), Some(bl)) if al == bl => {}
            // Both exhausted at the same depth: some shared topic exists.
            (None, None) => return true,
            // Differing literals, or one side exhausted with non-`#` levels
            // remaining on the other: disjoint.
            _ => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        filter_covers, filters_overlap, is_reserved_filter, is_reserved_prefix, is_reserved_topic,
        topic_matches, valid_filter, valid_topic_name, ClientId, FastMap, FastSet,
    };

    // --- FastMap / FastSet hash keys (ADR 0092 T3) ---------------------------------------
    //
    // `FastMap` promises that a client choosing its id cannot predict its bucket. That holds
    // only while two things do, and a dependency bump or a type change could take either away
    // with every other test still green: each map draws its own keys, and the part of those
    // keys ahash draws once per process comes from the OS at run time (its `runtime-rng`
    // feature), not from constants in the binary that anyone holding it can read.

    /// The child-process probe the second test runs (see the helper below).
    const KEY_PROBE_ENV: &str = "MQTT_CORE_HASH_KEY_PROBE";
    const KEY_PROBE_TAG: &str = "hash-key-probe:";
    const KEY_PROBE_TEST: &str = "tests::the_hash_key_probe_helper_do_not_run_directly";

    /// A hash of a fixed key under `RandomState::with_seed(0)`: keys built from the
    /// once-per-process part alone, which every map's own keys are derived from. The same
    /// everywhere in one process; different in the next only if that part is drawn at run time.
    fn process_key_probe() -> u64 {
        ahash::RandomState::with_seed(0).hash_one("probe")
    }

    /// `key`'s hash under a map's hasher, through the `BuildHasher` trait, so the test still
    /// compiles, and still tests, whatever hasher type the aliases are changed to.
    fn hash_under<S: std::hash::BuildHasher>(hasher: &S, key: &ClientId) -> u64 {
        hasher.hash_one(key)
    }

    /// Each map and set built the usual way (`Default`, which `#[derive(Default)]` and
    /// `HashMap::default` use) hashes the same key differently. A fixed hasher in the alias,
    /// such as `BuildHasherDefault<AHasher>`, would hash it the same in all of them.
    #[test]
    fn every_fast_map_and_set_gets_its_own_hash_keys() {
        let key = ClientId::from("a-client-chosen-id");
        let maps: Vec<FastMap<ClientId, u32>> = (0..8).map(|_| FastMap::default()).collect();
        let sets: Vec<FastSet<ClientId>> = (0..8).map(|_| FastSet::default()).collect();
        let hashes: Vec<u64> = maps
            .iter()
            .map(|m| hash_under(m.hasher(), &key))
            .chain(sets.iter().map(|s| hash_under(s.hasher(), &key)))
            .collect();
        // One map hashes a key the same way every time, or it could not find what it stored.
        assert_eq!(hash_under(maps[0].hasher(), &key), hashes[0]);
        let distinct: std::collections::HashSet<u64> = hashes.iter().copied().collect();
        assert_eq!(
            distinct.len(),
            hashes.len(),
            "{} FastMaps and FastSets hash one key to only {} distinct values: some share hash \
             keys, so a client that learns one map's buckets knows another's",
            hashes.len(),
            distinct.len()
        );
    }

    /// The once-per-process part of the keys differs between two runs of this same binary:
    /// it is drawn when the process starts, not fixed in the binary at build time (ahash's
    /// `compile-time-rng`) or absent (its constants). Two children of this test binary each
    /// take the probe, and the three values must all differ.
    #[test]
    fn the_hash_keys_are_drawn_when_the_process_starts() {
        let exe = std::env::current_exe().expect("this test binary's path");
        let probe_in_a_child = || -> u64 {
            let out = std::process::Command::new(&exe)
                .args([KEY_PROBE_TEST, "--exact", "--nocapture", "--test-threads=1"])
                .env(KEY_PROBE_ENV, "1")
                .output()
                .expect("re-run this test binary as a child");
            let stderr = String::from_utf8_lossy(&out.stderr);
            let report = format!("{}{stderr}", String::from_utf8_lossy(&out.stdout));
            assert!(out.status.success(), "the probe child failed:\n{report}");
            let values: Vec<u64> = stderr
                .split(KEY_PROBE_TAG)
                .skip(1)
                .map(|rest| {
                    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
                    digits.parse().expect("a probe value")
                })
                .collect();
            assert_eq!(
                values.len(),
                1,
                "the child must run the probe helper exactly once; if it was renamed, update \
                 KEY_PROBE_TEST. Child output:\n{report}"
            );
            values[0]
        };
        let (first, second, here) = (probe_in_a_child(), probe_in_a_child(), process_key_probe());
        assert!(
            first != second && first != here && second != here,
            "three runs of this binary drew the same process keys ({first}, {second}, {here}): \
             ahash's keys are fixed when it is built, not drawn at run time, so anyone with the \
             binary can predict every FastMap's buckets. Is ahash's `runtime-rng` feature off?"
        );
    }

    /// The probe the test above runs in its children. In a normal run it checks what that
    /// test relies on: the probe is the same every time within one process, so two processes'
    /// values differing says the processes differ, not the calls.
    #[test]
    fn the_hash_key_probe_helper_do_not_run_directly() {
        let probe = process_key_probe();
        assert_eq!(probe, process_key_probe());
        if std::env::var_os(KEY_PROBE_ENV).is_some() {
            eprintln!("{KEY_PROBE_TAG}{probe}");
        }
    }

    /// [MQTT-4.7.1]: the structural filter rules. Each invalid case here was
    /// GRANTED by the broker before `valid_filter` existed — and then matched
    /// nothing, so the subscriber saw a successful subscription that was silently
    /// inert. That is why validity is checked separately from matching: at the
    /// matching layer a malformed filter is indistinguishable from a correct
    /// filter with no traffic.
    #[test]
    fn filter_validity_follows_the_wildcard_placement_rules() {
        for good in [
            "a", "a/b", "#", "+", "/#", "a/#", "a/+", "a/+/b", "a//b", "+/+", "$SYS/#",
        ] {
            assert!(valid_filter(good), "{good:?} is a legal topic filter");
        }
        for bad in [
            "",          // at least one character
            "a#",        // `#` shares its level
            "#/a",       // `#` is not last
            "a/#/b",     // `#` is not last
            "a+",        // `+` shares its level
            "+a",        // `+` shares its level
            "a/b+/c",    // `+` shares its level
            "a/\u{0}/b", // U+0000 is never permitted
        ] {
            assert!(!valid_filter(bad), "{bad:?} is not a legal topic filter");
        }
    }

    /// [MQTT-4.7.3-1] / [MQTT-3.3.2-2]: a PUBLISH topic name is non-empty and
    /// carries no wildcards — a publisher names one destination, it does not select.
    #[test]
    fn topic_name_validity_rejects_wildcards_and_emptiness() {
        for good in ["a", "a/b", "/a", "a/", "a//b", "$SYS/x"] {
            assert!(valid_topic_name(good), "{good:?} is a legal topic name");
        }
        for bad in ["", "a/+", "a/#", "#", "+", "a/\u{0}/b"] {
            assert!(!valid_topic_name(bad), "{bad:?} is not a legal topic name");
        }
    }

    /// The two are not the same predicate: every valid topic NAME is a valid
    /// filter, but not the reverse. Stating it stops a future refactor from
    /// collapsing them into one function.
    #[test]
    fn every_valid_topic_name_is_also_a_valid_filter() {
        for name in ["a", "a/b", "/a", "a/", "a//b", "$SYS/x"] {
            assert!(valid_topic_name(name) && valid_filter(name), "{name:?}");
        }
        assert!(valid_filter("a/#") && !valid_topic_name("a/#"));
    }

    /// ADR 0084: `$SYS` and everything under `$SYS/` is the broker's, but for a Mosquitto
    /// bridge's state (the next test). The boundary is a whole first level, and the
    /// comparison is case-sensitive like every topic match.
    #[test]
    fn the_reserved_tree_is_exactly_sys_and_below() {
        for reserved in [
            "$SYS",
            "$SYS/",
            "$SYS/x",
            "$SYS/brokers/n1/rules",
            "$SYS//x",
        ] {
            assert!(is_reserved_topic(reserved), "{reserved:?} is reserved");
        }
        // Case-sensitive (`$sys`), a whole first level (`$SYSTEM`, `$SYS2`), and the
        // first level only (`a/$SYS/b`, and the empty first level of `/$SYS/x`).
        for open in [
            "$sys/x", "$Sys/x", "$SYSTEM", "$SYSx/y", "$SYS2/a", "a/$SYS/b", "/$SYS/x", "SYS/x", "",
        ] {
            assert!(!is_reserved_topic(open), "{open:?} is not reserved");
        }
    }

    /// A Mosquitto bridge's connection state is the one pattern in `$SYS/` a client may
    /// publish to, as Mosquitto allows: `+` is one level, and it is `broker`, singular,
    /// not mqttd's own `$SYS/brokers/`.
    #[test]
    fn a_mosquitto_bridge_state_topic_is_not_reserved() {
        for open in [
            "$SYS/broker/connection/edge-1/state",
            "$SYS/broker/connection//state",
        ] {
            assert!(!is_reserved_topic(open), "{open:?} is not reserved");
        }
        for reserved in [
            "$SYS/broker/connection/edge-1/state/x",
            "$SYS/broker/connection/state",
            "$SYS/broker/connection/a/b/state",
            "$SYS/brokers/connection/edge-1/state",
            "$SYS/broker/connection/edge-1/State",
            "$SYS/broker/connection/edge-1",
            "$SYS/broker/uptime",
        ] {
            assert!(is_reserved_topic(reserved), "{reserved:?} is reserved");
        }
    }

    /// A filter, or a topic prefix, is reserved only when every topic it can reach is:
    /// the bridge-state exception counts for them too.
    #[test]
    fn a_filter_or_a_prefix_is_reserved_only_when_every_topic_under_it_is() {
        for reserved in [
            "$SYS",
            "$SYS/brokers/#",
            "$SYS/brokers/+/rules",
            "$SYS/broker/connection/+",
            "$SYS/+/uptime",
        ] {
            assert!(is_reserved_filter(reserved), "{reserved:?}");
        }
        for open in [
            "$SYS/#",
            "$SYS/+/connection/#",
            "$SYS/broker/connection/#",
            "$SYS/broker/connection/+/state",
            // `#` matches its parent level too [MQTT-4.7.1-2].
            "$SYS/broker/connection/+/state/#",
            "$SYS/broker/connection/edge-1/state",
            "$sys/#",
            "#",
            "a/b",
        ] {
            assert!(!is_reserved_filter(open), "{open:?}");
        }
        for reserved in [
            "$SYS/x/",
            "$SYS/brokers/",
            "$SYS/brokerx",
            "$SYS/broker/connection/a/state/",
            "$SYS/broker/connection/a/b/",
            "$SYS/broker/connection/a/statex",
        ] {
            assert!(is_reserved_prefix(reserved), "{reserved:?}");
        }
        for open in [
            "$SYS",
            "$SYS/",
            "$SYS/b",
            "$SYS/broker/",
            "$SYS/broker/connection/",
            "$SYS/broker/connection/edge",
            "$SYS/broker/connection/a/",
            "$SYS/broker/connection/a/stat",
            "$SYS/broker/connection/a/state",
            "$sys/",
            "a/",
            "",
        ] {
            assert!(!is_reserved_prefix(open), "{open:?}");
        }
    }

    #[test]
    fn exact_match() {
        assert!(topic_matches("a/b/c", "a/b/c"));
        assert!(!topic_matches("a/b/c", "a/b/d"));
    }

    #[test]
    fn single_level_wildcard() {
        assert!(topic_matches("a/+/c", "a/b/c"));
        assert!(!topic_matches("a/+/c", "a/b/c/d"));
        assert!(!topic_matches("a/+", "a/b/c"));
    }

    #[test]
    fn multi_level_wildcard() {
        assert!(topic_matches("a/#", "a/b/c"));
        assert!(topic_matches("a/#", "a"));
        assert!(topic_matches("#", "a/b/c"));
    }

    #[test]
    fn system_topics_excluded_from_leading_wildcards() {
        assert!(!topic_matches("#", "$SYS/broker/uptime"));
        assert!(!topic_matches("+/broker", "$SYS/broker"));
        assert!(topic_matches("$SYS/#", "$SYS/broker/uptime"));
    }

    /// Empty levels are real levels per the spec: `"a/"` is two levels
    /// (`"a"`, `""`) and distinct from `"a"`.
    #[test]
    fn empty_levels_are_distinct_levels() {
        assert!(topic_matches("a/+", "a/"));
        assert!(!topic_matches("a/b/", "a/b"));
        assert!(!topic_matches("a/b", "a/b/"));
        assert!(topic_matches("+/+", "/finance"));
        assert!(topic_matches("/+", "/finance"));
        assert!(!topic_matches("+", "/finance"));
    }

    #[test]
    fn covers_hash_covers_everything_non_system() {
        assert!(filter_covers("#", "a/b"));
        assert!(filter_covers("#", "a/#"));
        assert!(filter_covers("#", "+"));
    }

    #[test]
    fn covers_hash_tail_covers_parent_and_deeper_filters() {
        assert!(filter_covers("a/#", "a"));
        assert!(filter_covers("a/#", "a/b/#"));
        assert!(filter_covers("a/#", "a/b/c"));
        assert!(filter_covers("a/#", "a/+"));
    }

    #[test]
    fn covers_plus_covers_single_levels_only() {
        assert!(filter_covers("a/+/c", "a/b/c"));
        assert!(filter_covers("a/+/c", "a/+/c"));
        assert!(!filter_covers("+", "#"));
        assert!(!filter_covers("a/+", "a/#"));
        assert!(!filter_covers("devices/+/state", "devices/#"));
    }

    #[test]
    fn covers_literal_levels_are_strict() {
        assert!(filter_covers("a/b/c", "a/b/c"));
        assert!(!filter_covers("a/b/c", "a/+/c"));
        assert!(!filter_covers("a/b/c", "a/b"));
        assert!(!filter_covers("a/b", "a/b/c"));
    }

    #[test]
    fn covers_system_topics_excluded_from_leading_wildcards() {
        assert!(!filter_covers("#", "$SYS/x"));
        assert!(!filter_covers("+/x", "$SYS/x"));
        assert!(filter_covers("$SYS/#", "$SYS/x"));
        assert!(filter_covers("$SYS/#", "$SYS/#"));
    }

    #[test]
    fn covers_empty_levels_consistent_with_topic_matches() {
        assert!(filter_covers("a/+", "a/"));
        assert!(!filter_covers("a/b", "a/b/"));
        assert!(!filter_covers("a/b/", "a/b"));
        assert!(filter_covers("+/+", "/finance"));
        assert!(!filter_covers("+", "/finance"));
    }

    #[test]
    fn overlap_hash_overlaps_any_non_system_filter() {
        assert!(filters_overlap("secret/#", "#"));
        assert!(filters_overlap("#", "secret/#"));
        assert!(filters_overlap("#", "#"));
        assert!(filters_overlap("a/#", "a/b/c/#"));
        assert!(filters_overlap("a/b/c/#", "a/#"));
    }

    #[test]
    fn overlap_plus_is_compatible_with_any_single_level() {
        assert!(filters_overlap("a/+", "a/b"));
        assert!(filters_overlap("a/b", "a/+"));
        assert!(filters_overlap("a/+", "a/+"));
        assert!(filters_overlap("a/+", "a/"));
    }

    #[test]
    fn overlap_disjoint_literals_do_not_overlap() {
        assert!(!filters_overlap("a/b", "a/c"));
        assert!(!filters_overlap("a/c", "a/b"));
    }

    #[test]
    fn overlap_depth_mismatch_only_bridged_by_hash() {
        assert!(filters_overlap("a", "a/#"));
        assert!(filters_overlap("a/#", "a"));
        assert!(!filters_overlap("a", "a/b"));
        assert!(!filters_overlap("a/b", "a"));
        assert!(!filters_overlap("a", "a/+"));
        assert!(!filters_overlap("a/+", "a"));
    }

    #[test]
    fn overlap_system_topics_excluded_from_leading_wildcards() {
        assert!(!filters_overlap("#", "$SYS/#"));
        assert!(!filters_overlap("$SYS/#", "#"));
        assert!(!filters_overlap("+", "$SYS"));
        assert!(filters_overlap("$SYS/#", "$SYS/+"));
        assert!(filters_overlap("$SYS/+", "$SYS/#"));
    }

    #[test]
    fn covers_dollar_root_does_not_cover_plain_wildcard_request() {
        // The inverse $-direction: "$SYS/#" matches only $-rooted topics, so it
        // cannot cover "#", which also matches non-$ topics.
        assert!(!filter_covers("$SYS/#", "#"));
        assert!(!filter_covers("$SYS/#", "+"));
    }

    // --- exhaustive cross-check of the security-relevant directions ----------
    //
    // `filter_covers` and `filters_overlap` are security primitives, and what
    // matters is the SAFE direction of any imprecision, not exact equality:
    //
    //   * `filter_covers` gates ACL ALLOW rules, so it must be SOUND — if it
    //     reports coverage, every topic the request matches must really be
    //     covered (never over-grant). A conservative under-report is safe.
    //   * `filters_overlap` gates ACL DENY rules, so it must be COMPLETE —
    //     every genuine overlap must be reported (never let a deny be
    //     bypassed). A conservative over-report is safe.
    //
    // Ground truth comes from `topic_matches` over every filter/topic the
    // alphabet {a, b, "", +, #} generates up to depth 3 — a few hundred
    // thousand pairs — so the hand-picked cases above are backed by brute
    // force in exactly the direction that protects the broker.

    /// All level tokens used to build filters; `""` exercises empty levels.
    const FILTER_TOKENS: &[&str] = &["a", "b", "", "+", "#"];
    /// Concrete-topic tokens (no wildcards) for the ground-truth universe.
    const TOPIC_TOKENS: &[&str] = &["a", "b", "", "$x"];

    /// Every syntactically-sensible filter up to `max_depth` levels. `#` is
    /// only legal as the final level, so a token list ending in a non-final
    /// `#` is skipped.
    fn gen_filters(max_depth: usize) -> Vec<String> {
        let mut out = Vec::new();
        gen_rec(FILTER_TOKENS, max_depth, &mut Vec::new(), &mut out, true);
        out
    }

    fn gen_topics(max_depth: usize) -> Vec<String> {
        let mut out = Vec::new();
        gen_rec(TOPIC_TOKENS, max_depth, &mut Vec::new(), &mut out, false);
        out
    }

    fn gen_rec(
        tokens: &[&'static str],
        depth: usize,
        cur: &mut Vec<&'static str>,
        out: &mut Vec<String>,
        filters: bool,
    ) {
        if !cur.is_empty() {
            out.push(cur.join("/"));
        }
        if depth == 0 {
            return;
        }
        for &tok in tokens {
            cur.push(tok);
            // `#` must be the last level of a filter; never appears in topics.
            if filters && tok == "#" {
                out.push(cur.join("/"));
            } else {
                gen_rec(tokens, depth - 1, cur, out, filters);
            }
            cur.pop();
        }
    }

    #[test]
    fn filter_relations_are_sound_and_complete_in_the_safe_direction() {
        let filters = gen_filters(3);
        let topics = gen_topics(3);
        assert!(
            filters.len() > 100 && topics.len() > 20,
            "universe too small"
        );

        let mut checked = 0u64;
        for p in &filters {
            for r in &filters {
                let matched: Vec<&String> = topics.iter().filter(|t| topic_matches(r, t)).collect();
                let truly_covers =
                    !matched.is_empty() && matched.iter().all(|t| topic_matches(p, t));
                let truly_overlaps = topics
                    .iter()
                    .any(|t| topic_matches(p, t) && topic_matches(r, t));

                // SOUNDNESS of allow: a reported coverage must be real.
                if filter_covers(p, r) && !matched.is_empty() {
                    assert!(
                        truly_covers,
                        "filter_covers({p:?}, {r:?}) over-grants: claims coverage the \
                         definition denies"
                    );
                }
                // COMPLETENESS of deny: a real overlap must be reported.
                if truly_overlaps {
                    assert!(
                        filters_overlap(p, r),
                        "filters_overlap({p:?}, {r:?}) misses a real overlap — a deny \
                         rule could be bypassed"
                    );
                }
                // Overlap is defined symmetrically; the implementation must be too.
                assert_eq!(
                    filters_overlap(p, r),
                    filters_overlap(r, p),
                    "filters_overlap is not symmetric for {p:?}, {r:?}"
                );
                checked += 1;
            }
        }
        // ~105 filters squared; each pair is checked against the whole topic
        // universe, so this is ~10k filter pairs over ~30 topics.
        assert!(
            checked > 10_000,
            "expected a large cross-check, ran {checked}"
        );
    }
}
