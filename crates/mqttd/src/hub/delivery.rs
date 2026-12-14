//! The delivery plane — fan-out planning, per-subscriber delivery, shared-group
//! selection, and the ordered send chain (issue #258 slice 4: moved verbatim from
//! `hub/mod.rs`, no logic edits).
//!
//! **The invariant this module owns:** every answerable publish resolves through
//! ONE plan (`deliver`): policy first (`hub/policy.rs`, effect-free refusals),
//! then targets, then per-subscriber delivery whose durable half is frozen into
//! lane jobs (`hub/lanes.rs`) — ack-after-durable, live sends only after the
//! store answered. The send chain (`send_to_client` → `send_qos_publish` →
//! `drain_backlog` → `stage_outbound_record`) is deliberately synchronous
//! (`fn`, not `async fn`): the compiler is the guard that no store await creeps
//! back onto the loop (ADR 0061). Shared groups select exactly one member per
//! message with in-group re-selection on refusal; backlog bounds are enforced
//! here against `crate::backpressure`'s limits, shedding `QoS` 0 rather than
//! queueing without bound.

#[allow(clippy::wildcard_imports)] // an intra-hub module split (#258): the five
// siblings share one type/state vocabulary by design, and enumerating it would
// re-couple every future hub change to six import lists. Scoped to these files.
use super::*;

/// The fields shared selection reads, over either an owned or a borrowed
/// candidate (issue #376) — one policy in [`Hub::choose_shared_index`], two
/// representations, no drift.
trait SharedSelectable {
    fn online(&self) -> bool;
    fn is_local(&self) -> bool;
    fn client(&self) -> &ClientId;
    /// The member's home node; `None` for a member on this node.
    fn node(&self) -> Option<&NodeId>;
}

impl SharedSelectable for SharedCandidate {
    fn online(&self) -> bool {
        self.online
    }
    fn is_local(&self) -> bool {
        self.node.is_none()
    }
    fn client(&self) -> &ClientId {
        &self.client
    }
    fn node(&self) -> Option<&NodeId> {
        self.node.as_ref()
    }
}

/// One selectable member, borrowed from the shared tables (issue #376): the
/// per-publish plan holds these instead of cloning every member's identity to
/// pick one.
struct SharedCandidateRef<'a> {
    node: Option<&'a NodeId>,
    client: &'a ClientId,
    qos: QoS,
    online: bool,
}

impl SharedCandidateRef<'_> {
    fn to_owned_candidate(&self) -> SharedCandidate {
        SharedCandidate {
            node: self.node.cloned(),
            client: self.client.clone(),
            qos: self.qos,
            online: self.online,
        }
    }
}

impl SharedSelectable for SharedCandidateRef<'_> {
    fn online(&self) -> bool {
        self.online
    }
    fn is_local(&self) -> bool {
        self.node.is_none()
    }
    fn client(&self) -> &ClientId {
        self.client
    }
    fn node(&self) -> Option<&NodeId> {
        self.node
    }
}

/// One group's planned selection for one publish (issue #376): the key to
/// advance, the cursor value to advance it to, and the member the policy chose
/// (`None` when no member was choosable — the cursor still advances).
pub(super) struct SharedPlan {
    /// Hash of `(group, filter)` — the cursor map's key (issue #490).
    ///
    /// `plan_shared` borrows `self` while `deliver_shared` mutates it, so a plan
    /// cannot hold `&str` into the hub's tables; the key had to be owned, and
    /// building it cost two `to_string`s per group per publish plus two more
    /// cloning it into the map. Measured at ~201ns of a ~1342ns dispatch — and
    /// note that is at G=1, where the old linear cursor scan does no work at all,
    /// so the ALLOCATIONS were the cost, not the scan.
    pub(super) key_hash: u64,
    /// The owned key, present only when this group had no cursor entry yet, so
    /// the insert below can create one. `None` in steady state — which is what
    /// makes the common path allocation-free.
    pub(super) key_if_new: Option<SharedKey>,
    pub(super) next_cursor: usize,
    pub(super) chosen: Option<SharedCandidate>,
}

/// Key the shared-subscription cursor by a hash of `(group, filter)`.
///
/// The cursor is a FAIRNESS HINT, never a correctness input: it decides whose
/// turn it is, and a wrong answer costs at most a skipped rotation — never a lost
/// or duplicated delivery. That is what makes hashing acceptable here. The owned
/// key is kept beside the cursor and compared on read, so a collision degrades
/// two groups' rotation rather than silently merging them.
/// Whether a group's `members` include anybody besides `gone_member` of `gone_from` — a
/// member of this node's, on another shard, when `gone_here` (ADR 0093 Amendment 5),
/// listed without a node.
fn group_has_others(
    members: &[SharedCandidate],
    gone_from: &NodeId,
    gone_here: bool,
    gone_member: &ClientId,
) -> bool {
    members.iter().any(|c| {
        let on_gone_node = if gone_here {
            c.node.is_none()
        } else {
            c.node.as_ref() == Some(gone_from)
        };
        !(on_gone_node && c.client == *gone_member)
    })
}

pub(super) fn shared_cursor_hash(group: &str, filter: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    group.hash(&mut h);
    // Hash the separator too: ("a", "bc") and ("ab", "c") must not collide by
    // construction rather than by luck.
    0xffu8.hash(&mut h);
    filter.hash(&mut h);
    h.finish()
}

/// One recipient's aggregated subscription terms for a topic — the answer of
/// [`Hub::delivery_terms`]'s single wildcard pass (issue #445).
pub(super) struct DeliveryTerms {
    pub granted: QoS,
    pub no_local: bool,
    pub retain_as_published: bool,
    /// Whether any of the client's filters matched at all (ADR 0092 T5: a hand-off
    /// skips a subscriber that unsubscribed since its shard's mirror was sent).
    pub matched: bool,
}

/// The denominator the shared-locality bias is measured in
/// (`MQTTD_SHARED_LOCAL_BIAS`, issue #613 item 3.4).
///
/// 1000 because the knob's unit is PER MILLE: `Hub::shared_local_bias_permille`
/// returns 0..=1000, so the denominator is the knob's own unit and 250 means
/// exactly 250 messages in every 1000, with no rounding to explain to an operator.
///
/// The bias is a fraction OF MESSAGES, so it needs a per-message phase that does
/// not depend on how many members a group has — and the stored cursor, reduced
/// modulo the candidate count, is the constant 0 for a one-member group. So the
/// cursor is stored widened to `members * SHARED_BIAS_DEN`. Two congruences make
/// that free and exact:
///
/// * `(c + 1) mod (m * D) ≡ (c + 1) (mod m)` for every `D >= 1`, and every reader
///   already reduces the stored cursor by its own candidate count (`plan_shared`,
///   `select_shared`, `choose_shared_index`, `select_online`), so NO rotation
///   changes — today's stored value is this value reduced;
/// * `D | m * D`, so `(c + 1) mod (m * D) ≡ (c + 1) (mod D)`: the low digits carry
///   the bias phase unbroken even when one group alternates between the local fast
///   path (modulus `L * D`) and the global one (modulus `n * D`).
const SHARED_BIAS_DEN: usize = 1000;

/// Unacknowledged `QoS` ≥ 1 messages, in flight and in its backlog, at which a `$share`
/// member counts as behind for a `QoS` ≥ 1 delivery ([`Hub::share_member_behind`]): one
/// read-back page. Below it a member that is merely busy keeps its turns, so the deal
/// stays a rotation; past it, a member that is not keeping up passes its turns to one
/// that can take the message now. Independent of Receive Maximum and of the backlog
/// bounds, which 0041-T20 may lift.
pub(super) const SHARE_BEHIND_UNACKED: usize = 1_000;

impl Hub {
    /// Whether THIS message takes the local-preference path, for a group whose
    /// cursor stands at `cursor` (issue #613 item 3.4).
    ///
    /// Deterministic, with no RNG and no clock: a script predicting the broker and
    /// the broker itself must agree message for message, and the cursor is a value
    /// both can compute. It is also what keeps `shared_plan_owes_durable`'s pure
    /// PEEK and `deliver_shared`'s COMMIT choosing the same member — they run on
    /// the same dispatch and read the same stored cursor, so this answers the same
    /// for both. Anything here that read state OTHER tasks write (an inbound queue
    /// depth, a clock) would break that agreement and let a refusal fire after the
    /// retained mutation and the live fan-out had already run.
    ///
    /// * bias `1000` — the default, and what `MQTTD_SHARED_PREFER_LOCAL=1` means
    ///   today — short-circuits the window test and answers TRUE for every cursor,
    ///   i.e. byte-for-byte today's behaviour.
    /// * bias `0`, which is also how `MQTTD_SHARED_PREFER_LOCAL=0` folds in
    ///   (`Hub::shared_local_bias_permille` returns 0 when the boolean is off),
    ///   answers FALSE for every cursor, so the local fast path is never taken and
    ///   every selection is the global rotation — today's prefer-local-off
    ///   behaviour, unchanged.
    /// * in between, `cursor % 1000 < permille` is true for `permille` of every
    ///   1000 consecutive messages of that group, so its local share is
    ///   `permille/1000`. The complement falls through to the SAME global rotation
    ///   the knob-off path uses, so nothing becomes selectable that was not
    ///   selectable before.
    ///
    /// It decides WHOSE TURN it is, never whether a message is delivered — the
    /// justification [`shared_cursor_hash`] carries above.
    fn prefer_local_now(&self, cursor: usize) -> bool {
        let permille = usize::from(self.shared_local_bias_permille());
        if permille == 0 {
            return false;
        }
        permille >= SHARED_BIAS_DEN || cursor % SHARED_BIAS_DEN < permille
    }

    /// THE ONE DEFINITION of the value a shared group's cursor is stored at
    /// (issue #613 item 3.4). Every writer goes through it — `plan_shared`'s local
    /// fast path and its global path, `select_shared`'s cold re-selection, and the
    /// pressure path's [`cursor_past`](Self::cursor_past) — so the four cannot drift
    /// into storing cursors of different shapes, which would make the bias phase
    /// meaningless with no test able to see it.
    ///
    /// `next` is the raw successor the site computed (`raw + 1`, or on the pressure
    /// path the raw cursor moved past the chosen member, see `cursor_past`); `count`
    /// is that site's own candidate count.
    ///
    /// The width is the whole content of this function:
    ///
    /// * With the bias at its two DEGENERATE settings — 1000 (the default, and what
    ///   `MQTTD_SHARED_PREFER_LOCAL=1` has always meant) and 0 (the knob off) —
    ///   `prefer_local_now` ignores the cursor's low digits entirely, so there is no
    ///   phase to preserve and the stored value is `next % count`: byte-for-byte
    ///   today's cursor, at every one of the four sites. That is deliberate and
    ///   load-bearing. The congruence `(c + 1) mod (m * D) ≡ (c + 1) (mod m)` is
    ///   only as strong as "the reader reduces by the SAME `m` the writer used", and
    ///   a group whose membership changes between two publishes breaks that: a
    ///   one-member group stores 0 today and would store 1 widened, and the next
    ///   publish — with two members — would read 1 and rotate to the other member.
    ///   Legal (the cursor is a fairness hint, never a correctness input) but it is
    ///   an observable rotation change, and paying it on every deployment for a
    ///   feature nobody enabled is not a trade worth making.
    /// * With a FRACTIONAL bias the phase is the feature, so the cursor is widened
    ///   to `count * SHARED_BIAS_DEN`. `SHARED_BIAS_DEN` divides that modulus, so
    ///   `(stored) % SHARED_BIAS_DEN == next % SHARED_BIAS_DEN`: the low digits
    ///   advance by exactly one per message of this group and survive a group
    ///   alternating between the local fast path (modulus `L * D`) and the global
    ///   one (modulus `n * D`). The operator who set the knob accepts the same
    ///   membership-change rotation shift described above, which is the cost of
    ///   having a per-message phase at all.
    fn next_stored_cursor(&self, next: usize, count: usize) -> usize {
        let permille = usize::from(self.shared_local_bias_permille());
        let den = if permille == 0 || permille >= SHARED_BIAS_DEN {
            1
        } else {
            SHARED_BIAS_DEN
        };
        next % count.saturating_mul(den).max(1)
    }

    /// The Subscription Identifiers a delivery of `topic` to `client` must carry
    /// ([MQTT-3.3.4-3..5], issue #266): the ids of EVERY subscription of this
    /// client whose filter matches, in one packet (order insignificant, duplicates
    /// legal if the client reused an id); none when only id-less subscriptions
    /// match. Resolved at SEND time from the live map, which also satisfies the
    /// retransmission one-way door (§3.8.4: a resend may use the new set and never
    /// reverts — always-current resolution cannot revert). Shared filters resolve
    /// through their inner filter; per-client keying makes "never another
    /// session's id" structural. Stated residual (delivery notes): a client
    /// holding BOTH an ordinary and a shared match on one topic receives two
    /// copies that each carry the union rather than only their own cause's id.
    pub(super) fn matching_sub_ids(&self, client: &ClientId, topic: &str) -> Vec<u32> {
        let Some(subs) = self.subs.get(client) else {
            return Vec::new();
        };
        subs.iter()
            // Only a subscription that carries an identifier can contribute one, so the
            // filter match — a `$share` parse and a topic walk per subscription — runs
            // for those alone (ADR 0092 T3): a client without identifiers, the common
            // case, costs one scan of its entries and no allocation.
            .filter(|e| e.sub_id.is_some())
            .filter(|e| {
                // A shared subscription matches through its INNER filter; resolving
                // it here is what keeps a `$share` grant from attaching its id to
                // every delivery [MQTT-3.3.4-3..5].
                let f: &str = &e.filter;
                let effective = parse_shared(f).map_or(f, |(_, inner)| inner);
                mqtt_core::topic_matches(effective, topic)
            })
            .filter_map(|e| e.sub_id.map(NonZeroU32::get))
            .collect()
    }

    /// Apply a message on this node: store/clear retained state and deliver to local
    /// ordinary subscribers. Does **not** forward or run shared selection — used both
    /// for local publishes (via
    /// [`publish`](Self::publish)) and for publishes received from a peer, which must
    /// never be re-forwarded.
    /// Returns `(durable, matched)`: `durable` is non-`Ok` when a durable enqueue
    /// failed (ADR 0041 T5) or a stated policy refused one (0041-T11), and `matched`
    /// is how many local ordinary subscribers the topic found — a gated forward
    /// answered from a zero-match fan-out while the routing view is unsettled must
    /// refuse, not OK (0043-P4 exhibit ②).
    #[allow(clippy::too_many_arguments)] // the delivery-path fields, plus the No Local publisher
    pub(super) async fn deliver(
        &mut self,
        topic: &str,
        payload: &Bytes,
        qos: QoS,
        retain: bool,
        message_expiry: Option<u32>,
        app: &AppProperties,
        publisher: Option<&ClientId>,
        gate: &AppendGate,
    ) -> (DurableOutcome, usize) {
        // PLAN pass (issue #238): the recipients and their delivery terms are computed
        // with no I/O, so the refusal can be decided BEFORE the retained mutation below
        // — a publish answered "not accepted" must not already have overwritten a
        // durable retained value that every future subscriber will now see. Also before
        // any live send: an online clean-session or `QoS` 0 subscriber of a wholesale-
        // refused publish receives nothing, because the publisher still owns the message
        // and is expected to retry it (there is no way to say "delivered to two of your
        // three subscribers" on one PUBACK).
        // ADR 0093 Amendment 4: the other shards' clients as each last published them.
        self.refresh_foreign_routing();
        let (targets, foreign) = self.ordinary_targets(topic, publisher, retain);
        let matched = targets.len() + foreign.len();
        if gate.answerable() {
            let owes = targets
                .iter()
                .any(|(c, granted, _)| self.owes_durable(c, min_qos(qos, *granted)));
            if let Some(r) = self.plan_refusal(owes) {
                self.count_refusal(r);
                return (DurableOutcome::Refused(r), matched);
            }
        }
        // COMMIT pass. Under durable retained (ADR 0037 §3) the cache is warmed
        // exclusively by the owner's post-commit, token-carrying fan-out — applying the
        // raw (uncommitted, untokened) flag here is exactly the everyday-race divergence
        // the ADR removes.
        let mut retained_ok = true;
        if retain && self.durable_retained.is_none() {
            // A zero-length retained payload clears the retained message
            // [MQTT-3.3.1-10]; `RetainedStore::set` implements both cases.
            let message = Message {
                topic: topic.to_string(),
                payload: payload.clone(),
                qos,
                retain: true,
                app: app.clone(),
                // The absolute deadline persists with the copy (issue #227).
                expires_at: message_expiry.map(|s| self.clock.now_epoch_secs() + u64::from(s)),
            };
            if message.expires_at.is_some() {
                self.note_retained_may_expire();
            }
            // Boxed: the retained store's write future is the rare path's, and it must
            // not size every publish's future (ADR 0092 T3).
            if let Err(e) = Box::pin(self.retained.set(&message)).await {
                // Fail closed (audit #203): a failed retained write must NOT be acked as
                // durable. The store is write-through fsync'd, so a QoS≥1 publisher told its
                // retained value was stored, when it was not, would lose it on the next
                // subscriber's replay. This matches the sibling paths that already fail closed
                // (the offline queue-enqueue and the QoS-2 dedup write); the publisher retries
                // and the value is re-stored (at-least-once for the retained store).
                warn!(topic = %topic, error = %e, "failed to update retained message");
                if let Some(m) = &self.metrics {
                    m.retained_apply_failed();
                }
                retained_ok = false;
            }
        }
        // Live deliveries carry retain=0 [MQTT-3.3.1-9]. The retained-write outcome gates the
        // publisher's ack alongside the live-delivery durability. A FAILED retained write
        // stays a withhold rather than a reason code — the store errored, and no reason
        // code honestly says "I do not know what happened" (`DurableOutcome::Failed`
        // therefore dominates any refusal).
        let (durable, _matched) =
            self.deliver_local(topic, payload, qos, message_expiry, app, targets, gate);
        // ADR 0092 T5: the subscribers other shards own are handed to them — after the
        // plan pass, so a refused publish hands off nothing.
        for c in foreign {
            self.hand_off(super::shards::ShardTarget::Ordinary(c));
        }
        self.flush_handoffs(topic, payload, qos, retain, message_expiry, app, gate);
        let durable = if retained_ok {
            durable
        } else {
            durable.and(DurableOutcome::Failed)
        };
        (durable, matched)
    }

    /// The highest `QoS` granted to `client` across its filters matching `topic`.
    pub(super) fn granted_qos(&self, client: &ClientId, topic: &str) -> QoS {
        self.subs
            .get(client)
            .into_iter()
            .flat_map(ClientSubs::iter)
            .filter(|e| topic_matches(&e.filter, topic))
            .map(|e| e.qos)
            .max_by_key(|q| *q as u8)
            .unwrap_or(QoS::AtMostOnce)
    }

    /// One recipient's delivery terms for `topic`, in ONE wildcard pass over its
    /// filters (issue #445) instead of the three separate walks this replaces:
    ///
    /// - `granted` — the highest `QoS` across matching filters (as
    ///   [`granted_qos`](Self::granted_qos), which remains for the callers that
    ///   need nothing else);
    /// - `no_local` — whether any matching filter was subscribed No Local
    ///   (#198); the CALLER combines this with "publisher == client", which is
    ///   connection state, not subscription state;
    /// - `retain_as_published` — whether any matching filter keeps the RETAIN
    ///   flag (#198, MQTT 5 §3.8.3.1) [MQTT-3.3.1-9], which is what lets a
    ///   re-forwarder (the boundary bridge) carry *live* retained state across a
    ///   boundary (#189).
    ///
    /// One hash lookup, then one wildcard pass over the client's own list.
    ///
    /// This used to hash the client THREE times — grants, No Local, Retain As
    /// Published — and then run a residue pass over any option filter that had no
    /// grant, because `record_sub_option` ran before quota filtering and a
    /// quota-denied filter could hold an option with no subscription behind it.
    ///
    /// With the options living on the grant itself that corner cannot arise, so the
    /// residue pass is gone rather than ported.
    pub(super) fn delivery_terms(&self, client: &ClientId, topic: &str) -> DeliveryTerms {
        let mut terms = DeliveryTerms {
            granted: QoS::AtMostOnce,
            no_local: false,
            retain_as_published: false,
            matched: false,
        };
        for e in self.subs.get(client).into_iter().flat_map(ClientSubs::iter) {
            if !topic_matches(&e.filter, topic) {
                continue;
            }
            terms.matched = true;
            if e.qos as u8 > terms.granted as u8 {
                terms.granted = e.qos;
            }
            terms.no_local |= e.no_local();
            terms.retain_as_published |= e.retain_as_published();
        }
        terms
    }

    /// The ordinary (non-shared) local recipients of `topic` and each one's delivery
    /// terms: `(client, granted QoS, wire retain flag)` — and, second, the matched
    /// subscribers other shards of this node own, whose terms are their shard's to
    /// compute. This shard's table holds only its own clients; the others come from the
    /// routing each other shard last published (ADR 0093 Amendment 4).
    ///
    /// Pure and I/O-free, so it can be computed in the PLAN pass — before any side
    /// effect — and handed to the COMMIT pass unchanged (issue #238).
    pub(super) fn ordinary_targets(
        &self,
        topic: &str,
        publisher: Option<&ClientId>,
        source_retain: bool,
    ) -> (Vec<(ClientId, QoS, bool)>, Vec<ClientId>) {
        let mut foreign = Vec::new();
        for (_, partition) in self.foreign_partitions() {
            // An empty table answers without walking anything.
            foreign.extend(partition.table.matching_clients(topic));
        }
        let own = self
            .table
            .matching_clients(topic)
            .into_iter()
            .filter_map(|c| {
                let terms = self.delivery_terms(&c, topic);
                // No Local suppresses only the publisher's own copy (#198).
                if publisher == Some(&c) && terms.no_local {
                    return None;
                }
                let retain = source_retain && terms.retain_as_published;
                Some((c, terms.granted, retain))
            })
            .collect();
        (own, foreign)
    }

    /// Whether delivering to `client` at `delivered_qos` OWES a durable append: a
    /// persistent session is promised redelivery of anything unacknowledged (#124),
    /// and at-most-once is promised nothing. Both checks are in-memory.
    pub(super) fn owes_durable(&self, client: &ClientId, delivered_qos: QoS) -> bool {
        self.is_persistent(client) && delivered_qos != QoS::AtMostOnce
    }

    #[allow(clippy::too_many_arguments)] // the delivery fields, plus the two subscription options
    pub(super) fn deliver_local(
        &mut self,
        topic: &str,
        payload: &Bytes,
        qos: QoS,
        message_expiry: Option<u32>,
        app: &AppProperties,
        targets: Vec<(ClientId, QoS, bool)>,
        gate: &AppendGate,
    ) -> (DurableOutcome, usize) {
        debug!(topic = %topic, ordinary = targets.len(), "local delivery");
        let matched = targets.len();
        // #219: a delivery made here is one the apply path must not repeat — record
        // the value identity into any open retained-delivery window. Recording only;
        // the live path is never suppressed (a wrongly swallowed publish would break
        // QoS 1, a rare extra copy does not). Computed only while windows exist.
        let window_id = (!self.retained_windows.is_empty()).then(|| {
            retained_value_id(
                topic,
                payload.as_ref(),
                qos as u8,
                &AppProps::from(app).encode(),
            )
        });
        // A gated publish remembers whom its fan-out reached, so a settle-window
        // re-delivery never hands the same session a second copy (see
        // `PendingPublish::reached`).
        if let AppendGate::Pending(id) = gate {
            self.pending_reached(*id, targets.iter().map(|(c, _, _)| c.clone()));
        }
        let mut all_durable = DurableOutcome::Ok;
        for (c, granted, retain) in targets {
            if let Some(id) = window_id {
                if let Some(w) = self.retained_windows.get_mut(&c) {
                    w.seen.insert(topic.to_string(), id);
                }
            }
            all_durable = all_durable.and(self.deliver_to_client(
                &c,
                topic,
                payload,
                min_qos(qos, granted),
                message_expiry,
                app,
                retain,
                gate,
            ));
        }
        (all_durable, matched)
    }

    /// Deliver one message to a single named recipient: live if online (tracking
    /// `QoS` > 0 in flight), else queued if the session is persistent, else dropped. A
    /// [`AppendGate::LiveOnly`] message is never queued: it goes out live or not at all.
    /// The unit of both ordinary and shared (ADR 0015) delivery; `qos` is the
    /// already-downgraded delivery `QoS`.
    /// Returns [`DurableOutcome::Failed`] when a durable enqueue failed terminally —
    /// the caller withholds the publisher's ack so it retries (ADR 0041 T5) — and
    /// [`DurableOutcome::Refused`] when a stated policy refused it, which the caller
    /// turns into an answer the publisher can act on, per protocol version
    /// (0041-T11, issue #238).
    /// `retain` is the flag to put on the wire — set only for a Retain As Published
    /// subscriber on the ordinary path (#198); every other path clears it [MQTT-3.3.1-9].
    ///
    /// `answerable` says whether SOMEBODY IS BEING TOLD about a refusal — a gated
    /// publisher, or a peer awaiting a verdict. It is the whole justification for
    /// suppressing the live send when the durable copy is refused: the message is not
    /// lost, because its owner still holds it and will retry. With `answerable = false`
    /// there is no such owner (a Will, a retained-window back-fill), so suppressing the
    /// live delivery would destroy the message outright — and a Will suppressed during
    /// an incident is the opposite of what [MQTT-3.14.4-3] is for. An UNANSWERABLE
    /// refusal therefore delivers live anyway (recorded nowhere, so nothing is owed) and
    /// is counted as the genuine drop it is (issue #238).
    #[allow(clippy::too_many_arguments)] // the delivery fields, plus the RAP retain flag
    #[inline]
    pub(super) fn deliver_to_client(
        &mut self,
        client: &ClientId,
        topic: &str,
        payload: &Bytes,
        qos: QoS,
        message_expiry: Option<u32>,
        app: &AppProperties,
        retain: bool,
        gate: &AppendGate,
    ) -> DurableOutcome {
        let mut absent = false;
        self.deliver_to_client_noting(
            client,
            topic,
            payload,
            qos,
            message_expiry,
            app,
            retain,
            gate,
            &mut absent,
        )
    }

    /// [`deliver_to_client`](Self::deliver_to_client), for a caller that named the
    /// recipient itself and must know whether it was there: `None` when `client` is
    /// neither connected nor a session this node keeps — or its connection has
    /// already ended, with its `Detach` not yet processed — so nothing was sent and
    /// nothing queued. A peer's acknowledged `$share` delivery asks this, because
    /// "delivered to nobody" is not something it may answer `Stored` for
    /// (ADR 0087).
    #[allow(clippy::too_many_arguments)] // as `deliver_to_client`
    pub(super) fn deliver_to_present_client(
        &mut self,
        client: &ClientId,
        topic: &str,
        payload: &Bytes,
        qos: QoS,
        message_expiry: Option<u32>,
        app: &AppProperties,
        retain: bool,
        gate: &AppendGate,
    ) -> Option<DurableOutcome> {
        let mut absent = false;
        let out = self.deliver_to_client_noting(
            client,
            topic,
            payload,
            qos,
            message_expiry,
            app,
            retain,
            gate,
            &mut absent,
        );
        (!absent).then_some(out)
    }

    /// The body of [`deliver_to_client`](Self::deliver_to_client). `absent` is set
    /// on the one path that hands the message to nobody: the recipient is not
    /// connected and has no session here to queue for.
    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::too_many_lines)] // one decision per delivery path; the replay arm made it 101
    fn deliver_to_client_noting(
        &mut self,
        client: &ClientId,
        topic: &str,
        payload: &Bytes,
        qos: QoS,
        message_expiry: Option<u32>,
        app: &AppProperties,
        retain: bool,
        gate: &AppendGate,
        absent: &mut bool,
    ) -> DurableOutcome {
        let answerable = gate.answerable();
        // DECIDE BEFORE COMMITTING, for the single-target callers too (issue #238).
        // `deliver`'s plan pass already decided for a local fan-out and returned before
        // reaching here, so this fires only for the callers that arrive with ONE target
        // and no plan pass of their own: a peer's answerable shared delivery
        // (`RemoteSharedDeliverAcked`) and the settle-window re-delivery
        // (`redeliver_pending`). Deciding here keeps a refusal effect-free on those paths
        // as well — nothing appended, nothing sent — which is what lets the origin
        // re-select within a shared group, and what keeps `submit_append`'s invariant
        // assert a statement about the WHOLE hub rather than just the local publish path.
        if answerable && self.owes_durable(client, qos) {
            if let Some(r) = self.plan_refusal(true) {
                self.count_refusal(r);
                return DurableOutcome::Refused(r);
            }
        }
        let message = Message {
            topic: topic.to_string(),
            payload: payload.clone(),
            qos,
            retain,
            app: app.clone(),
            expires_at: message_expiry.map(|s| self.clock.now_epoch_secs() + u64::from(s)),
        };
        // The broker's own `$SYS` messages are live only (ADR 0084): no durable record,
        // and nothing for a session that is not connected.
        let persistent = self.is_persistent(client) && !matches!(gate, AppendGate::LiveOnly);
        if let Some(online) = self.online.get(client) {
            let (conn_id, tx) = (online.conn_id, online.tx.clone());
            // Durability follows the SESSION, not the connection (#124). A persistent
            // subscriber is owed redelivery of anything unacknowledged, so the record
            // has to exist before the packet reaches the wire — otherwise a crash in
            // between loses a message the publisher was already acked for, and there is
            // no trace of it anywhere. A clean session is skipped because it has nothing
            // to resume into, and `QoS` 0 because at-most-once owes no redelivery.
            //
            // Since issue #242 the append runs OFF-loop, in this session's lane; the
            // live send moves with it into the `AppendDone` handler, which is what
            // keeps the durable-before-wire ordering structural: the send site
            // literally receives the offset from the completion.
            if persistent && qos != QoS::AtMostOnce {
                // ADR 0089: sent now and held; the subscriber's PUBACK or the fallback
                // write discharges the publisher's obligation, whichever comes first.
                // Behind a write in flight on its topic it waits for that write instead
                // of being written too (Amendment 3).
                match self.elidable(client, &message, gate) {
                    super::elision::Elidable::Now => {
                        return self.elide(client, &tx, &message, message_expiry, retain, gate);
                    }
                    super::elision::Elidable::Behind => {
                        return self.queue_behind(
                            client,
                            conn_id,
                            &message,
                            message_expiry,
                            retain,
                            gate,
                        );
                    }
                    super::elision::Elidable::No => {}
                }
                // Written instead: what this session still holds on the topic, and what
                // waits behind a write on it, is written first, so the store keeps the
                // wire's order (Amendment 1 A5, Amendment 3).
                self.flush_elided_topic(client, &message.topic);
                return match self.submit_append(
                    client,
                    &message,
                    message_expiry,
                    gate,
                    Some(conn_id),
                ) {
                    Submitted::Queued => DurableOutcome::Ok,
                    // Returns BEFORE any live send: delivering live with no durable
                    // record promises a redelivery the store cannot honour, and the
                    // publisher — which is about to be refused — would retry into a
                    // duplicate carrying no DUP flag and no offset to truncate.
                    Submitted::Refused(r) if answerable => DurableOutcome::Refused(r),
                    // UNANSWERABLE refusal (a Will, a retained-window back-fill):
                    // nobody will be told and nobody will retry, so the live send is
                    // the only way the message reaches its subscriber at all.
                    // `submit_append` already counted the lost durable copy as the
                    // genuine drop it is. No offset: nothing promises a redelivery.
                    // If earlier appends for this SAME client are still in flight, a
                    // direct send would OVERTAKE their post-durable live sends — the
                    // exact rule the `QoS` 0 branch below states — so it rides the
                    // lane as a passthrough instead; a saturated lane sheds it
                    // (already counted at submit): an unanswerable refusal accepts
                    // loss by definition, and reordering is what nothing permits.
                    Submitted::Refused(_) => {
                        // A cursor is reading this session's log (0041-T18/T19): a copy
                        // with no place in it would overtake the unread tail, and
                        // reordering is what nothing permits.
                        if self.replays.contains_key(client) {
                            self.note_delivery_dropped(
                                client,
                                "queue_full",
                                &message,
                                retain,
                                message_expiry,
                            );
                            return DurableOutcome::Ok;
                        }
                        if self
                            .append_lanes
                            .get(client)
                            .is_some_and(|l| l.outstanding > 0)
                        {
                            let _ = self.submit_passthrough(
                                client,
                                &message,
                                message_expiry,
                                Some(conn_id),
                            );
                            return DurableOutcome::Ok;
                        }
                        if self.send_to_client(client, &tx, &message, retain, message_expiry, None)
                        {
                            if let Some(m) = &self.metrics {
                                m.publish_delivered(qos_num(qos));
                            }
                        }
                        DurableOutcome::Ok
                    }
                    // The lane is full: fail closed exactly like a failed store write
                    // (the caller withholds the publisher's ack so it retries).
                    Submitted::Full => DurableOutcome::Failed,
                };
            }
            if persistent {
                match self.replays.get(client).map(|c| c.qos0) {
                    Some(Qos0Mode::Write) => {
                        return self.write_behind_replay(client, &message, message_expiry, gate);
                    }
                    // A cut resume replay (0041-T19): its unread tail can hold written
                    // `QoS` 0, which a live one must not overtake. At-most-once permits
                    // the drop.
                    Some(Qos0Mode::Drop) => {
                        if let Some(m) = &self.metrics {
                            m.publish_dropped("backlog-overflow");
                        }
                        debug!(client = %client.0, topic = %message.topic,
                               "shedding QoS 0 for a session reading back its log");
                        self.note_delivery_dropped(
                            client,
                            "queue_full",
                            &message,
                            retain,
                            message_expiry,
                        );
                        return DurableOutcome::Ok;
                    }
                    Some(Qos0Mode::Live) | None => {}
                }
            }
            // No append owed (`QoS` 0, or a clean session). If earlier appends for
            // this SAME client are still in flight, a direct send would overtake
            // their post-durable live sends — route it through the lane as a
            // passthrough job so per-client wire order survives the motion
            // (issue #242). The common case (no lane, or an idle one) stays a
            // direct on-loop send with zero added latency.
            if self
                .append_lanes
                .get(client)
                .is_some_and(|l| l.outstanding > 0)
            {
                // `Queued` delivers in order at completion. A saturated lane sheds
                // instead: at-most-once permits dropping (already counted), and
                // sending directly would REORDER, which nothing permits.
                let _ = self.submit_passthrough(client, &message, message_expiry, Some(conn_id));
                return DurableOutcome::Ok;
            }
            if self.send_to_client(client, &tx, &message, retain, message_expiry, None) {
                if let Some(m) = &self.metrics {
                    m.publish_delivered(qos_num(qos));
                }
            } else if qos != QoS::AtMostOnce {
                // A `QoS` > 0 message is only ever NOT handed over here because the
                // connection has already ended: its task is gone and its `Detach` is
                // still queued behind the commands ahead of it, so `online` had not
                // caught up (`send_to_client` has just reaped it). There is no
                // session to queue for on this branch, so nobody took the message —
                // the same outcome as the fall-through below, a moment early, and
                // the likelier way for a consumer to be gone when the hub is busy.
                *absent = true;
            }
            return DurableOutcome::Ok;
        }
        if persistent {
            // Offline but persistent: queue for replay on reconnect.
            return match self.submit_append(client, &message, message_expiry, gate, None) {
                Submitted::Queued => DurableOutcome::Ok,
                // At-most-once owes no redelivery, so a refused enqueue for it is a
                // genuine drop with nothing to refuse the publisher for — the same
                // rule the online branch states by not appending at `QoS` 0 at all.
                // (Reachable when a `QoS` ≥ 1 publish is downgraded to a `QoS` 0
                // subscription, which is exactly the case that owes nothing.)
                Submitted::Refused(_) if qos == QoS::AtMostOnce => DurableOutcome::Ok,
                // Unanswerable and offline: there is no live send to fall back on, so
                // the message is genuinely gone. `submit_append` counted it; reporting
                // a refusal to a caller that has nobody to refuse would only turn a
                // drop into a spurious withhold of an unrelated publisher's ack.
                Submitted::Refused(_) if !answerable => DurableOutcome::Ok,
                Submitted::Refused(r) => DurableOutcome::Refused(r),
                Submitted::Full => DurableOutcome::Failed,
            };
        }
        *absent = true;
        DurableOutcome::Ok
    }

    /// Route a message to the shared subscriptions matching `topic`: for each group,
    /// select exactly one member across the **whole cluster** (round-robin) and
    /// deliver to it — locally, or via a targeted `SharedDeliver` to the member's
    /// node (ADR 0015). The originating node is the sole selector, so there is no
    /// double delivery.
    /// Returns a non-`Ok` [`DurableOutcome`] when a chosen LOCAL member's durable enqueue
    /// failed or was refused — the same contract as [`deliver_local`](Self::deliver_local),
    /// and for the same reason: a shared subscriber is a
    /// persistent subscriber owed redelivery, so an acked-but-unrecorded message is the
    /// #124/#164 loss whether it arrived via an ordinary or a shared subscription.
    ///
    /// A member chosen on a PEER is ANSWERABLE since 0041-T12 (issue #238): a gated
    /// `QoS` ≥ 1 delivery to a proto-7 peer goes out as
    /// [`PeerMessage::SharedDeliverAcked`] and becomes an obligation on the pending
    /// publish — same seq space, same sweep retransmission, same cap — so the publisher's
    /// ack waits for the owning node to actually take the message. It replaces a
    /// four-state outcome with a three-state one: stored on the chosen member's node,
    /// stored on a RE-SELECTED member, or nobody took it and the publisher still owns it.
    /// The fourth state — nobody took it AND the publisher was acked — is the #238 defect
    /// and no longer reachable. `QoS` 0 deliveries and proto-6 peers keep today's
    /// fire-and-forget `SharedDeliver`: nothing is owed, or the link cannot carry the
    /// answer (a documented rolling-upgrade skew residual).
    ///
    /// Returns `(durable, placed)`. `placed` is true iff at least one matching group
    /// selected a member for this message (issue #613 item 2.1). It is the second
    /// half of the evidence `publish` needs before it releases an ack early:
    /// `matched` counts ORDINARY subscribers only, so a publish that reached nobody
    /// through `deliver` but was taken by a shared group is NOT a zero-reach fan-out
    /// and must not be held against the routing view. `chosen.is_some()` is exactly
    /// as strong as today's ack evidence and no stronger: a local member's storage
    /// is gated by `append_gate`, and a `QoS` >= 1 member on a verdict-capable peer
    /// becomes a `ForwardObligation` the publisher's ack already waits on. The
    /// proto-6 remote case is the documented skew residual, unchanged either way.
    #[allow(clippy::too_many_arguments)] // the delivery fields, plus the gate and live-only
    #[allow(clippy::too_many_lines)] // one commit pass per plan; the shard arm is part of it
    pub(super) fn deliver_shared(
        &mut self,
        topic: &str,
        payload: &Bytes,
        qos: QoS,
        message_expiry: Option<u32>,
        app: &AppProperties,
        gate: Option<u64>,
        live_only: bool,
    ) -> (DurableOutcome, bool) {
        let answerable = gate.is_some();
        // ADR 0093 Amendment 4: the other shards' members as each last published them.
        self.refresh_foreign_routing();
        // A live-only message (the broker's `$SYS`, ADR 0084) reaches an offline member
        // nowhere: not here, and not on a peer, which treats a forwarded `$SYS` message
        // the same way.
        let append_gate = if live_only {
            AppendGate::LiveOnly
        } else {
            gate.map_or(AppendGate::None, AppendGate::Pending)
        };
        let mut all_durable = DurableOutcome::Ok;
        // Issue #613 item 2.1. See the return site for the full semantics; the one
        // rule is that this may only be set where a member was actually SELECTED.
        let mut placed = false;
        let qos0_bytes = (qos == QoS::AtMostOnce).then(|| {
            self.subscriber_limits.max_outbound_bytes.map_or(0, |_| {
                crate::backpressure::message_parts_bytes(topic, payload.len(), app)
            })
        });
        for mut plan in self.plan_shared(topic) {
            // At COMMIT time: a preceding matching group may have consumed this
            // member's last slot since all groups were planned — in its outbound
            // queue (`QoS` 0, #482) or in its append lane (issue #1219). Never retry
            // a send; change the target only BEFORE any enqueue.
            self.replan_shared_under_pressure(topic, &mut plan, qos, qos0_bytes, live_only);
            // COMMIT the plan: advance the cursor exactly as `select_shared` would
            // have — including when no member was choosable (the rotation was spent).
            // Update in place. `HashMap::insert` keeps the OLD key and drops the
            // new one, so cloning a key for an entry that already exists was pure
            // waste — two allocations per group per publish, thrown away.
            match plan.key_if_new {
                Some(owned) => {
                    self.shared_cursor
                        .insert(plan.key_hash, (owned, plan.next_cursor));
                }
                None => {
                    if let Some((_, c)) = self.shared_cursor.get_mut(&plan.key_hash) {
                        *c = plan.next_cursor;
                    }
                }
            }
            let key_hash = plan.key_hash;
            let Some(chosen) = plan.chosen else {
                // The last silent discard on this path (issue #504). Every other
                // way a publish can end is counted; this one was a `debug!` and a
                // `continue`, so a message that matched a group and reached no
                // member left no trace at any log level an operator runs.
                //
                // `choose_shared_index` makes this narrow on purpose — it falls
                // back past the online check to a local persistent member, and
                // then to ANY remote member "so the message is not dropped" — so
                // reaching here needs a group whose every candidate is local,
                // offline and absent from `session_expiry`, with no remote member
                // at all. That is why it did NOT explain lane E's shortfall (the
                // peer-link queues did). It is counted anyway: a discard that
                // cannot be seen is worse than a rare one, and if this ever does
                // fire the reason names itself.
                if let Some(m) = &self.metrics {
                    m.publish_dropped("no-shared-member");
                }
                debug!(topic = %topic, "shared group has no reachable member");
                continue;
            };
            let delivered_qos = min_qos(qos, chosen.qos);
            // Item 2.1: this group PLACED the message with a member. Set here, after
            // the `let Some(chosen) = plan.chosen else { ... continue; }` arm above
            // has already skipped every group that reached nobody, so the flag can
            // only be true where a member was actually selected.
            placed = true;
            match chosen.node {
                None => {
                    // ADR 0092 T5: a member another shard owns is delivered there.
                    if !self.owns(&chosen.client) {
                        self.hand_off(super::shards::ShardTarget::Shared {
                            client: chosen.client,
                            qos: delivered_qos,
                            key_hash,
                            tried: Vec::new(),
                        });
                        continue;
                    }
                    // Item 3.5, counted where the target is COMMITTED. NOT in
                    // `plan_shared`: `shared_plan_owes_durable` (hub/policy.rs) also
                    // calls that as a pure peek under brownout, so counting there
                    // would count messages that were never selected at all — and the
                    // peek exists precisely because it consumes no turn. This arm and
                    // the `Some(node)` one below are the two arms of one `match` on
                    // one `chosen`, so exactly one of them runs per PLACED message:
                    // double counting is excluded by construction, not by argument.
                    if let Some(m) = &self.metrics {
                        m.shared_selected("local");
                    }
                    all_durable = all_durable.and(self.deliver_to_client(
                        &chosen.client,
                        topic,
                        payload,
                        delivered_qos,
                        message_expiry,
                        app,
                        false, // shared delivery clears RETAIN (#198)
                        &append_gate,
                    ));
                }
                Some(node) => {
                    // Item 3.5's other arm — see the `None` arm above for why this
                    // is counted at commit and why the two can never both run.
                    if let Some(m) = &self.metrics {
                        m.shared_selected("remote");
                    }
                    let answerable_remote = answerable
                        && qos_num(delivered_qos) >= 1
                        && self.peer_proto(&node) >= PROTO_FORWARD_VERDICT;
                    match (answerable_remote, gate) {
                        (true, Some(id)) => self.register_forward(
                            id,
                            ForwardObligation {
                                node: node.clone(),
                                kind: ForwardKind::Shared {
                                    // Cloned only on this branch (QoS >= 1 to a
                                    // remote member on a verdict-capable link),
                                    // from the copy the cursor map already holds —
                                    // so the common path never builds it at all.
                                    key: self
                                        .shared_cursor
                                        .get(&key_hash)
                                        .map(|(k, _)| k.clone())
                                        .unwrap_or_default(),
                                    client: chosen.client.clone(),
                                    qos: delivered_qos,
                                    tried: vec![(Some(node), chosen.client.clone())],
                                    sent: false,
                                },
                            },
                        ),
                        _ => self.send_shared_to_peer(
                            &node,
                            &chosen.client,
                            topic,
                            payload,
                            delivered_qos,
                            message_expiry,
                            app,
                        ),
                    }
                }
            }
        }
        self.flush_handoffs(
            topic,
            payload,
            qos,
            false,
            message_expiry,
            app,
            &append_gate,
        );
        // The second element is `shared_placed` (issue #613 item 2.1): true iff at
        // least one iteration above reached a `Some(chosen)` and attempted a
        // delivery or a forward for it. It must be FALSE for the
        // `None => { publish_dropped("no-shared-member"); continue; }` arm — a
        // group that MATCHED but placed nothing is not evidence — and TRUE for
        // every `chosen.node` arm (local `deliver_to_client`, remote
        // `register_forward`, remote fire-and-forget `send_shared_to_peer`)
        // REGARDLESS of the `DurableOutcome`: a failed append is a withheld ack on
        // its own terms, not an absence of evidence. Widening it to "a shared group
        // matched the topic" turns item 2.1 into a false-ack bug.
        (all_durable, placed)
    }

    /// Re-select within a shared group after the chosen member's node refused
    /// (0041-T12, issue #238).
    ///
    /// A shared group exists precisely so that one member being unable to take a message
    /// is a re-balance, not a cluster-wide publish refusal. Each candidate is tried at
    /// most once per publish (`tried`), so the pass is bounded; only an EXHAUSTED pass
    /// answers the publisher, with the last refusal it saw — or a withhold when the last
    /// answer claimed nothing.
    ///
    /// `why` decides where the delivery may go ([`Reselect`]): away from a member
    /// that refused or cannot be reached, only to one that can take it now; away
    /// from a member that is GONE (ADR 0087), to any member the group has left — one
    /// that cannot be reached included, where it is owed and held, exactly as a
    /// first placement would be — and with none left, to the publisher's
    /// acknowledgement ([`shared_placement_exhausted`](Self::shared_placement_exhausted));
    /// away from a member whose append lane is full (issue #1219), as from one that
    /// refused, but to a bounded number of members
    /// ([`SHARED_LANE_FULL_TRIES`](super::forwarding::SHARED_LANE_FULL_TRIES)).
    #[allow(clippy::too_many_lines)] // one re-selection loop; the group key (0041-T22) made it 101
    pub(super) fn reselect_shared(
        &mut self,
        id: u64,
        obligation: ForwardObligation,
        why: Reselect,
    ) {
        // ADR 0093 Amendment 4: the other shards' members as each last published them,
        // as a deal made now would read them.
        self.refresh_foreign_routing();
        let gone_from = obligation.node;
        // A member of this node's, on another shard (ADR 0093 Amendment 5), is listed
        // without a node.
        let gone_here = gone_from == self.node_id;
        let ForwardKind::Shared {
            key,
            client: gone_member,
            qos: gone_qos,
            mut tried,
            ..
        } = obligation.kind
        else {
            return;
        };
        let lane_full = matches!(why, Reselect::LaneFull);
        let mut last = match why {
            Reselect::Elsewhere(last) => Some(last),
            // Nothing was stored and there is nothing to tell a publisher: if no
            // member takes it, the acknowledgement is withheld.
            Reselect::LaneFull => Some(DurableOutcome::Failed),
            Reselect::MemberGone => None,
        };
        // A member that is gone leaves the delivery free to be placed where a first
        // placement could go. Not for a publish the drain gated: it has a deadline
        // and nobody to retry it, and does not wait for a member out of reach.
        let only_now = last.is_some() || self.drain_gated.contains(&id);
        loop {
            let Some(p) = self.pending_publishes.get(id) else {
                return; // already resolved (cap eviction, an earlier terminal answer)
            };
            let (topic, payload, qos, message_expiry, app) = (
                p.topic.clone(),
                p.payload.clone(),
                p.qos,
                p.message_expiry,
                p.app().clone(),
            );
            let members = self.shared_members(&topic, &key);
            // Whether the group has anybody besides the member that went. (That
            // member can still be listed: its node's refusal arrives before the
            // membership snapshot that drops it.)
            let others = group_has_others(&members, &gone_from, gone_here, &gone_member);
            let candidates =
                self.reselect_candidates(members, &tried, only_now, lane_full, qos, &key);
            let Some(chosen) = self.select_shared(&key, &candidates) else {
                debug!(
                    publish = id, group = %key.0,
                    "shared re-selection exhausted; answering the publisher"
                );
                if let Some(last) = last {
                    self.shared_exhausted(id, &key, &tried, last, lane_full);
                } else {
                    let held = HeldShare::new(key, gone_from, gone_member, gone_qos, tried);
                    self.shared_placement_exhausted(id, held, others);
                }
                return;
            };
            let delivered_qos = min_qos(qos, chosen.qos);
            tried.push((chosen.node.clone(), chosen.client.clone()));
            let Some(node) = chosen.node.clone() else {
                let out = self.deliver_to_shared_member(
                    id,
                    shared_cursor_hash(&key.0, &key.1),
                    &tried,
                    &chosen.client,
                    delivered_qos,
                    &topic,
                    &payload,
                    qos,
                    message_expiry,
                    &app,
                );
                match out {
                    // `Ok` = the append is SUBMITTED (issue #242): the obligation is
                    // in `appends_outstanding`, so this releases nothing early.
                    DurableOutcome::Ok => self.try_complete_pending(id),
                    DurableOutcome::Failed => self.drop_pending(id),
                    // This member cannot take it either: keep re-balancing.
                    DurableOutcome::Refused(r) => {
                        last = Some(DurableOutcome::Refused(r));
                        continue;
                    }
                }
                return;
            };
            if qos_num(delivered_qos) >= 1 && self.peer_proto(&node) >= PROTO_FORWARD_VERDICT {
                self.register_forward(
                    id,
                    ForwardObligation {
                        node,
                        kind: ForwardKind::Shared {
                            key,
                            client: chosen.client.clone(),
                            qos: delivered_qos,
                            tried,
                            sent: false,
                        },
                    },
                );
            } else {
                // Nothing is owed (`QoS` 0), or the link cannot carry an answer: today's
                // fire-and-forget delivery, and the obligation ends here.
                self.send_shared_to_peer(
                    &node,
                    &chosen.client,
                    &topic,
                    &payload,
                    delivered_qos,
                    message_expiry,
                    &app,
                );
                self.try_complete_pending(id);
            }
            return;
        }
    }

    /// The members a re-selected delivery may go to ([`reselect_shared`](Self::reselect_shared)).
    fn reselect_candidates(
        &self,
        members: Vec<SharedCandidate>,
        tried: &[(Option<NodeId>, ClientId)],
        only_now: bool,
        lane_full: bool,
        qos: QoS,
        key: &SharedKey,
    ) -> Vec<SharedCandidate> {
        // A delivery full lanes keep refusing stops moving after a few tries. Every
        // member it was offered to counts, whatever the reason it left that member.
        if lane_full && tried.len() >= super::forwarding::SHARED_LANE_FULL_TRIES {
            return Vec::new();
        }
        let mut candidates: Vec<SharedCandidate> = members
            .into_iter()
            .filter(|c| !tried.iter().any(|(n, cl)| *n == c.node && *cl == c.client))
            // A delivery MOVES only to a member that can take it NOW. A member
            // that cannot be reached — it stays in its group since ADR 0087 D1 —
            // is where a publish is placed when its group has nobody else,
            // never where one is moved to from a member that is still there:
            // the member it would leave is not tried again, so the move could
            // only strand it. With no member left that can take it, the pass is
            // exhausted and the publisher hears the last answer, as it did when
            // a lost link removed the member from the group.
            .filter(|c| !only_now || self.shared_member_can_take_it_now(c))
            // Nor to a member here whose append lane is full (issue #1219): the
            // delivery would be rejected at submit and fail the publish closed,
            // as a first placement no longer does while the group has a member
            // with room.
            .filter(|c| c.node.is_some() || self.lane_admits_delivery(&c.client))
            .collect();
        // Nor to a member here whose writes are failing (issue #1219), if it owes an
        // append and another member is online and can take the delivery now — the
        // deal's own rule, which never trades an online member for queueing at an
        // offline one. Left with nobody else, the failing member keeps its place:
        // the store answers, where passing it over could only withhold the publish.
        let failing = |c: &SharedCandidate| {
            c.node.is_none()
                && self.owes_durable(&c.client, min_qos(qos, c.qos))
                && !self.lane_takes_share_turn(&c.client)
        };
        if candidates.iter().any(failing)
            && candidates
                .iter()
                .any(|c| !failing(c) && c.online && self.shared_member_can_take_it_now(c))
        {
            candidates.retain(|c| !failing(c));
        }
        // Nor to a member here that cannot keep up (`share_member_behind`), by the same
        // rule: only while another member is online and can take the delivery now — and,
        // while the deal prefers this node's members, one on this node, as the first deal
        // decides (`replan_shared_under_pressure`). A member here that is behind still
        // holds the message in its own queue.
        let behind = |c: &SharedCandidate| {
            c.node.is_none() && self.share_member_behind(&c.client, min_qos(qos, c.qos))
        };
        // The locality decision `select_shared` makes next, from the same cursor.
        let prefer_local = self.prefer_local_now(self.shared_cursor_raw(key));
        if candidates.iter().any(behind)
            && candidates.iter().any(|c| {
                !behind(c)
                    && c.online
                    && (!prefer_local || c.node.is_none())
                    && self.shared_member_can_take_it_now(c)
            })
        {
            candidates.retain(|c| !behind(c));
        }
        candidates
    }

    /// Every member of group `key` was tried for pending publish `id`; `last` is the
    /// final answer. A publish the hub gated itself during the drain (ADR 0083) has
    /// nobody to retry it, however the pass ended — members refusing it (their nodes in
    /// a brownout, before any side effect) or their nodes dying: the first one tried
    /// that is still in the group and can be handed it gets it unanswered, as the group
    /// would have had the drain not gated it. A member on a node declared dead is still
    /// in its group (ADR 0087 D1) and has no link, so it is passed over. A member whose
    /// node died may have delivered it first, so this path is at least once, even at
    /// `QoS` 2 (as the re-selection after a peer's death already is). Anything else
    /// answers the publisher.
    ///
    /// `lane_full`: the pass began with a member's node refusing the delivery for a
    /// full append lane (issue #1219). That node counted nothing, because another
    /// member might take the message; when none did and the acknowledgement is
    /// withheld, the lost delivery is counted here, once, under the reason a full
    /// lane has always been counted under.
    fn shared_exhausted(
        &mut self,
        id: u64,
        key: &SharedKey,
        tried: &[(Option<NodeId>, ClientId)],
        last: DurableOutcome,
        lane_full: bool,
    ) {
        if self.drain_gated.contains(&id) {
            self.deliver_shared_plain(id, key, tried);
            self.try_complete_pending(id);
            return;
        }
        if let DurableOutcome::Refused(r) = last {
            self.refuse_pending(id, r);
            return;
        }
        if lane_full {
            warn!(
                publish = id, group = %key.0, offered = tried.len(),
                "no $share member this publish was offered to could take it: \
                 append lanes full; ack withheld (the publisher retries)"
            );
            if let Some(m) = &self.metrics {
                m.publish_dropped("append-backlog-full");
            }
        }
        self.drop_pending(id);
    }

    /// The member a `$share` delivery of pending publish `id` was owed to is gone,
    /// and its group (`held.key`) has no member left that it has not been offered
    /// to (`held.tried`).
    ///
    /// `others` is whether the group still has anybody besides the member that
    /// went. With nobody, the publish has no subscriber in this group any more and
    /// is resolved as one nobody subscribes to: acknowledged — after the last look
    /// every discharged obligation gets (the next sweep pass, which holds while the
    /// mesh is not whole: a member this node holds alive and cannot see may have a
    /// member of the group). With somebody — members that refused it, or were left
    /// because they could not be reached, earlier in this publish's life — nothing
    /// can be claimed either way, and the acknowledgement is withheld: the
    /// publisher retries, and its retry is placed afresh.
    ///
    /// In durable mode a group left with nobody because a node was resolved is not
    /// answered yet (issue #1028): the members that went with the node may be
    /// persistent sessions moving to a new owner, which announces them when its
    /// takeover lands. The delivery is held ([`HeldShare`]) and placed again at each
    /// sweep tick ([`retry_held_shares`](Self::retry_held_shares)); the publisher is
    /// answered as above only when [`REROUTE_GRACE_TICKS`] pass with the group still
    /// empty. Plain mode has no new owner (ADR 0087 O4): answered at once, as before.
    ///
    /// A publish the hub gated itself during the drain takes its fallback, as in
    /// [`shared_exhausted`](Self::shared_exhausted).
    fn shared_placement_exhausted(&mut self, id: u64, mut held: HeldShare, others: bool) {
        if self.drain_gated.contains(&id) {
            self.deliver_shared_plain(id, &held.key, &held.tried);
            self.try_complete_pending(id);
            return;
        }
        if others {
            self.drop_pending(id);
            return;
        }
        // Issue #1028: held, for a node resolved just now in durable mode or for one
        // still counting down; MQTT owes the message to persistent members, and a
        // new owner announces them as its takeover lands.
        let ticks = if self.resolving_unreachable && self.durable_plane.is_some() {
            REROUTE_GRACE_TICKS
        } else {
            self.share_hold_ticks.unwrap_or(0)
        };
        if ticks > 0 {
            let gone = held.gone_from.clone();
            held.tried.retain(|(node, _)| node.as_ref() != Some(&gone));
            held.ticks = ticks;
            debug!(
                publish = id, group = %held.key.0, ticks,
                "the $share group was left with nobody when its node was resolved; \
                 holding the delivery for a new owner to announce its members"
            );
            self.pending_publishes.hold_share(id, held);
            return;
        }
        // The group's last members went with a node confirmed gone (ADR 0087 D2) —
        // or, in durable mode, nobody announced them in the countdown since:
        // acknowledged, and counted (D9).
        if self.resolving_unreachable || self.share_hold_ticks.is_some() {
            if let Some(m) = &self.metrics {
                m.publish_resolved_undeliverable_by("no-shared-member", 1);
            }
        }
        // On a settled view "the group has nobody" can be stood behind now, as it
        // is for a publish that arrives a moment later and finds no group at all.
        if !self.routing_unsettled() {
            self.try_complete_pending(id);
            return;
        }
        if let Some(p) = self.pending_publishes.get_mut(id) {
            p.reroute_grace = Some(1);
        }
    }

    /// Deliver pending publish `id` to the first of `tried` still in group `key`,
    /// unanswered: a peer member gets a plain `SharedDeliver`, a local one an ungated
    /// delivery (live, a refused durable copy a counted drop). Not counted in
    /// `publish_forwarded` again: it was counted when first delivered to the group.
    fn deliver_shared_plain(
        &mut self,
        id: u64,
        key: &SharedKey,
        tried: &[(Option<NodeId>, ClientId)],
    ) {
        self.refresh_foreign_routing();
        let Some(p) = self.pending_publishes.get(id) else {
            return;
        };
        let (topic, payload, qos, message_expiry, app) = (
            p.topic.clone(),
            p.payload.clone(),
            p.qos,
            p.message_expiry,
            p.app().clone(),
        );
        let members = self.shared_members(&topic, key);
        // "Still in the group" is not enough since ADR 0087 D1: a member whose node
        // has no link stays in its group, and there is no link to hand it this on.
        // A local member needs no such test here, unlike in a re-selection
        // ([`shared_member_can_take_it_now`](Self::shared_member_can_take_it_now)):
        // this hand-off is ungated, and `deliver_to_client` below already does what
        // can be done for one that is offline.
        let Some(member) = tried.iter().find_map(|(node, client)| {
            members.iter().find(|c| {
                c.node == *node
                    && c.client == *client
                    && c.node
                        .as_ref()
                        .is_none_or(|home| self.peers.contains_key(home))
            })
        }) else {
            // Nobody it was offered to can be handed it: the message ends here.
            // The group exists and none of its members can be reached — the reason
            // this counter already has (issue #973, the drain's share of it).
            if let Some(m) = &self.metrics {
                m.publish_dropped("no-shared-member");
            }
            return;
        };
        let delivered_qos = min_qos(qos, member.qos);
        match &member.node {
            Some(node) => {
                if let Some(peer) = self.peers.get(node) {
                    let _ = peer.tx.send(events::origin_frame(
                        peer,
                        PeerMessage::SharedDeliver {
                            client: member.client.0.to_string(),
                            topic,
                            payload: payload.to_vec(),
                            qos: delivered_qos as u8,
                            message_expiry,
                            app: app_to_wire(&app),
                        },
                        &app,
                    ));
                }
            }
            // ADR 0093 Amendment 4: a member another shard owns takes it there.
            None if !self.owns(&member.client) => {
                self.hand_off(super::shards::ShardTarget::Shared {
                    client: member.client.clone(),
                    qos: delivered_qos,
                    key_hash: shared_cursor_hash(&key.0, &key.1),
                    tried: Vec::new(),
                });
                self.flush_handoffs(
                    &topic,
                    &payload,
                    qos,
                    false,
                    message_expiry,
                    &app,
                    &AppendGate::None,
                );
            }
            None => {
                let _ = self.deliver_to_client(
                    &member.client,
                    &topic,
                    &payload,
                    delivered_qos,
                    message_expiry,
                    &app,
                    false,
                    &AppendGate::None,
                );
            }
        }
    }

    /// Every member of group `key`, here and on peers, as far as `topic` matches it.
    fn shared_members(&self, topic: &str, key: &SharedKey) -> Vec<SharedCandidate> {
        self.shared_candidates(topic)
            .into_iter()
            .find(|(k, _)| k == key)
            .map(|(_, cs)| cs)
            .unwrap_or_default()
    }

    /// Whether `member` can be handed a delivery now, by the selector's own rules:
    /// a local member that is online, or persistent (it queues); a remote member
    /// whose node has a link (it is delivered to, or queues at its home). What is
    /// left is a member that cannot be reached — on a node whose link is down or
    /// that membership holds dead — which a publish may be owed to and held for, but
    /// which nothing is moved to.
    pub(super) fn shared_member_can_take_it_now(&self, member: &SharedCandidate) -> bool {
        match &member.node {
            None => member.online || self.is_persistent(&member.client),
            Some(home) => self.peers.contains_key(home),
        }
    }

    /// The shared groups matching `topic`, each with its global candidate list:
    /// local members (`node` = None) first — this shard's, then the online members other
    /// shards own, in shard order (ADR 0093 Amendment 4) — then each peer's members in
    /// node-id order, so the round-robin cursor is stable (ADR 0015 §2).
    pub(super) fn shared_candidates(&self, topic: &str) -> Vec<SharedMatch> {
        let mut by_key: BTreeMap<SharedKey, Vec<SharedCandidate>> = BTreeMap::new();
        // Borrow each matching group's members (ADR 0010 T8): clone only what we keep — the
        // key and each candidate — not the whole member list per publish.
        self.shared
            .for_each_matching(topic, |group, filter, members| {
                let entry = by_key
                    .entry((group.to_string(), filter.to_string()))
                    .or_default();
                for (client, qos) in members {
                    let online = self.online.contains_key(client);
                    entry.push(SharedCandidate {
                        node: None,
                        client: client.clone(),
                        qos: *qos,
                        online,
                    });
                }
            });
        // ADR 0093 Amendment 4: the online members other shards own, as `plan_shared`'s
        // `foreign_shared_candidates` lists them.
        for (_, partition) in self.foreign_partitions() {
            for (group, filter, members) in partition.shared.matching_refs(topic) {
                let entry = by_key
                    .entry((group.to_string(), filter.to_string()))
                    .or_default();
                for (client, qos) in members.iter().take(members.online_count()) {
                    entry.push(SharedCandidate {
                        node: None,
                        client: client.clone(),
                        qos: *qos,
                        online: true,
                    });
                }
            }
        }
        // Via the same index and the same sorted-node order `plan_shared` uses.
        // This is the cold reselect path, not the per-publish one, but the two
        // representations must produce IDENTICALLY ORDERED candidate lists —
        // the round-robin cursor indexes into them, so a divergence here would
        // make a reselection disagree with the selection it is replacing.
        let index = &self.remote_shared_index;
        let by_filter = &self.remote_by_filter;
        let remote = &self.remote_shared;
        index.for_each_matching(topic, |filter| {
            let Some(by_group) = by_filter.get(filter) else {
                return;
            };
            for (group, locations) in by_group {
                for (node, idx) in locations {
                    let Some(g) = remote.get(node).and_then(|groups| groups.get(*idx)) else {
                        continue;
                    };
                    let entry = by_key
                        .entry((group.clone(), filter.to_string()))
                        .or_default();
                    for (client, qos, online) in &g.members {
                        entry.push(SharedCandidate {
                            node: Some(node.clone()),
                            client: client.clone(),
                            qos: *qos,
                            online: *online,
                        });
                    }
                }
            }
        });
        by_key.into_iter().collect()
    }

    /// The CONSTANT-TIME PATH of [`plan_shared`](Self::plan_shared), extracted so
    /// the caller stays inside its line budget: `Some` when this group is answered
    /// by a local online member and no peer can outrank it, `None` when the caller
    /// must fall through and build the full candidate list.
    ///
    /// With locality on (the default since #511) a group that has ANY online member
    /// on this node is answered by that member, and which local member takes the
    /// turn is an index into the group's online prefix — so the whole decision is
    /// one lookup, independent of how many members the group has. That is the
    /// property that lets one `$share` group serve both a six-member fan-in tenant
    /// and a broadcast group of tens of thousands. Building a candidate per member
    /// to then discard all but one was linear in group size and cost ~42ns per
    /// member per publish.
    ///
    /// Since issue #613 item 3.4 the locality preference is a per-message window
    /// over this group's cursor rather than a bare knob read, so the cursor must be
    /// read BEFORE the fast path can be taken. A group with no online local member
    /// never had a fast path and still pays nothing: the `online_count` test gates
    /// the hash exactly as before.
    fn plan_local_fast(
        &self,
        group: &str,
        filter: &str,
        members: &mqtt_core::shared::GroupMembers,
    ) -> Option<SharedPlan> {
        if members.online_count() == 0 {
            return None;
        }
        let key_hash = shared_cursor_hash(group, filter);
        let existing = self
            .shared_cursor
            .get(&key_hash)
            .filter(|(k, _)| k.0.as_str() == group && k.1.as_str() == filter);
        let cursor = existing.map_or(0, |(_, c)| *c);
        if !self.prefer_local_now(cursor) {
            return None;
        }
        // ADR 0093 Amendment 1: with shards, a group with an online member this shard
        // owns deals among those alone — the delivery stays on this shard, no hand-off
        // — and reaches the other shard's members only when it owns none online. Each
        // shard keeps its own cursor, so its members take equal turns.
        let own = if self.shard_count > 1 {
            members.own_online_count()
        } else {
            0
        };
        let (pick, rotation) = if own > 0 {
            (members.select_own_online(cursor), own)
        } else {
            (members.select_online(cursor), members.online_count())
        };
        let chosen = pick.map(|(client, qos)| SharedCandidate {
            node: None,
            client: client.clone(),
            qos: *qos,
            online: true,
        });
        Some(SharedPlan {
            key_hash,
            key_if_new: existing
                .is_none()
                .then(|| (group.to_string(), filter.to_string())),
            // Rotation is over the ONLINE members, so an offline member never
            // consumes a turn — over this shard's own online members when the deal
            // stays on it. Site 1 of 4 on the one stored-cursor definition (item
            // 3.4); `select_online` reduces the start it is given, so a widened value
            // indexes identically.
            next_cursor: self.next_stored_cursor(cursor.wrapping_add(1), rotation),
            chosen,
        })
    }

    /// Plan every shared selection for one publish WITHOUT touching hub state and
    /// without materializing the candidate lists (issue #376): the owned
    /// [`shared_candidates`](Self::shared_candidates) clones every member of every
    /// matching group per publish only to keep ONE — measured at ~64% of the hub
    /// loop's publish dispatch under the fan-out-ladder shape, the ceiling the
    /// scale curve hit. This pass borrows the tables, chooses by index with the
    /// same policy and the same cursor value `select_shared` would have used, and
    /// clones exactly the chosen member (plus the group key). The caller COMMITS
    /// the plan by advancing each group's cursor — including for a group where no
    /// member was choosable, exactly as `select_shared` always has.
    pub(super) fn plan_shared(&self, topic: &str) -> Vec<SharedPlan> {
        let mut by_key: BTreeMap<(&str, &str), Vec<SharedCandidateRef<'_>>> = BTreeMap::new();
        let mut plans: Vec<SharedPlan> = Vec::new();
        // Groups already decided by the constant-time path below, so the peer
        // pass does not resurrect them as candidates.
        //
        // A `Vec`, not a `HashSet` (issue #613 item 1.5): every real shape puts one
        // or two entries in here, and answering "is this pair present" by comparing
        // two `&str` pairs is cheaper than hashing them.
        let mut decided: Vec<(&str, &str)> = Vec::new();
        // The peer pass can only resurrect a group that some PEER announced. When no
        // peer has announced a shared group at all — every single-node deployment,
        // and every cluster whose shared groups are local — the pass below returns
        // before it ever reads `decided`, so filling it is pure waste: one
        // allocation per publish to answer a question nobody asks. `remote_by_filter`
        // is the exact table that pass reads (`by_filter.get(filter)` returns `None`
        // for every filter when it is empty, and the closure returns immediately),
        // so this cannot fork the definition of "which groups exist elsewhere".
        let track_decided = !self.remote_by_filter.is_empty() || !self.foreign_routing.is_empty();
        #[cfg(test)]
        if track_decided {
            self.probe
                .shared_plan_scratch_uses
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        for (group, filter, members) in self.shared.matching_refs(topic) {
            // CONSTANT-TIME PATH. With locality on (the default since #511) a
            // group that has ANY online member on this node is answered by that
            // member: no peer can outrank it, and which local member takes the
            // turn is an index into the group's online prefix. So the whole
            // decision is one lookup, independent of how many members the group
            // has — the property that lets one `$share` group serve both a
            // six-member fan-in tenant and a broadcast group of tens of
            // thousands. Building a candidate per member to then discard all but
            // one was linear in group size and cost ~42ns per member per publish.
            if let Some(plan) = self.plan_local_fast(group, filter, members) {
                plans.push(plan);
                if track_decided {
                    decided.push((group, filter));
                }
                continue;
            }
            let entry = by_key.entry((group, filter)).or_default();
            for (client, qos) in members.iter() {
                entry.push(SharedCandidateRef {
                    node: None,
                    client,
                    qos: *qos,
                    online: self.online.contains_key(client),
                });
            }
        }
        self.foreign_shared_candidates(topic, &decided, &mut by_key);
        // Peers, via the derived index rather than a scan of every peer's every
        // group. `remote_by_filter` was built in sorted node order, so the
        // candidate list is stable per publish — the property the old
        // `collect::<BTreeMap>()` bought on every message and this now pays for
        // once per membership change. Borrows are split explicitly so the
        // closure can read the tables while `by_key` is being filled.
        let index = &self.remote_shared_index;
        let by_filter = &self.remote_by_filter;
        let remote = &self.remote_shared;
        index.for_each_matching(topic, |filter| {
            let Some(by_group) = by_filter.get(filter) else {
                return;
            };
            for (group, locations) in by_group {
                // Exact group/filter identity, BEFORE resolving any peer location.
                // A local winner may skip this group, never another group sharing
                // its filter or another matching filter sharing its group name.
                if decided
                    .iter()
                    .any(|&(g, f)| g == group.as_str() && f == filter.as_ref())
                {
                    continue;
                }
                for (node, idx) in locations {
                    let Some(g) = remote.get(node).and_then(|groups| groups.get(*idx)) else {
                        continue;
                    };
                    let entry = by_key.entry((group.as_str(), filter.as_ref())).or_default();
                    for (client, qos, online) in &g.members {
                        entry.push(SharedCandidateRef {
                            node: Some(node),
                            client,
                            qos: *qos,
                            online: *online,
                        });
                    }
                }
            }
        });
        plans.extend(
            by_key
                .into_iter()
                .filter(|(_, cands)| !cands.is_empty())
                .map(|((group, filter), cands)| {
                    let n = cands.len();
                    // O(1) cursor read with no per-publish allocation. The stored key is
                    // compared so a hash collision reads as "absent" (start 0) rather
                    // than as another group's rotation.
                    let key_hash = shared_cursor_hash(group, filter);
                    let existing = self
                        .shared_cursor
                        .get(&key_hash)
                        .filter(|(k, _)| k.0.as_str() == group && k.1.as_str() == filter);
                    // `raw` is the stored cursor at full width; `start` is the same
                    // value reduced for this candidate list. The bias window reads
                    // `raw` so the phase advances by one per message of this group
                    // no matter which branch served it.
                    let raw = existing.map_or(0, |(_, c)| *c);
                    let start = raw % n;
                    let chosen = self
                        .choose_shared_index(&cands, start, self.prefer_local_now(raw))
                        .map(|i| cands[i].to_owned_candidate());
                    SharedPlan {
                        key_hash,
                        // Allocated once per group ever served, not once per publish.
                        key_if_new: existing
                            .is_none()
                            .then(|| (group.to_string(), filter.to_string())),
                        // Site 2 of 4 on the one stored-cursor definition (item
                        // 3.4). `raw ≡ start (mod n)`, so this is today's
                        // `(start + 1) % n` at the degenerate biases and the same
                        // value widened at a fractional one.
                        next_cursor: self.next_stored_cursor(raw.wrapping_add(1), n),
                        chosen,
                    }
                }),
        );
        plans
    }

    /// ADR 0093 Amendment 4: [`plan_shared`](Self::plan_shared)'s candidates among the
    /// members other shards own: the online ones, as each shard last published them (a
    /// group's online prefix), in shard order. They are candidates only for a group that
    /// no online member of this shard has taken (`decided`), so the deal stays on this
    /// shard when it can (Amendment 1); with locality off they join this shard's own in one
    /// rotation. Another shard's offline member is no candidate at all (D5): its session
    /// and its queue are that shard's. [`shared_candidates`](Self::shared_candidates)
    /// lists the same members in the same order.
    fn foreign_shared_candidates<'a>(
        &'a self,
        topic: &'a str,
        decided: &[(&'a str, &'a str)],
        by_key: &mut BTreeMap<(&'a str, &'a str), Vec<SharedCandidateRef<'a>>>,
    ) {
        for (_, partition) in self.foreign_partitions() {
            for (group, filter, members) in partition.shared.matching_refs(topic) {
                if decided.iter().any(|&(g, f)| g == group && f == filter) {
                    continue;
                }
                let entry = by_key.entry((group, filter)).or_default();
                for (client, qos) in members.iter().take(members.online_count()) {
                    entry.push(SharedCandidateRef {
                        node: None,
                        client,
                        qos: *qos,
                        online: true,
                    });
                }
            }
        }
    }

    /// Pending publish `id`'s re-selected delivery to `$share` member `client` at
    /// `delivered_qos`: on this shard when it owns the member, else handed to the shard that
    /// does (ADR 0093 Amendment 4), the entry waiting for that shard's answer as it waits
    /// for a deal's, and `Ok` then.
    #[allow(clippy::too_many_arguments)] // the publish's fields
    fn deliver_to_shared_member(
        &mut self,
        id: u64,
        key_hash: u64,
        tried: &[(Option<NodeId>, ClientId)],
        client: &ClientId,
        delivered_qos: QoS,
        topic: &str,
        payload: &Bytes,
        qos: QoS,
        message_expiry: Option<u32>,
        app: &AppProperties,
    ) -> DurableOutcome {
        let gate = AppendGate::Pending(id);
        if self.owns(client) {
            return self.deliver_to_client(
                client,
                topic,
                payload,
                delivered_qos,
                message_expiry,
                app,
                false,
                &gate,
            );
        }
        self.hand_off(super::shards::ShardTarget::Shared {
            client: client.clone(),
            qos: delivered_qos,
            key_hash,
            tried: tried.to_vec(),
        });
        self.flush_handoffs(topic, payload, qos, false, message_expiry, app, &gate);
        DurableOutcome::Ok
    }

    /// Round-robin one member for a shared group, advancing the per-group cursor.
    /// Prefers a member that can receive now — a **local online** or **any remote**
    /// member — and falls back to a **local persistent** (queued) member (ADR 0015 §4).
    pub(super) fn select_shared(
        &mut self,
        key: &SharedKey,
        candidates: &[SharedCandidate],
    ) -> Option<SharedCandidate> {
        let n = candidates.len();
        if n == 0 {
            return None;
        }
        // The re-selection path (a refused or failed forward) already holds an
        // owned key, so it pays the hash here rather than carrying one — this runs
        // once per refusal, not once per publish.
        let key_hash = shared_cursor_hash(&key.0, &key.1);
        let raw = self.shared_cursor_raw(key);
        let start = raw % n;
        // Site 3 of 4 on the one stored-cursor definition (item 3.4): the cold
        // re-selection path must store the same SHAPE as the hot path, or a refusal
        // would silently move the group off its bias phase and the two would
        // disagree about whose turn it is.
        let next = self.next_stored_cursor(raw.wrapping_add(1), n);
        self.shared_cursor.insert(key_hash, (key.clone(), next));
        self.choose_shared(candidates, start, self.prefer_local_now(raw))
    }

    /// Group `key`'s stored cursor, as [`select_shared`](Self::select_shared) reads it: 0
    /// for a group with none, or whose slot another key holds.
    fn shared_cursor_raw(&self, key: &SharedKey) -> usize {
        self.shared_cursor
            .get(&shared_cursor_hash(&key.0, &key.1))
            .filter(|(k, _)| k == key)
            .map_or(0, |(_, c)| *c)
    }

    /// The selection rule itself, shared by [`select_shared`](Self::select_shared) and
    /// [`peek_shared`](Self::peek_shared) so a peek can never disagree with the
    /// selection it is predicting.
    pub(super) fn choose_shared(
        &self,
        candidates: &[SharedCandidate],
        start: usize,
        prefer_local: bool,
    ) -> Option<SharedCandidate> {
        self.choose_shared_index(candidates, start, prefer_local)
            .map(|i| candidates[i].clone())
    }

    /// Keep the O(1) local-online selection when it has room; only a local target
    /// known to be unable to take the message enters the pressure path, before
    /// anything is enqueued:
    ///
    /// - **an append lane at its cap** (issue #1219), for any delivery: a durable
    ///   one would be rejected at submit, failing its publish closed — the
    ///   publisher's ack withheld, its connection closed so it sends again — and
    ///   one that rides the lane only for order (`QoS` 0, or a clean session behind
    ///   earlier appends) would be shed. A lane fills when its session's appends
    ///   stall, as they do while the session's group moves to a joining node;
    /// - **an append lane whose writes are failing** (issue #1219), for a delivery
    ///   that owes an append (a persistent member, at `QoS` ≥ 1, not live-only): an
    ///   append or outbound-id record job on it failed within
    ///   [`LANE_FAILING_TICKS`](super::lanes::LANE_FAILING_TICKS), and the lane is
    ///   in the hold or has a probe outstanding
    ///   ([`takes_share_turn`](super::lanes::AppendLane::takes_share_turn)). The
    ///   delivery would be appended and fail its publish closed the same way. A
    ///   member owed no append is dealt by its lane's room alone;
    /// - **a full outbound queue** for a `QoS` 0 delivery (`qos0_bytes`, #482);
    /// - **a member that cannot keep up** ([`share_member_behind`](Self::share_member_behind),
    ///   ADR 0041, 0041-T22): it is reading its queue back from its log, its backlog is
    ///   at its bound, or it holds [`SHARE_BEHIND_UNACKED`] unacknowledged messages for a
    ///   `QoS` ≥ 1 delivery. The delivery would wait in its queue while another member
    ///   may be idle. The turn goes first to a member that keeps up, and only to one
    ///   on this node while the deal prefers this node's members: falling behind is no
    ///   reason to send a message to another node. A target that also cannot take the
    ///   message (one of the cases above) gives it to any member that can, behind or
    ///   not, before it is lost.
    ///
    /// In each case the group's turn passes to a member that can take the message
    /// now. With none, the original target keeps its one counted outcome — except
    /// that a target whose lane is FULL gives the delivery to a member whose lane
    /// has room though its writes are failing, when there is one: the store
    /// answers, a failure is counted as the store's and not as a full backlog, and
    /// a store that has recovered takes it. Closed targets still take the existing
    /// send/reap path (#504), and a target that is offline is left as chosen: a
    /// group is dealt to an offline member only when it has nobody online. No
    /// obligation or wire retry changes: the plan only names a different member, as
    /// its rotation could have.
    pub(super) fn replan_shared_under_pressure(
        &self,
        topic: &str,
        plan: &mut SharedPlan,
        qos: QoS,
        qos0_bytes: Option<usize>,
        live_only: bool,
    ) {
        let Some(chosen) = &plan.chosen else { return };
        if chosen.node.is_some() {
            // Remote capacity is unknown: this is not a distributed credit scheme.
            // A member's node says so after the fact, and the delivery moves then
            // (`refuses_for_full_lane`).
            return;
        }
        // A lane's failing mark concerns only a delivery that owes an append. One
        // that does not (a `QoS` 0 publish or grant, a clean session, a live-only
        // message) is dealt by the lane's room alone, as before.
        let owes = |client: &ClientId, granted: QoS| {
            !live_only && self.owes_durable(client, min_qos(qos, granted))
        };
        let takes = |client: &ClientId, granted: QoS| {
            if owes(client, granted) {
                self.lane_takes_share_turn(client)
            } else {
                self.lane_admits_delivery(client)
            }
        };
        // A member that cannot keep up (`share_member_behind`) passes its turn to one
        // that can take the delivery now; with nobody, it keeps it.
        let behind = |client: &ClientId, granted: QoS| {
            self.share_member_behind(client, min_qos(qos, granted))
        };
        let durable = qos0_bytes.is_none();
        // A few lookups on the common path of a `QoS` ≥ 1 delivery: a lane that takes
        // the turn, a member that keeps up and no outbound bound to check end it.
        let ready = takes(&chosen.client, chosen.qos);
        let lagging = behind(&chosen.client, chosen.qos);
        if ready && durable && !lagging {
            return;
        }
        let Some(online) = self.online.get(&chosen.client) else {
            return;
        };
        let outbound_room =
            |tx: &Outbound| qos0_bytes.is_none_or(|bytes| self.qos0_outbound_has_room(tx, bytes));
        let has_room = ready && outbound_room(&online.tx);
        if online.tx.is_closed() || (has_room && !lagging) {
            return;
        }
        let existing = self.shared_cursor.get(&plan.key_hash);
        let (key, start) = if let Some(key) = &plan.key_if_new {
            (key, 0)
        } else {
            let Some((key, cursor)) = existing else {
                return;
            };
            (key, *cursor)
        };
        // Use the OLD cursor, not plan.next_cursor: the local fast path reduces
        // next_cursor modulo local membership. That would reset every fallback
        // to the first remote and strand the other remote members under pressure.
        let can_take = |client: &ClientId, granted: QoS, tx: &Outbound| {
            takes(client, granted) && outbound_room(tx)
        };
        // First a member that keeps up. While the deal prefers this node's members the
        // scan stays on this node and never reads a remote member list: a member here
        // that is behind still holds the message in its own queue, so it keeps the turn
        // rather than send it to another node.
        let mut alternative = self.shared_alternative(
            topic,
            key,
            start,
            self.prefer_local_now(start),
            |client, granted, tx| can_take(client, granted, tx) && !behind(client, granted),
        );
        // A target that cannot take the delivery at all would lose it: any member that
        // can, behind or not, as before falling behind was read — under prefer-local, one
        // here first.
        if alternative.is_none() && !has_room {
            alternative = self.shared_alternative(topic, key, start, false, can_take);
        }
        // Nobody takes the turn, and the target's lane is FULL: its delivery would
        // be rejected and counted `append-backlog-full`. A member whose lane has
        // room, though its writes are failing, gets it instead. The store answers,
        // and the store's answer is what is counted.
        if alternative.is_none() && durable && !self.lane_admits_delivery(&chosen.client) {
            alternative = self.shared_alternative(topic, key, start, false, |client, _, _| {
                self.lane_admits_delivery(client)
            });
        }
        if let Some((chosen, next)) = alternative {
            plan.chosen = Some(chosen);
            plan.next_cursor = next;
        }
        // No alternative: keep the original target and its ONE counted outcome — a
        // shed for `QoS` 0, a withheld publish for a durable delivery.
    }

    /// Whether `client`'s append lane would admit one more delivery job (issue #1219):
    /// it has no lane yet, or its lane [admits one](super::lanes::AppendLane::admits_delivery).
    /// A member another shard owns has no lane on this shard; its own shard decides.
    pub(super) fn lane_admits_delivery(&self, client: &ClientId) -> bool {
        self.append_lanes
            .get(client)
            .is_none_or(super::lanes::AppendLane::admits_delivery)
    }

    /// Whether the `$share` deal gives `client` a turn for a delivery that owes an
    /// append (issue #1219): it has no lane yet, or its lane
    /// [takes one](super::lanes::AppendLane::takes_share_turn) — room for the
    /// delivery, and no failing mark, or one past its hold with nothing outstanding.
    /// Read where this node chooses among a group's members, never to admit or
    /// refuse a delivery.
    pub(super) fn lane_takes_share_turn(&self, client: &ClientId) -> bool {
        self.append_lanes
            .get(client)
            .is_none_or(super::lanes::AppendLane::takes_share_turn)
    }

    /// Whether `client`, a `$share` member on this shard, cannot keep up with one more
    /// delivery at `delivered` `QoS` (ADR 0041, 0041-T22). Any of:
    ///
    /// - it is reading its queue back from its log. A `QoS` ≥ 1 delivery would wait
    ///   behind that read; a `QoS` 0 one would wait behind a resume replay, be shed
    ///   during a cut one, or join the backlog a live-started read-back refills;
    /// - its backlog is [at its bound](crate::backpressure::BacklogQueue::at_bound): the
    ///   delivery would evict its oldest entry, be refused, or be left in its log to be
    ///   read back;
    /// - for a `QoS` ≥ 1 delivery, it holds [`SHARE_BEHIND_UNACKED`] unacknowledged
    ///   messages, in flight and in its backlog.
    ///
    /// The deal gives such a member's turn to one that can take the delivery now, and
    /// leaves it with the member when no other can, so the rotation goes on as it did
    /// before. A member another shard owns, or on another node, is never behind here:
    /// its state is not on this shard.
    pub(super) fn share_member_behind(&self, client: &ClientId, delivered: QoS) -> bool {
        self.replays.contains_key(client)
            || self.inflight.get(client).is_some_and(|inf| {
                inf.backlog.at_bound(&self.subscriber_limits)
                    || (delivered != QoS::AtMostOnce
                        && inf.pending.len() + inf.backlog.len() >= SHARE_BEHIND_UNACKED)
            })
    }

    /// Whether a `$share` delivery `origin` dealt to `member` here is refused
    /// because the member's append lane is full (issue #1219). Decided before
    /// anything is done for the delivery, by the rule this node's own deal uses for
    /// a full lane ([`lane_admits_delivery`](Self::lane_admits_delivery)) — not the
    /// failing mark: a member whose writes are failing is still sent what a peer
    /// dealt it, and the peer hears the store's answer — and only on a link
    /// whose far end moves the delivery on the refusal: an older origin would
    /// withhold on a code it does not know, with the loss counted nowhere. A
    /// browned-out node keeps the brownout's own answer.
    ///
    /// Only for a member that is HERE. A lane outlives its session: it is reaped
    /// once idle and unmarked, and a session released because its group moved, or discarded,
    /// can leave a full one behind. That member is gone, not busy, and its
    /// delivery keeps the answer that says so (ADR 0087), which lets the origin
    /// place it as a first placement and acknowledge a group with nobody left.
    pub(super) fn refuses_for_full_lane(&self, origin: &NodeId, member: &ClientId) -> bool {
        !self.lane_admits_delivery(member)
            && (self.online.contains_key(member) || self.is_persistent(member))
            && self.plan_refusal(true).is_none()
            && self
                .peers
                .get(origin)
                .is_some_and(|p| p.proto >= mqtt_cluster::peer::PROTO_SHARED_LANE_FULL)
    }

    fn qos0_outbound_has_room(&self, tx: &Outbound, bytes: usize) -> bool {
        tx.depth() < MAX_OUTBOUND_QUEUE
            && self
                .subscriber_limits
                .max_outbound_bytes
                .is_none_or(|cap| tx.bytes().saturating_add(bytes) <= cap)
    }

    /// A bounded scan of this group's members, paid only on known pressure, for one
    /// that can take the delivery now: a local member online with `room`, or a
    /// remote member behind a usable link. Borrow candidates and clone just the
    /// chosen member, as in `plan_shared`. Remote liveness is only a hint; require a
    /// usable link, but do not claim knowledge of its consumer's capacity and do not
    /// replay ambiguous sends. `local_only` ends the scan before it reads any remote
    /// member list.
    fn shared_alternative(
        &self,
        topic: &str,
        key: &SharedKey,
        start: usize,
        local_only: bool,
        room: impl Fn(&ClientId, QoS, &Outbound) -> bool,
    ) -> Option<(SharedCandidate, usize)> {
        // ONE locality decision for this message (issue #613 item 3.4), used by the
        // local-first block, the final choice and the rotation modulus below.
        // Computing it three times would risk the modulus describing a branch that
        // did not run. `start` is the RAW stored cursor — the caller deliberately
        // passes the old cursor, not `plan.next_cursor` — so it is the right phase
        // input for the bias window.
        let prefer_local = self.prefer_local_now(start);
        let mut candidates = Vec::new();
        // The local fast path's rotation (`plan_local_fast`): this shard's own online
        // members when it has any, else every online member. `GroupMembers` holds them
        // first, in that order, so they are `candidates[..ring]`.
        let mut ring = 0;
        if let Some((_, _, members)) = self
            .shared
            .matching_refs(topic)
            .find(|(group, filter, _)| *group == key.0 && *filter == key.1)
        {
            let own = if self.shard_count > 1 {
                members.own_online_count()
            } else {
                0
            };
            ring = if own > 0 { own } else { members.online_count() };
            for (client, qos) in members.iter() {
                candidates.push(SharedCandidateRef {
                    node: None,
                    client,
                    qos: *qos,
                    online: self
                        .online
                        .get(client)
                        .is_some_and(|s| !s.tx.is_closed() && room(client, *qos, &s.tx)),
                });
            }
        }
        if prefer_local && ring > 0 {
            // A ready local outranks every remote. Preserve #524's important property
            // even under pressure: do NOT scan remote member lists merely because this
            // local group's first pick was full.
            //
            // Walk the ring from the member the cursor names, as the fast path reads
            // it, to the first with room. Choosing by rank among the members with room
            // instead stored a cursor the fast path reads by position, so with two of
            // four members unable to take turns one of the other two could take every
            // message and the last none.
            let at = start % ring;
            if let Some(skipped) = (0..ring).find(|k| candidates[(at + k) % ring].online) {
                return Some((
                    candidates[(at + skipped) % ring].to_owned_candidate(),
                    self.cursor_past(start, skipped, ring),
                ));
            }
        }
        if local_only {
            return None;
        }
        if let Some(locations) = self
            .remote_by_filter
            .get(key.1.as_str())
            .and_then(|groups| groups.get(key.0.as_str()))
        {
            for (node, idx) in locations {
                let Some(group) = self.remote_shared.get(node).and_then(|g| g.get(*idx)) else {
                    continue;
                };
                // A link that cannot drain is not an escape (issue #504): under
                // overload every local member fills, and forwarding to a backlogged
                // peer only moves the overload into unbounded peer-link memory.
                let linked = self
                    .peers
                    .get(node)
                    .is_some_and(|p| !p.tx.is_closed() && !super::peer_backlogged(p));
                for (client, qos, online) in &group.members {
                    candidates.push(SharedCandidateRef {
                        node: Some(node),
                        client,
                        qos: *qos,
                        online: linked && *online,
                    });
                }
            }
        }
        let selected = self.choose_shared_index(&candidates, start, prefer_local)?;
        let chosen = &candidates[selected];
        if !chosen.online {
            return None; // Do not turn full-online shedding into offline queueing.
        }
        let n = candidates.len();
        let skipped = (selected + n - start % n) % n;
        Some((
            chosen.to_owned_candidate(),
            self.cursor_past(start, skipped, n),
        ))
    }

    /// The cursor to store once the turn the cursor at `start` named went to the member
    /// `skipped` places further round a rotation of `count`: the pressure path, issue
    /// #1219 and 0041-T22. Site 4 of 4 on the one stored-cursor definition (item 3.4).
    ///
    /// At the two degenerate bias settings the next turn is the member after the one
    /// chosen, so the members that can take a message share the turns of those that
    /// cannot. On the global rotation that is the value this path has always stored,
    /// `selected + 1`. A fractional bias keeps its phase instead, which must move by
    /// exactly one per message for the local share to stay `permille/1000`:
    /// `selected + 1` reset it to below the candidate count, inside the local window,
    /// so a group under pressure could stop dealing to other nodes at all. There the
    /// cursor moves one place, and the member after the skipped ones takes their turns.
    fn cursor_past(&self, start: usize, skipped: usize, count: usize) -> usize {
        let permille = usize::from(self.shared_local_bias_permille());
        let step = if permille == 0 || permille >= SHARED_BIAS_DEN {
            skipped
        } else {
            0
        };
        self.next_stored_cursor(start.wrapping_add(1).wrapping_add(step), count)
    }

    /// The selection policy itself, by index, over either representation (issue
    /// #376): one policy, two candidate shapes (owned for the cold reselect path,
    /// borrowed for the per-publish plan), zero drift.
    ///
    /// `prefer_local` is the CALLER's decision for this one message (issue #613
    /// item 3.4), not a read of the knob: it folds `MQTTD_SHARED_PREFER_LOCAL` and
    /// the `MQTTD_SHARED_LOCAL_BIAS` window over this group's cursor into one bool,
    /// computed once per group per message by [`Hub::prefer_local_now`]. False takes
    /// the local-only branch out of play and selection degrades to
    /// `rotated().find(online)` — plain global round-robin — which is exactly the
    /// knob-off behaviour. Every fallback below is untouched either way.
    fn choose_shared_index<T: SharedSelectable>(
        &self,
        candidates: &[T],
        start: usize,
        prefer_local: bool,
    ) -> Option<usize> {
        let n = candidates.len();
        let rotated = || (0..n).map(move |i| (start + i) % n);
        // Immediately deliverable: any member online on its home node — local (our
        // `online`) or remote (its home node's gossiped liveness, ADR 0015 T8). Targeting a
        // member offline at home would only queue there while a live member could deliver now.
        //
        // With `MQTTD_SHARED_PREFER_LOCAL`, a LOCAL online member is taken first and a
        // remote one only if this node hosts none. Rotation still applies within each
        // class, so members on this node keep taking equal turns — the round-robin
        // fairness is preserved locally and given up only ACROSS nodes, which is exactly
        // the trade the knob names. Selection remains deterministic and every existing
        // fallback below is untouched: a group with no local member behaves as before.
        let immediate = if prefer_local {
            // Rotate WITHIN the local members, not across the whole list.
            //
            // Locals occupy positions [0, L) and remotes [L, n) — `plan_shared`
            // pushes them in that order — while the cursor advances by one across
            // all n. A `find` over the rotated order therefore wraps past every
            // remote and lands on position 0 for EVERY start in the remote range,
            // so the first local would take (R+1)/n of the traffic and each other
            // local 1/n. With two locals and two remotes that is a 3:1 skew, which
            // is the opposite of what this knob documents: fairness is meant to be
            // given up across nodes and kept within one.
            //
            // Counting and then indexing keeps that promise without allocating a
            // list of locals per publish, which would reintroduce exactly the kind
            // of per-message cost the index work removed.
            let local_online = (0..n)
                .filter(|&i| candidates[i].online() && candidates[i].is_local())
                .count();
            if local_online > 0 {
                (0..n)
                    .filter(|&i| candidates[i].online() && candidates[i].is_local())
                    .nth(start % local_online)
            } else {
                rotated().find(|&i| candidates[i].online())
            }
        } else {
            rotated().find(|&i| candidates[i].online())
        };
        immediate
            // No one online: a local persistent member queues for replay (ADR 0015 §4)...
            .or_else(|| {
                rotated().find(|&i| {
                    candidates[i].is_local() && self.is_persistent(candidates[i].client())
                })
            })
            // ...else a remote member (it queues at its home) so the message is not
            // dropped — one whose node has a link, if any has: a member behind a lost
            // link, or on a node membership holds dead, stays in its group (ADR 0087
            // D1) and is owed the message only when there is nobody else to give it to.
            .or_else(|| {
                rotated().find(|&i| {
                    candidates[i]
                        .node()
                        .is_some_and(|node| self.peers.contains_key(node))
                })
            })
            .or_else(|| rotated().find(|&i| !candidates[i].is_local()))
    }

    /// Send one message to an online client at its (already downgraded) `QoS`,
    /// registering `QoS` > 0 deliveries in the in-flight table. `message_expiry` is
    /// the MQTT 5.0 Message Expiry Interval to forward (the remaining seconds), if any.
    ///
    /// `offset` is the message's place in the session's durable log when it has one
    /// (#124) — the caller appends *before* calling, so the record already exists when
    /// the packet reaches the wire. It is tracked as owed here, whether the message goes
    /// out now or waits in the flow-control backlog, and released when the subscriber
    /// acknowledges it. A message the backlog refuses (0041-T19) is not tracked: it stays
    /// in the log, below a truncation ceiling, and is read back from there.
    ///
    /// Returns whether a packet was queued on the connection, parked in the `QoS` > 0
    /// backlog, or left in the log to be read back. `false` means the client is gone, a
    /// shed-legal `QoS` 0 was dropped, or the backlog shed a message that has no copy in
    /// the log — the caller must not count it `delivered`.
    #[allow(clippy::too_many_lines)] // one send decision; the read-back arms (0041-T19) made it 125
    pub(super) fn send_to_client(
        &mut self,
        client: &ClientId,
        tx: &Outbound,
        message: &Message,
        retain: bool,
        message_expiry: Option<u32>,
        offset: Option<Offset>,
    ) -> bool {
        let limits = self.subscriber_limits;
        // Issue #504: a closed outbound means the connection task has ended and
        // a Detach is already queued. Checking BEFORE the `outbound-full` cap
        // is load-bearing — a subscriber that fell behind then disconnected
        // leaves `depth == MAX_OUTBOUND_QUEUE`, and the old order kept shedding
        // into a cap that would never drain, never noticing the channel was
        // closed, and never giving the `$share` turn to a live member.
        if tx.is_closed() {
            self.reap_closed_connection(client, true);
            return false;
        }
        // `QoS` 0 owes no acknowledgement, so a replayed one is settled the moment it is
        // handed to the channel — only `QoS` > 0 becomes owed, once it is sent or admitted
        // to the backlog.
        let owed = offset.filter(|_| message.qos != QoS::AtMostOnce);
        if message.qos == QoS::AtMostOnce {
            // QoS 0 is the only path with no other bound: the QoS 1/2 backlog is
            // capped in messages and bytes below, and Receive Maximum does not apply
            // to QoS 0 — so without this a subscriber that stopped reading a busy
            // topic grew its outbound channel without limit (#123).
            //
            // At-most-once is exactly the delivery contract that permits dropping,
            // so shedding here is legal where dropping a QoS 1/2 message or an ack
            // would not be. Counted and logged: a silent drop would be the same
            // defect in a different place.
            //
            // Two dimensions since issue #241: the fixed packet count, and the
            // operator's byte bound — because 10 000 packets at the 1 MiB default
            // packet ceiling is ~10 GiB, i.e. a count is not a memory budget. The
            // gate covers ONLY this shed-legal class; control packets and QoS 1/2
            // still flow past a full channel, exactly as before.
            let bytes = limits
                .max_outbound_bytes
                .map_or(0, |_| message_bytes(message));
            if !self.qos0_outbound_has_room(tx, bytes) {
                let over_bytes = limits
                    .max_outbound_bytes
                    .is_some_and(|c| tx.bytes().saturating_add(bytes) > c);
                if let Some(m) = &self.metrics {
                    m.publish_dropped("outbound-full");
                }
                warn!(
                    client = %client.0,
                    bound = if over_bytes { "bytes" } else { "packets" },
                    cap_packets = MAX_OUTBOUND_QUEUE,
                    cap_bytes = ?limits.max_outbound_bytes,
                    queued_bytes = tx.bytes(),
                    topic = %message.topic,
                    "outbound queue full: shedding QoS 0 for a subscriber that is not reading"
                );
                self.note_delivery_dropped(client, "queue_full", message, retain, message_expiry);
                return false;
            }
            if !tx.send_from(
                publish_packet(
                    &message.topic,
                    message.payload.clone(),
                    QoS::AtMostOnce,
                    None,
                    false,
                    retain,
                    message_expiry,
                    &message.app,
                    &self.matching_sub_ids(client, &message.topic),
                ),
                self.delivery_origin(&message.app),
            ) {
                self.reap_closed_connection(client, true);
                return false;
            }
            return true;
        }

        // QoS > 0: respect the client's Receive Maximum (ADR 0012). If the quota is
        // full, hold the message until a PUBACK/PUBCOMP drains it; otherwise send now.
        //
        // A non-empty backlog ALSO diverts the message, even with quota free. Before
        // ADR 0057 that case was unreachable (acks drain the backlog before the loop
        // processes another publish, so backlog non-empty implied quota full); a
        // deferred `QoS` 2 delivery (outbound-id write failed, requeued at the front)
        // broke that invariant, and sending fresh traffic directly would let it OVERTAKE
        // the deferred message — per-client ordering is part of the contract.
        // `records_pending > 0` ALSO diverts (issue #242 finding A): a delivery is
        // staged behind its off-loop outbound-id record, and sending fresh traffic
        // directly would overtake it — the backlog is the per-client ordering
        // buffer, and the record's completion drains it.
        let keep_logged = self.backlog_read_back;
        let inf = self.inflight.entry(client.clone()).or_default();
        let must_queue = inf.quota_full() || !inf.backlog.is_empty() || inf.records_pending > 0;
        if must_queue {
            // The backlog is bounded in messages AND bytes (ADR 0012, issue #241), so a
            // stalled consumer cannot force unbounded memory. On a store that keeps the
            // session's log, a message the log holds is never evicted: one that does not
            // fit stays there and is read back (0041-T19). Otherwise drop-oldest at either
            // bound; the byte bound may evict several entries for one arrival.
            match inf.push_backlog(
                BacklogEntry::new(message.clone(), retain, message_expiry, offset),
                &limits,
                keep_logged,
            ) {
                Pushed::Admitted(evicted) => {
                    if let Some(o) = owed {
                        inf.track(o);
                    }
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
                        warn_backlog_eviction(client, &evicted, bytes, &limits);
                        for (e, _) in &evicted {
                            self.note_delivery_dropped(
                                client,
                                "queue_full",
                                &e.message,
                                e.retain,
                                e.message_expiry,
                            );
                        }
                        // Nothing will deliver the evicted messages, so their offsets no
                        // longer hold the truncation point back.
                        self.truncate_acked(client);
                    }
                }
                Pushed::Refused(entry, bound) => {
                    if let Some(o) = entry.offset {
                        // In the log already: read it back from there, in order, as the
                        // window frees.
                        self.read_back_from(client, o);
                        return true;
                    }
                    // No copy in the log, and making room would evict one that has: the
                    // newest message is shed instead of an older one.
                    if let Some(m) = &self.metrics {
                        m.publish_dropped("backlog-overflow");
                    }
                    warn!(
                        client = %client.0,
                        bound = bound.as_str(),
                        cap_messages = limits.max_backlog_messages,
                        cap_bytes = ?limits.max_backlog_bytes,
                        topic = %message.topic,
                        "flow-control backlog full of messages the session's log holds: \
                         shed the newest message, which has no copy in the log"
                    );
                    self.note_delivery_dropped(
                        client,
                        "queue_full",
                        message,
                        retain,
                        message_expiry,
                    );
                    return false;
                }
            }
            // Quota free but the backlog holds a deferred delivery: retry the drain now,
            // in order — traffic is the retry clock, so a store that recovered gets the
            // deferred message out on the very next publish rather than at reconnect.
            let quota_free = self
                .inflight
                .get(client)
                .is_some_and(|inf| !inf.quota_full());
            if quota_free {
                self.drain_backlog(client);
            }
        } else {
            if let Some(o) = owed {
                inf.track(o);
            }
            let _ = self.send_qos_publish(client, tx, message, retain, message_expiry, offset);
        }
        true
    }

    /// Put one `QoS` > 0 message on the wire: allocate a packet id, register it in the
    /// in-flight table, and send. The caller has already confirmed quota is available
    /// (ADR 0012).
    /// Allocate an outbound packet id for `client` (1..=65535, never 0, skipping ids still
    /// in flight). Ids come from a durably-reserved block (ADR 0007 T9): when the block is
    /// spent, the next block's reservation — one store write advancing the persisted
    /// high-water, so a takeover resumes past it — runs OFF-loop (issue #242 finding A,
    /// reserve-at-spent): `None` means "spent, nothing banked yet"; the caller defers the
    /// delivery to the backlog front and submits the single-flight reserve via
    /// [`defer_for_pkid_block`](Self::defer_for_pkid_block). An id therefore reaches the
    /// wire only under a durably reserved high-water. A reservation failure (or a
    /// non-durable / clean session, base 0) banks a bare refill: the free-running
    /// in-memory counter, exactly as before.
    pub(super) fn alloc_pkid(&mut self, client: &ClientId) -> Option<u16> {
        let (id, reserve_ahead) = loop {
            let inf = self.inflight.entry(client.clone()).or_default();
            if inf.block_remaining == 0 {
                // Spent: adopt the banked reservation, or tell the caller to defer.
                let base = inf.banked_base.take()?;
                if base != 0 {
                    inf.next_pkid = base;
                }
                inf.block_remaining = PKID_BLOCK;
            }
            inf.next_pkid = inf.next_pkid.wrapping_add(1);
            if inf.next_pkid == 0 {
                inf.next_pkid = 1; // packet id 0 is invalid
            }
            inf.block_remaining = inf.block_remaining.saturating_sub(1);
            let id = inf.next_pkid;
            if !inf.pending.contains_key(&id) && !inf.orphaned_qos2.contains_key(&id) {
                // Half the block left and nothing banked: reserve the next one now, so
                // it is banked before this one is spent (ADR 0089 Amendment 4).
                let ahead = inf.block_remaining <= PKID_RESERVE_AHEAD
                    && inf.banked_base.is_none()
                    && !inf.reserve_outstanding;
                break (id, ahead);
            }
        };
        if reserve_ahead {
            self.reserve_pkid_block(client);
        }
        Some(id)
    }

    /// See [`QosSend`] for what each return means to the caller's drain loop. This is
    /// the single choke point every `QoS` > 0 wire send passes through — the
    /// completion-handler live send, the ack-triggered drain, and the attach replay —
    /// so the staging below covers all three.
    pub(super) fn send_qos_publish(
        &mut self,
        client: &ClientId,
        tx: &Outbound,
        message: &Message,
        retain: bool,
        message_expiry: Option<u32>,
        offset: Option<Offset>,
    ) -> QosSend {
        if tx.is_closed() {
            self.reap_closed_connection(client, true);
            return QosSend::Sent;
        }
        // A `QoS` 0 parked in the backlog purely for wire order (issue #242
        // finding A — reachable only from the drain): no packet id, no pending
        // entry, no quota — it goes straight out in its FIFO slot.
        if message.qos == QoS::AtMostOnce {
            if !tx.send_from(
                publish_packet(
                    &message.topic,
                    message.payload.clone(),
                    QoS::AtMostOnce,
                    None,
                    false,
                    retain,
                    message_expiry,
                    &message.app,
                    &self.matching_sub_ids(client, &message.topic),
                ),
                self.delivery_origin(&message.app),
            ) {
                self.reap_closed_connection(client, true);
                return QosSend::Sent;
            }
            if let Some(m) = &self.metrics {
                m.publish_delivered(0);
            }
            return QosSend::Sent;
        }
        let Some(pkid) = self.alloc_pkid(client) else {
            // The durable packet-id block is spent (ADR 0007 T9): defer to the
            // backlog front and reserve the next block OFF-loop (issue #242
            // finding A) — the loop must not park for the reservation's quorum
            // write, and the message waits in the backlog exactly as long as it
            // used to wait in the inline await.
            self.defer_for_pkid_block(
                client,
                BacklogEntry::new(message.clone(), retain, message_expiry, offset),
            );
            return QosSend::Deferred;
        };
        // ADR 0057: a `QoS` 2 delivery backed by a durable offset records its packet id
        // BEFORE the packet reaches the wire — the same ordering as #124, because an id
        // recorded after the send is an id a crash can orphan, and an orphaned id is how
        // exactly-once quietly becomes at-least-once across a restart. Since issue #242
        // the record itself is a SECOND LANE STAGE: staged here, written off-loop,
        // sent only by its completion. `QoS` 1 is not recorded (a fresh-id DUP
        // redelivery is what at-least-once means); a delivery with no offset has no
        // durable message to resume, so an id would be pointless.
        if message.qos == QoS::ExactlyOnce {
            if let Some(off) = offset {
                return self.stage_outbound_record(
                    client,
                    message,
                    retain,
                    message_expiry,
                    pkid,
                    off,
                );
            }
        }
        let inf = self.inflight.entry(client.clone()).or_default();
        // A queued `QoS` 1 entry another process or node may already have sent goes out
        // with `DUP` (issue #1058, [MQTT-3.3.1-1]): its id was never recorded (ADR 0057),
        // so the id is fresh, but the flag says what is true of it. `QoS` 2 needs no
        // such guess: an entry sent under a recorded id resumes from that record with
        // `DUP` (`replay_entry`), and one with no record was never sent.
        let dup =
            message.qos == QoS::AtLeastOnce && offset.is_some_and(|o| inf.may_have_been_sent(o));
        let state = if message.qos == QoS::AtLeastOnce {
            OutState::AwaitingPubAck
        } else {
            OutState::AwaitingPubRec
        };
        inf.pending.insert(
            pkid,
            PendingOut {
                message: message.clone(),
                state,
                offset,
            },
        );
        let _ = tx.send_from(
            publish_packet(
                &message.topic,
                message.payload.clone(),
                message.qos,
                Some(pkid),
                dup,
                retain,
                message_expiry,
                &message.app,
                &self.matching_sub_ids(client, &message.topic),
            ),
            self.delivery_origin(&message.app),
        );
        QosSend::Sent
    }

    /// Stage ADR 0057's outbound-id record in the session's lane (issue #242
    /// finding A): the pending entry parks in [`OutState::AwaitingIdRecord`] —
    /// reserving Receive-Maximum quota and pinning the pkid against reuse —
    /// `records_pending` diverts every later `QoS` > 0 send into the backlog, and
    /// the lane worker performs the store write off-loop. This function has NO
    /// send: only [`outbound_record_done`](Self::outbound_record_done), holding
    /// the store's own Ok behind the conn fence, puts the packet on the wire
    /// (ack-after-durable, #124/ADR 0057, made structural).
    pub(super) fn stage_outbound_record(
        &mut self,
        client: &ClientId,
        message: &Message,
        retain: bool,
        message_expiry: Option<u32>,
        pkid: u16,
        off: Offset,
    ) -> QosSend {
        let planned_conn = self.online.get(client).map(|o| o.conn_id);
        let inf = self.inflight.entry(client.clone()).or_default();
        inf.pending.insert(
            pkid,
            PendingOut {
                message: message.clone(),
                state: OutState::AwaitingIdRecord,
                offset: Some(off),
            },
        );
        inf.records_pending += 1;
        let job = AppendJob {
            client: client.clone(),
            message: message.clone(),
            work: LaneWork::RecordOutbound { pkid, offset: off },
            then: AppendThen::Ungated,
            planned_conn,
            retain,
            message_expiry,
            queued_at: Instant::now(),
            delivered: None,
            topic_counted: false,
        };
        match self.submit_lane_job(job) {
            Submitted::Queued => QosSend::Staged,
            // The lane is at cap: fail closed exactly like a failed id write —
            // the message is already durable at `off`, nothing is lost; back to
            // the FRONT (ordering holds) and the next drain retries.
            Submitted::Refused(_) | Submitted::Full => {
                let inf = self.inflight.entry(client.clone()).or_default();
                inf.pending.remove(&pkid);
                inf.records_pending = inf.records_pending.saturating_sub(1);
                inf.backlog.push_front_admitted(BacklogEntry::new(
                    message.clone(),
                    retain,
                    message_expiry,
                    Some(off),
                ));
                QosSend::Deferred
            }
        }
    }

    /// While a replay is still reading `client`'s queue (issue #1235), a live delivery to
    /// the persistent session is written, `QoS` 0 included, exactly as for an offline
    /// session, so the replay reaches it in the queue's order instead of it going out
    /// ahead of older queued messages.
    fn write_behind_replay(
        &mut self,
        client: &ClientId,
        message: &Message,
        message_expiry: Option<u32>,
        gate: &AppendGate,
    ) -> DurableOutcome {
        let (qos, answerable) = (message.qos, gate.answerable());
        let conn = self.online.get(client).map(|o| o.conn_id);
        match self.submit_append(client, message, message_expiry, gate, conn) {
            Submitted::Queued => DurableOutcome::Ok,
            // At-most-once owes no redelivery, and an unanswerable refusal has nobody to
            // tell: both are counted drops, as on the offline branch.
            Submitted::Refused(_) if qos == QoS::AtMostOnce || !answerable => DurableOutcome::Ok,
            Submitted::Refused(r) => DurableOutcome::Refused(r),
            Submitted::Full => DurableOutcome::Failed,
        }
    }

    /// Drain backlogged `QoS` > 0 messages onto the wire while the client is online and
    /// quota is available (ADR 0012). Called after a PUBACK/PUBCOMP frees a slot, and
    /// by the two off-loop completions that re-open their gates (issue #242 finding A:
    /// an outbound-id record landing, a packet-id block arriving).
    pub(super) fn drain_backlog(&mut self, client: &ClientId) {
        let Some(online) = self.online.get(client) else {
            return;
        };
        // Issue #504: a closed outbound is reaped first, whatever the backlog holds, so
        // a persistent session's backlog still spills via `flush_backlog_to_store`.
        if online.tx.is_closed() {
            self.reap_closed_connection(client, true);
            return;
        }
        // Nothing to drain is the common case — every PUBACK lands here — and it costs
        // one lookup: no outbound handle cloned, no in-flight entry created for a
        // session that has none (ADR 0092 T3).
        if self
            .inflight
            .get(client)
            .is_none_or(|inf| inf.backlog.is_empty())
        {
            // An empty backlog is room for a replay's next page (#1235).
            if !self.replays.is_empty() {
                self.read_next_replay_page(client);
            }
            return;
        }
        let Some(tx) = self.online.get(client).map(|s| s.tx.clone()) else {
            return;
        };
        loop {
            // Issue #504: reap a closed outbound *before* popping, so a persistent
            // session's backlog still spills via `flush_backlog_to_store` rather
            // than losing the front entry to a send that never reached the wire.
            if tx.is_closed() {
                self.reap_closed_connection(client, true);
                return;
            }
            let inf = self.inflight.entry(client.clone()).or_default();
            // A staged outbound-id record halts the drain (issue #242 finding A):
            // its delivery owns the wire next; the record's completion sends it
            // and re-enters here.
            if inf.quota_full() || inf.records_pending > 0 {
                break;
            }
            let Some(entry) = inf.backlog.pop_front() else {
                break;
            };
            match self.send_qos_publish(
                client,
                &tx,
                &entry.message,
                entry.retain,
                entry.message_expiry,
                entry.offset,
            ) {
                QosSend::Sent => {
                    if !self.online.contains_key(client) {
                        return;
                    }
                }
                // Staged: the entry is consumed, but nothing further may pass the
                // staged record. Deferred: the entry went back to the front;
                // retrying in this same loop would spin against a store that just
                // refused.
                QosSend::Staged | QosSend::Deferred => break,
            }
        }
        // The backlog may have emptied: room for a replay's next page (#1235).
        if !self.replays.is_empty() {
            self.read_next_replay_page(client);
        }
    }

    /// Spill a persistent session's never-sent backlog (`QoS` > 0 messages held for
    /// quota, ADR 0012) into the durable offline queue so they replay on reconnect
    /// rather than being lost when the connection ends. Already-sent in-flight
    /// entries keep their DUP-redelivery behaviour and are left untouched.
    ///
    /// An entry that already carries a log offset (#124) is dropped from memory instead
    /// of spilled: it is in the log already and stays *owed* there, so the truncation
    /// point cannot pass it and the reconnect replays it. Re-enqueuing it would put a
    /// second copy in the log. What still spills is the case the offset does not cover —
    /// a message the store deliberately did not record (the queue cap under
    /// `reject-newest`).
    ///
    /// The spill rides the session's append LANE as one [`LaneWork::Spill`] job
    /// (issue #242 finding C): the store writes run OFF-loop — a direct enqueue
    /// here parked the loop for up to `MAX_BACKLOG` quorum writes — and the lane
    /// FIFO puts them strictly BEHIND every in-flight append, which is exactly the
    /// pre-motion order (the inline spill followed all previously admitted
    /// appends; racing them inverts replay order).
    pub(super) fn flush_backlog_to_store(&mut self, client: &ClientId) {
        let entries: Vec<(Message, Option<u64>)> = match self.inflight.get_mut(client) {
            Some(inf) if !inf.backlog.is_empty() => {
                let now = self.clock.now_epoch_secs();
                inf.backlog
                    .drain_all()
                    .into_iter()
                    // At-most-once owes no redelivery: a `QoS` 0 parked here for
                    // wire order (issue #242 finding A) dies with the connection,
                    // exactly like one sitting in the closed conn channel.
                    .filter(|e| e.offset.is_none() && e.message.qos != QoS::AtMostOnce)
                    .map(|e| {
                        let expiry_at = e.message_expiry.map(|s| now + u64::from(s));
                        (e.message, expiry_at)
                    })
                    .collect()
            }
            _ => return,
        };
        if entries.is_empty() {
            return;
        }
        let count = entries.len();
        let job = AppendJob::control(client.clone(), LaneWork::Spill { entries });
        // A control job: admitted into the LANE_CONTROL_HEADROOM slots even at the
        // delivery cap, so a saturated lane still serializes the spill behind its
        // own backlog.
        let lane = self.lane_for(client);
        if lane.tx.try_send(LaneJob::Deliver(Box::new(job))).is_ok() {
            lane.outstanding += 1;
            return;
        }
        // Beyond cap + headroom: shed, loudly. These entries are queue-cap
        // reject-newest survivors — a shed-accepting policy — and parking
        // the loop to save them is the defect this path used to be.
        warn!(client = %client.0, count,
              "append lane full at detach spill; shedding the spilled backlog");
        if let Some(m) = &self.metrics {
            for _ in 0..count {
                m.publish_dropped("append-backlog-full");
            }
        }
    }
}
