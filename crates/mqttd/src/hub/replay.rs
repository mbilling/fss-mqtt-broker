//! The resume replay, a page at a time (issue #1235).
//!
//! A reconnecting persistent session used to get one read of its queue, at most 10,000
//! entries. The rest waited for the next reconnect while live traffic went past it, and
//! once the subscriber had acknowledged that traffic the watermark covered the unread
//! entries and the truncation flusher deleted them undelivered: `append_done` sends a
//! live append whose offset is above the session's high-water, and `safe_ack` returns
//! the high-water when nothing is owed.
//!
//! Now the attach reads the first page inline, as before, unless writes are still in the
//! session's lane (issue #1275): then it reads it on the lane, behind them, like every
//! later page. While the queue is longer than a page it keeps a [`ReplayCursor`]. The next page is read on the session's lane
//! once the subscriber has room: its backlog has drained and its outbound queue is not
//! deep. The lane runs the read as a barrier job, so the read sees every append admitted
//! before it, and its result reaches the loop before the completion of any append
//! admitted after it. While a cursor is active:
//!
//! - a live delivery to the session is written, not sent, and the cursor reaches it in the
//!   queue's order: `append_done` holds the send, write elision is off, and `QoS` 0 is
//!   written too;
//! - truncation never passes the last offset the replay has read
//!   ([`Inflight::replay_ceiling`](super::Inflight)), whatever raises the high-water.
//!
//! A short page ends the replay. Everything appended before that page's read was in it,
//! and everything appended after reaches the loop afterwards, when the session is live
//! again.
//!
//! ## Reading back past the backlog bound (0041-T19)
//!
//! On a store that keeps the session's log, the flow-control backlog is a window over
//! that log. An entry with an offset that does not fit is not evicted, and does not
//! evict an older one: it stays in the log ([`Hub::read_back_from`]), and a cursor reads
//! it back from there as the window frees, by the same rules as a resume replay. A live
//! delivery refused by the bound starts a cursor at its offset; a page entry refused by
//! it cuts the page there, and the next page starts with that entry. Every page is
//! applied by one function, [`Hub::apply_replay_page`]. While a cursor started this way
//! is active, a `QoS` > 0 delivery that has no copy in the log is not sent ahead of the
//! unread tail, and `QoS` 0 follows the cursor's [`Qos0Mode`].

use std::collections::{BTreeMap, HashSet};

use mqtt_core::{parse_shared, topic_matches, ClientId};
use mqtt_storage::{Offset, QueuedMessage, StorageError};
use tracing::{debug, warn};

use super::lanes::LaneJob;
use super::{publish_packet, Hub, OutState, Outbound, Packet, PendingOut, MAX_OUTBOUND_QUEUE};

/// Queued messages read per page. It bounds one read, not what a session keeps: the
/// whole queue replays, a page at a time, as the subscriber makes room. A page read for a
/// read-back is sized to the window instead, when that is smaller ([`Hub::page_limit`]).
pub(super) const REPLAY_PAGE: usize = 1_000;

/// What a live `QoS` 0 delivery to a session does while a cursor reads its log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Qos0Mode {
    /// Written, and reached by the cursor in the log's order (0041-T18). The resume
    /// replay starts here: its unread tail can hold `QoS` 0 queued while the session was
    /// offline.
    Write,
    /// Shed and counted. A resume replay that the backlog bound cut turns to this: its
    /// unread tail can still hold written `QoS` 0, which a live one must not overtake,
    /// and writing more would fill the log with what is legal to drop (0041-T19).
    Drop,
    /// Delivered as with no cursor. A read-back that a live delivery started holds no
    /// `QoS` 0 in its unread tail, and a `QoS` 0 may overtake `QoS` 1 and 2: MQTT orders
    /// a topic's messages per `QoS` (0041-T19).
    Live,
}

/// What each page's entries need from the attach that started the replay.
#[derive(Debug, Default)]
pub(super) struct ReplayState {
    /// Durable `QoS` 2 identities (ADR 0057) not yet married to their message, by offset.
    pub(super) restored: BTreeMap<Offset, (u16, bool)>,
    /// Offsets the attach resumed from the in-memory in-flight table with DUP.
    pub(super) resumed_offsets: HashSet<Offset>,
    /// Grants the current policy revoked at attach (ADR 0040 T3).
    pub(super) revoked_grants: Vec<String>,
}

/// A replay that has not reached the end of the session's queue yet.
#[derive(Debug)]
pub(super) struct ReplayCursor {
    /// The connection the replay delivers to; a newer connection starts its own.
    pub(super) conn_id: u64,
    /// The last offset read.
    pub(super) after: Offset,
    /// A page read is on the session's lane, or its result is being applied.
    pub(super) reading: bool,
    /// The most entries the page read or applied may hold; a page this long is not the
    /// last one.
    pub(super) limit: usize,
    /// What a live `QoS` 0 delivery to the session does meanwhile.
    pub(super) qos0: Qos0Mode,
    /// Carried from page to page.
    pub(super) state: ReplayState,
}

impl Hub {
    /// Replay one queued entry to `client`'s connection: skip what is already on the
    /// wire or settled, resume a durable `QoS` 2 handshake under its original id, drop
    /// what a revoked grant alone admits or what has expired, send the rest.
    pub(super) fn replay_entry(
        &mut self,
        client: &ClientId,
        outbound: &Outbound,
        qm: &QueuedMessage,
        now: u64,
        state: &mut ReplayState,
    ) {
        // Raise the truncation ceiling for every entry read, so the ones dropped below
        // are let go of even though nothing will deliver them (#124). Entries that ARE
        // sent additionally become owed, in `send_to_client`, and hold the ceiling down
        // until acknowledged.
        self.inflight
            .entry(client.clone())
            .or_default()
            .note_offset(qm.offset);
        // Still in the in-flight table means this is a client reconnect, not a broker
        // restart: the DUP resume at attach already re-sent it under its original packet
        // id — and for `QoS` 2 possibly as a bare PUBREL, because the client has
        // acknowledged receipt and only owes the release. Replaying the PUBLISH here
        // would deliver it twice. A write-elision fallback linked to a resumed entry
        // since the attach is added to the set too (`link_elided_offset`). Merely being
        // owed is not enough: an entry parked in the old connection's backlog is owed
        // and was never sent.
        if state.resumed_offsets.contains(&qm.offset) {
            debug!(client = %client.0, offset = qm.offset,
                   "queued message is still in flight in memory; not replaying");
            state.restored.remove(&qm.offset);
            return;
        }
        // Acknowledged on an earlier connection, kept in the queue only because an older
        // entry still owed blocks truncation (issue #1056): settled, not owed, and a copy
        // here would be a new message to the client.
        if self
            .inflight
            .get(client)
            .is_some_and(|inf| inf.settled_above_watermark(qm.offset))
        {
            debug!(client = %client.0, offset = qm.offset,
                   "queued message was acknowledged before this connection and awaits \
                    truncation; not replaying (#1056)");
            return;
        }
        // A broker restart with a durably-recorded id (ADR 0057): resume the handshake
        // mid-phrase UNDER THE ORIGINAL ID, never through a fresh allocation. Before
        // PUBREC: the PUBLISH goes out again with DUP and the id the subscriber may
        // already hold. After PUBREC: a bare PUBREL — the subscriber has the message;
        // re-publishing it is the #130 duplicate this table exists to prevent.
        if let Some((pkid, pubrec_seen)) = state.restored.remove(&qm.offset) {
            let inf = self.inflight.entry(client.clone()).or_default();
            inf.orphaned_qos2.remove(&pkid);
            inf.orphaned_qos2_cleanup.remove(&pkid);
            let out_state = if pubrec_seen {
                OutState::AwaitingPubComp
            } else {
                OutState::AwaitingPubRec
            };
            // Restored handshakes still owe their queued delivery. Without this, the
            // replay's prefix truncate can delete an earlier unacked restored message
            // while completing a later one (#577).
            inf.track(qm.offset);
            inf.pending.insert(
                pkid,
                PendingOut {
                    message: qm.message.clone(),
                    state: out_state,
                    offset: Some(qm.offset),
                },
            );
            let packet = if pubrec_seen {
                Packet::PubRel(pkid.into())
            } else {
                publish_packet(
                    &qm.message.topic,
                    qm.message.payload.clone(),
                    qm.message.qos,
                    Some(pkid),
                    true,
                    false,
                    None,
                    &qm.message.app,
                    &self.matching_sub_ids(client, &qm.message.topic),
                )
            };
            let _ = outbound.send_from(packet, self.delivery_origin(&qm.message.app));
            return;
        }
        // A queued message that only a revoked grant admits is dropped (ADR 0040 T3):
        // delivering it would leak data the new policy denies. A topic a surviving grant
        // also matches still replays.
        if !state.revoked_grants.is_empty() {
            let topic = &qm.message.topic;
            let admits = |f: &str| {
                let f = parse_shared(f).map_or(f, |(_, inner)| inner);
                topic_matches(f, topic)
            };
            let survives = self
                .subs
                .get(client)
                .is_some_and(|subs| subs.iter().any(|e| admits(&e.filter)));
            if state.revoked_grants.iter().map(String::as_str).any(admits) && !survives {
                debug!(client = %client.0, offset = qm.offset, %topic,
                       "dropping queued message for a revoked grant (ADR 0040 T3)");
                return;
            }
        }
        match qm.expiry_at {
            Some(deadline) if deadline <= now => {
                debug!(client = %client.0, offset = qm.offset, "dropping expired queued message");
                // EMQX's `expired`. Its interval has run out: none is left.
                self.note_delivery_dropped(client, "expired", &qm.message, false, Some(0));
            }
            Some(deadline) => {
                let remaining = u32::try_from(deadline - now).unwrap_or(u32::MAX);
                self.send_to_client(
                    client,
                    outbound,
                    &qm.message,
                    false,
                    Some(remaining),
                    Some(qm.offset),
                );
            }
            None => {
                self.send_to_client(client, outbound, &qm.message, false, None, Some(qm.offset));
            }
        }
    }

    /// The replay has read the whole queue: the durable `QoS` 2 ids it never married to
    /// a message are only POSSIBLE orphans. Released phase resumes PUBREL; PUBCOMP makes
    /// cleanup eligible. Unreleased phase can attempt cleanup immediately. Both paths
    /// must prove durable prefix retirement, not infer absence from the replay.
    pub(super) fn finish_replay(
        &mut self,
        client: &ClientId,
        outbound: &Outbound,
        restored: BTreeMap<Offset, (u16, bool)>,
    ) {
        for (offset, (pkid, pubrec_seen)) in restored {
            self.inflight
                .entry(client.clone())
                .or_default()
                .orphaned_qos2
                .insert(pkid, offset);
            if pubrec_seen {
                debug!(client = %client.0, pkid, offset,
                       "orphaned outbound QoS2 id in released phase; sending PUBREL");
                let _ = outbound.send(Packet::PubRel(pkid.into()));
            } else {
                // Absence from the replay is not proof of absence from storage. Check
                // this exact offset before retiring its ID. The store waits run on the
                // session lane (#575) so attach of an unrelated session is not parked
                // behind this proof.
                self.queue_unreleased_qos2_orphan(client, pkid, offset);
            }
        }
        self.submit_qos2_retire(client);
    }

    /// Read the replay's next page on `client`'s lane, if a replay is waiting for one
    /// and the subscriber has room: nothing in its backlog or staged behind a record,
    /// and its outbound queue under half of what the hub sheds `QoS` 0 at. Called after
    /// each page, whenever the backlog drains, and from the sweep, which catches a
    /// replay that waited on the outbound queue or on a full lane.
    pub(super) fn read_next_replay_page(&mut self, client: &ClientId) {
        let Some(cursor) = self.replays.get(client) else {
            return;
        };
        if cursor.reading {
            return;
        }
        let (conn_id, after) = (cursor.conn_id, cursor.after);
        let Some(online) = self.online.get(client) else {
            return;
        };
        if online.conn_id != conn_id || online.tx.is_closed() {
            return;
        }
        if online.tx.depth() >= MAX_OUTBOUND_QUEUE / 2
            || self
                .inflight
                .get(client)
                .is_some_and(|inf| !inf.backlog.is_empty() || inf.records_pending > 0)
        {
            return;
        }
        let limit = self.page_limit(client);
        let admitted = self
            .lane_for(client)
            .tx
            .try_send(LaneJob::ReplayPage {
                client: client.clone(),
                conn_id,
                after,
                limit,
            })
            .is_ok();
        if !admitted {
            debug!(client = %client.0, "session lane full; the sweep retries the replay page");
            return;
        }
        if let Some(lane) = self.append_lanes.get_mut(client) {
            lane.outstanding += 1;
        }
        if let Some(cursor) = self.replays.get_mut(client) {
            cursor.reading = true;
            cursor.limit = limit;
        }
    }

    /// How many entries the next page read for `client` asks for. A resume replay reads
    /// [`REPLAY_PAGE`]. A read-back (0041-T19) asks for no more than the window can take:
    /// the free in-flight quota, the backlog's message bound (and its byte bound at one
    /// envelope per entry), and one more, which the page's cut needs to see. With the
    /// defaults that is still [`REPLAY_PAGE`].
    pub(super) fn page_limit(&self, client: &ClientId) -> usize {
        if !self.backlog_read_back {
            return REPLAY_PAGE;
        }
        let limits = self.subscriber_limits;
        let free = self.inflight.get(client).map_or(REPLAY_PAGE, |inf| {
            usize::from(inf.receive_maximum)
                .saturating_sub(inf.pending.len() + inf.orphaned_qos2.len())
        });
        let window = limits
            .max_backlog_bytes
            .map_or(limits.max_backlog_messages, |cap| {
                limits
                    .max_backlog_messages
                    .min(cap / crate::backpressure::ENTRY_OVERHEAD)
            });
        free.saturating_add(window)
            .saturating_add(1)
            .clamp(1, REPLAY_PAGE)
    }

    /// The backlog refused a delivery to `client` at `offset`, which the session's log
    /// holds (0041-T19): leave it there and read it back. Truncation stops below it from
    /// this moment, whatever raises the high-water, and a cursor reads the log from it as
    /// the window frees. Called while a page is applied, it moves that page's cursor back
    /// to the refused entry, which cuts the page there.
    pub(super) fn read_back_from(&mut self, client: &ClientId, offset: Offset) {
        let after = offset.saturating_sub(1);
        let inf = self.inflight.entry(client.clone()).or_default();
        inf.replay_ceiling = Some(inf.replay_ceiling.map_or(after, |c| c.min(after)));
        let Some(conn_id) = self.online.get(client).map(|o| o.conn_id) else {
            // Nobody to read back to: the entry stays in the log, above the ceiling, for
            // the next attach's replay.
            return;
        };
        if let Some(cursor) = self
            .replays
            .get_mut(client)
            .filter(|c| c.conn_id == conn_id)
        {
            debug_assert!(
                cursor.reading,
                "a cursor's page refused an entry outside the page's apply"
            );
            cursor.after = cursor.after.min(after);
            if cursor.qos0 == Qos0Mode::Write {
                cursor.qos0 = Qos0Mode::Drop;
            }
            return;
        }
        debug!(client = %client.0, offset,
               "backlog full: leaving the session's newest messages in its log and reading \
                them back as it catches up");
        if let Some(m) = &self.metrics {
            m.backlog_read_back();
        }
        self.replays.insert(
            client.clone(),
            ReplayCursor {
                conn_id,
                after,
                reading: false,
                limit: 0,
                qos0: Qos0Mode::Live,
                state: ReplayState::default(),
            },
        );
    }

    /// Apply a page read for `client`'s connection `conn_id`, under its cursor: the
    /// attach's first page and every page read on the lane after it. Each entry goes
    /// through [`replay_entry`](Self::replay_entry). An entry the backlog refuses
    /// (0041-T19) cuts the page: what follows it is not sent, and the next page starts
    /// with it. The cursor stays in place, marked `reading`, until the page is applied,
    /// so a drain inside a send cannot read a second page meanwhile.
    pub(super) fn apply_replay_page(
        &mut self,
        client: &ClientId,
        conn_id: u64,
        outbound: &Outbound,
        entries: Vec<QueuedMessage>,
    ) {
        let Some(cursor) = self.replays.get_mut(client) else {
            return;
        };
        let full = entries.len() >= cursor.limit;
        let mut state = std::mem::take(&mut cursor.state);
        let now = self.clock.now_epoch_secs();
        let mut cut = false;
        for qm in entries {
            match self.replays.get_mut(client) {
                Some(c) if c.conn_id == conn_id => c.after = qm.offset,
                _ => return,
            }
            self.replay_entry(client, outbound, &qm, now, &mut state);
            // A send can find the connection gone; its own detach then ends the replay.
            if self.online.get(client).map(|o| o.conn_id) != Some(conn_id) {
                return;
            }
            match self.replays.get(client) {
                Some(c) if c.conn_id == conn_id => {
                    if c.after < qm.offset {
                        cut = true;
                        break;
                    }
                }
                _ => return,
            }
        }
        let Some(cursor) = self.replays.get_mut(client) else {
            return;
        };
        cursor.reading = false;
        let after = cursor.after;
        if full || cut {
            // A durable `QoS` 2 identity at or below what has been read matched nothing in
            // the log, which reads in offset order: it is an orphan now. Left for the end
            // of the replay it would hold a slot of the quota the replay waits on.
            let rest = state.restored.split_off(&(after + 1));
            let orphans = std::mem::replace(&mut state.restored, rest);
            cursor.state = state;
            if let Some(inf) = self.inflight.get_mut(client) {
                inf.replay_ceiling = Some(after);
            }
            if !orphans.is_empty() {
                self.finish_replay(client, outbound, orphans);
            }
            self.truncate_acked(client);
            self.read_next_replay_page(client);
            return;
        }
        self.replays.remove(client);
        debug!(client = %client.0, up_to = after, "replay reached the end of the queue");
        if let Some(inf) = self.inflight.get_mut(client) {
            inf.replay_ceiling = None;
        }
        self.truncate_acked(client);
        self.finish_replay(client, outbound, state.restored);
    }

    /// The sweep's turn: read the next page for every replay that is waiting for room.
    pub(super) fn pump_replays(&mut self) {
        if self.replays.is_empty() {
            return;
        }
        let waiting: Vec<ClientId> = self
            .replays
            .iter()
            .filter(|(_, c)| !c.reading)
            .map(|(client, _)| client.clone())
            .collect();
        for client in waiting {
            self.read_next_replay_page(&client);
        }
    }

    /// A replay page read on `client`'s lane came back.
    pub(super) async fn replay_page_done(
        &mut self,
        client: &ClientId,
        conn_id: u64,
        result: Result<Vec<QueuedMessage>, StorageError>,
    ) {
        if let Some(lane) = self.append_lanes.get_mut(client) {
            lane.outstanding = lane.outstanding.saturating_sub(1);
        }
        // A page read for a connection that has since been replaced or gone: the newer
        // connection's attach starts its own replay from the beginning. A cursor that is
        // not reading did not ask for this page.
        let current = self.online.get(client).map(|o| o.conn_id) == Some(conn_id)
            && self
                .replays
                .get(client)
                .is_some_and(|c| c.conn_id == conn_id && c.reading);
        if !current {
            return;
        }
        let entries = match result {
            Ok(entries) => entries,
            Err(error) => {
                // As for the attach's first page: carrying on would leave the client
                // attached with its queue undelivered until it happened to reconnect.
                // Close it instead; its reconnect replays the queue from the start.
                warn!(client = %client.0, %error,
                      "a page of queued messages could not be read for replay; closing \
                       the connection so the client reconnects and receives them");
                self.replays.remove(client);
                self.close_for_retry(client, conn_id).await;
                return;
            }
        };
        let Some(outbound) = self.online.get(client).map(|o| o.tx.clone()) else {
            return;
        };
        self.apply_replay_page(client, conn_id, &outbound, entries);
    }
}
