//! A link between two nodes' durable planes for tests, with a switch for each
//! direction and each of the link's two planes.
//!
//! The lease group's frames (`RaftRpc`, `RaftRpcReply`) are one plane and everything
//! else is the copies' plane, so a test can cut the lease group while the copies
//! still answer, and the other way round. A switch is open, loses what arrives, or
//! keeps it in order until it is opened.
//!
//! Frames travel as bytes, through the codec. The receiving end does what the
//! broker's own reader does (`mqttd`'s `peer.rs`, `forward_inbound`): a `Replicate`
//! goes to its shard's writer from the reader's own loop, a `ReplicateAck` wakes its
//! append in place, and every other frame gets a task. A reader that waited for each
//! frame to be handled before it read on would hold a catch-up whose
//! acknowledgements come over the same link.
//!
//! One thing of the broker's link is not here. The broker sends consensus frames
//! and acknowledgements on a control lane that its pump drains before the bulk
//! lane; this link has one lane each way. So nothing here shows an acknowledgement
//! overtaking bulk data, or what a backlog of bulk data holds back.

use crate::durable_plane::DurablePlane;
use crate::peer::{self, PeerMessage};
use crate::NodeId;
use bytes::BytesMut;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// Read one frame from `rh`, or `None` when the stream has ended.
///
/// # Panics
///
/// Where the bytes are no frame: the test that sent them fails there, and not
/// later with a request that was never answered.
pub(crate) async fn read_frame(
    rh: &mut (impl AsyncRead + Unpin),
    buf: &mut BytesMut,
) -> Option<PeerMessage> {
    loop {
        match peer::decode(buf) {
            Ok(Some(msg)) => return Some(msg),
            Ok(None) => {}
            Err(fault) => panic!("a frame on a test link does not decode: {fault:?}"),
        }
        if rh.read_buf(buf).await.ok()? == 0 {
            return None;
        }
    }
}

/// What a switch does with a frame that arrives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Switch {
    /// The frame is handled.
    Open,
    /// The frame is read and dropped: a link that is up and carries nothing.
    Lost,
    /// The frame is held, and handled in its order when the switch is opened.
    Kept,
}

/// The two planes of a link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Plane {
    /// The lease group: its requests and their answers.
    Leases,
    /// The copies: appends, reads, listings, catch-up, and their answers.
    Copies,
}

fn plane_of(frame: &PeerMessage) -> Plane {
    match frame {
        PeerMessage::RaftRpc { .. } | PeerMessage::RaftRpcReply { .. } => Plane::Leases,
        _ => Plane::Copies,
    }
}

/// The switches for what arrives at one end, and what they keep.
struct Gate {
    leases: Switch,
    copies: Switch,
    kept: VecDeque<PeerMessage>,
}

impl Gate {
    fn switch(&mut self, plane: Plane) -> &mut Switch {
        match plane {
            Plane::Leases => &mut self.leases,
            Plane::Copies => &mut self.copies,
        }
    }
}

/// One end of a link: a node's plane, the way out to the other end, and the
/// switches for what arrives here.
struct End {
    name: NodeId,
    plane: DurablePlane,
    out: mpsc::UnboundedSender<PeerMessage>,
    gate: Mutex<Gate>,
}

impl End {
    /// Handle `frame` as the broker's reader does.
    fn deliver(&self, frame: PeerMessage) {
        match frame {
            PeerMessage::Replicate {
                req_id, epoch, op, ..
            } => {
                (self.plane).submit_replicate(req_id, epoch, op, self.out.downgrade());
            }
            PeerMessage::ReplicateAck {
                req_id, accepted, ..
            } => self.plane.complete_replicate_ack(req_id, accepted),
            frame => {
                let (plane, out) = (self.plane.clone(), self.out.clone());
                tokio::spawn(async move {
                    if let Some(reply) = plane.handle(frame).await {
                        let _ = out.send(reply);
                    }
                });
            }
        }
    }

    /// A frame has arrived: what its plane's switch says is done with it.
    fn arrive(&self, frame: PeerMessage) {
        let mut gate = self.gate.lock().unwrap_or_else(PoisonError::into_inner);
        match *gate.switch(plane_of(&frame)) {
            Switch::Open => self.deliver(frame),
            Switch::Lost => {}
            Switch::Kept => gate.kept.push_back(frame),
        }
    }

    /// Set the switch of `plane`. Opened, it hands on what it kept, in order, before
    /// anything that arrives later: the gate stays locked while it does, and a frame
    /// that arrives meanwhile waits for the lock. Set to lose, it loses what it kept.
    fn set(&self, plane: Plane, to: Switch) {
        let mut gate = self.gate.lock().unwrap_or_else(PoisonError::into_inner);
        *gate.switch(plane) = to;
        if to == Switch::Kept {
            return;
        }
        let kept = std::mem::take(&mut gate.kept);
        for frame in kept {
            if plane_of(&frame) != plane {
                gate.kept.push_back(frame);
            } else if to == Switch::Open {
                self.deliver(frame);
            }
        }
    }
}

/// A link between two nodes' planes.
pub(crate) struct Link {
    ends: [Arc<End>; 2],
    tasks: Vec<JoinHandle<()>>,
}

/// Join `a` and `b` by a link at protocol version `proto` that carries their frames
/// both ways, every switch open. The link carries frames for as long as it is held.
#[must_use = "a link that is let go of carries nothing"]
pub(crate) fn join(a: (&NodeId, &DurablePlane), b: (&NodeId, &DurablePlane), proto: u32) -> Link {
    let (io_a, io_b) = tokio::io::duplex(256 * 1024);
    let (a_tx, a_rx) = mpsc::unbounded_channel();
    let (b_tx, b_rx) = mpsc::unbounded_channel();
    (a.1).register_with_proto(b.0, a_tx.clone(), a_tx.clone(), proto);
    (b.1).register_with_proto(a.0, b_tx.clone(), b_tx.clone(), proto);
    let end = |of: (&NodeId, &DurablePlane), out| {
        let gate = Gate {
            leases: Switch::Open,
            copies: Switch::Open,
            kept: VecDeque::new(),
        };
        Arc::new(End {
            name: of.0.clone(),
            plane: of.1.clone(),
            out,
            gate: Mutex::new(gate),
        })
    };
    let ends = [end(a, a_tx), end(b, b_tx)];
    let mut tasks = pump(ends[0].clone(), io_a, a_rx);
    tasks.extend(pump(ends[1].clone(), io_b, b_rx));
    Link { ends, tasks }
}

/// The two tasks of one end: what the node sends goes out as bytes, and what comes
/// in is read frame by frame and arrives at the end's switches.
fn pump(
    end: Arc<End>,
    io: DuplexStream,
    mut out_rx: mpsc::UnboundedReceiver<PeerMessage>,
) -> Vec<JoinHandle<()>> {
    let (mut rh, mut wh) = tokio::io::split(io);
    let writer = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            let mut bytes = Vec::new();
            if peer::encode(&msg, &mut bytes).is_err() || wh.write_all(&bytes).await.is_err() {
                break;
            }
        }
    });
    let reader = tokio::spawn(async move {
        let mut buf = BytesMut::new();
        while let Some(frame) = read_frame(&mut rh, &mut buf).await {
            end.arrive(frame);
        }
    });
    vec![writer, reader]
}

impl Link {
    fn end(&self, at: &NodeId) -> &End {
        let found = self.ends.iter().find(|end| end.name == *at);
        found.unwrap_or_else(|| panic!("the link has no end at {at:?}"))
    }

    /// Set the switch for the frames of `plane` that arrive at `at`.
    pub(crate) fn set(&self, at: &NodeId, plane: Plane, to: Switch) {
        self.end(at).set(plane, to);
    }

    /// How many frames the switches at `at` keep.
    pub(crate) fn kept(&self, at: &NodeId) -> usize {
        let gate = self.end(at).gate.lock();
        gate.unwrap_or_else(PoisonError::into_inner).kept.len()
    }

    /// Set the switches of `plane` in both directions.
    pub(crate) fn set_both(&self, plane: Plane, to: Switch) {
        for end in &self.ends {
            end.set(plane, to);
        }
    }

    /// A link that is up and carries nothing: every frame is lost, and both nodes
    /// stay registered with each other, as with a peer that has stopped answering
    /// and has not timed out yet.
    pub(crate) fn silence(&self) {
        self.set_both(Plane::Leases, Switch::Lost);
        self.set_both(Plane::Copies, Switch::Lost);
    }

    /// Every switch open.
    pub(crate) fn open(&self) {
        self.set_both(Plane::Leases, Switch::Open);
        self.set_both(Plane::Copies, Switch::Open);
    }

    /// A link that dropped: its tasks end, and then each node fails the other on
    /// both planes, as the hub does for a peer whose link is gone. In that order, so
    /// that the link reads no further frame once a node has failed its peer. A frame
    /// that a task has taken already is still handled: its answer finds no link.
    pub(crate) fn cut(self) {
        for task in &self.tasks {
            task.abort();
        }
        let [a, b] = &self.ends;
        a.plane.fail(&b.name);
        b.plane.fail(&a.name);
    }
}

/// A link that is let go of carries nothing more: its tasks end with it, and hold
/// the two nodes no longer. The nodes stay registered with each other unless the
/// link was [`cut`](Link::cut).
impl Drop for Link {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{join, Link, Plane, Switch};
    use crate::cluster_log::{ReplOp, ReplicaState, ReplicaTransport};
    use crate::durable_plane::{CatchUpSource, DurablePlane};
    use crate::lease_group::{config, leased, propose, LeaseRaft};
    use crate::lease_raft::LeaseRequest;
    use crate::lease_store::LeaseStore;
    use crate::node_registry::raft_id;
    use crate::peer::PROTO_AGREED_SETS;
    use crate::raft_mesh::MeshRaftNetwork;
    use crate::repl_net::PeerReplicaTransport;
    use crate::NodeId;
    use openraft::{BasicNode, Raft, ServerState};
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};
    use tokio::sync::mpsc;

    /// How long a request of these nodes waits for its answer.
    const ANSWER: Duration = Duration::from_millis(400);

    fn n(name: &str) -> NodeId {
        NodeId(name.to_owned())
    }

    /// A node: its plane, its lease group's network and its lease store.
    struct Node {
        name: NodeId,
        plane: DurablePlane,
        net: MeshRaftNetwork,
        leases: LeaseStore,
    }

    async fn node(name: &str) -> Node {
        let net = MeshRaftNetwork::new();
        let leases = LeaseStore::new();
        let (log, state) = (leases.clone(), leases.clone());
        let raft: LeaseRaft = Raft::new(raft_id(&n(name)), config(), net.clone(), log, state)
            .await
            .unwrap();
        let placement = crate::placement::Placement::new(n(name), 2);
        let plane = DurablePlane::new(
            raft,
            net.clone(),
            Arc::new(PeerReplicaTransport::with_timeout(ANSWER)),
            Arc::new(Mutex::new(ReplicaState::new())),
            Arc::new(std::sync::RwLock::new(placement)),
        );
        Node {
            name: n(name),
            plane,
            net,
            leases,
        }
    }

    fn joined(a: &Node, b: &Node) -> Link {
        join((&a.name, &a.plane), (&b.name, &b.plane), PROTO_AGREED_SETS)
    }

    fn append(key: &str, offset: u64) -> ReplOp {
        ReplOp::Append {
            key: key.to_owned(),
            offset,
            seq: offset,
            record: vec![u8::try_from(offset).unwrap()],
        }
    }

    /// Whether `from` gets an answer when it reads a key of `of`'s copy.
    async fn answers(from: &Node, of: &Node) -> bool {
        let read = from.plane.transport().read_vouched(&of.name, "q/k");
        read.await.is_some()
    }

    async fn until(what: &str, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !done() {
            assert!(Instant::now() < deadline, "{what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// A silenced link is a peer that has stopped answering and has not timed out:
    /// both nodes stay registered with each other on both planes, and a request gets
    /// no answer. Opened, it answers again. Cut, each node has failed the other, and
    /// the link's tasks are gone with what they held of the two nodes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_silenced_link_stays_registered_and_delivers_nothing() {
        let (a, b) = (node("tl-a1").await, node("tl-b1").await);
        let holders = |of: &Node| Arc::strong_count(of.plane.transport());
        let alone = (holders(&a), holders(&b));
        let link = joined(&a, &b);
        assert!(holders(&a) > alone.0 && holders(&b) > alone.1);
        assert!(answers(&a, &b).await && answers(&b, &a).await);

        link.silence();
        assert!(!answers(&a, &b).await && !answers(&b, &a).await);
        let registered = |at: &Node, of: &Node| {
            at.plane.transport().linked(&of.name) && at.net.is_connected(raft_id(&of.name))
        };
        assert!(registered(&a, &b) && registered(&b, &a));

        link.open();
        assert!(answers(&a, &b).await && answers(&b, &a).await);

        link.cut();
        assert!(!registered(&a, &b) && !registered(&b, &a));
        assert!(!answers(&a, &b).await);
        until("a cut link's tasks still hold the nodes", || {
            (holders(&a), holders(&b)) == alone
        })
        .await;
    }

    /// A switch that keeps holds what arrives and hands it on in its order when it
    /// is opened. Three appends arrive, the second at a later epoch than the other
    /// two: in their order the copy takes the first two and refuses the third, which
    /// is below its fence by then. In any other order it would refuse another one.
    /// What the other plane's switch says does not touch them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn kept_frames_arrive_in_order_when_the_link_opens() {
        let (a, b) = (node("tl-a2").await, node("tl-b2").await);
        let link = joined(&a, &b);
        link.set(&b.name, Plane::Copies, Switch::Kept);
        let (taken_tx, mut taken) = mpsc::unbounded_channel();
        for (offset, epoch) in [(1, 1), (2, 2), (3, 1)] {
            let (plane, to, taken_tx) = (a.plane.clone(), b.name.clone(), taken_tx.clone());
            // Sent one after the other, so that they arrive in this order.
            let kept = link.kept(&b.name);
            tokio::spawn(async move {
                let op = append("q/k", offset);
                let took = plane.transport().deliver(&to, epoch, &op).await;
                let _ = taken_tx.send((offset, took));
            });
            until("an append never arrived", || link.kept(&b.name) > kept).await;
        }
        assert_eq!(link.kept(&b.name), 3);
        let held = |copy: &ReplicaState| copy.entries("q/k").len();
        assert_eq!(b.plane.with_copies(held), 0);

        link.set(&b.name, Plane::Copies, Switch::Open);
        let mut took = BTreeMap::new();
        while took.len() < 3 {
            let (offset, accepted) = tokio::time::timeout(Duration::from_secs(5), taken.recv())
                .await
                .expect("an append was never answered")
                .unwrap();
            took.insert(offset, accepted);
        }
        assert_eq!(took, BTreeMap::from([(1, true), (2, true), (3, false)]));
        assert_eq!(b.plane.with_copies(held), 2);

        // A switch set to lose loses what it had kept.
        link.set(&b.name, Plane::Copies, Switch::Kept);
        let third = append("q/k", 3);
        let lost = a.plane.transport().deliver(&b.name, 2, &third);
        let (lost, ()) = tokio::join!(lost, async {
            until("the append never arrived", || link.kept(&b.name) == 1).await;
            // The lease group's switch does nothing to a frame of the copies.
            link.set(&b.name, Plane::Leases, Switch::Lost);
            link.set(&b.name, Plane::Leases, Switch::Open);
            assert_eq!(link.kept(&b.name), 1);
            link.set(&b.name, Plane::Copies, Switch::Lost);
        });
        assert!(!lost);
        assert_eq!((link.kept(&b.name), b.plane.with_copies(held)), (0, 2));
    }

    /// The two planes are switched apart. With the lease group's plane lost the
    /// second node gets no entry of the lease log while its copy still answers a
    /// read; with the copies' plane lost it is the other way round.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_lease_group_can_be_cut_while_the_copies_are_not() {
        let (a, b) = (node("tl-a3").await, node("tl-b3").await);
        let ids = [raft_id(&a.name), raft_id(&b.name)];
        let voters = BTreeMap::from([(ids[0], BasicNode::default())]);
        a.plane.raft().initialize(voters).await.unwrap();
        let wait = a.plane.raft().wait(Some(Duration::from_secs(15)));
        wait.state(ServerState::Leader, "it leads").await.unwrap();
        let link = joined(&a, &b);
        let add = || {
            a.plane
                .raft()
                .add_learner(ids[1], BasicNode::default(), false)
        };
        leased(add).await.unwrap();
        let assign = |group| {
            let request = LeaseRequest::Assign {
                group,
                node: ids[0],
            };
            propose(a.plane.raft(), request)
        };
        let leased_at_b =
            || -> BTreeSet<u64> { b.leases.state().leases().map(|(g, _)| g).collect() };
        assign(0).await.unwrap();
        until("the learner was not fed", || leased_at_b().contains(&0)).await;

        link.set_both(Plane::Leases, Switch::Lost);
        assign(1).await.unwrap();
        assert!(answers(&a, &b).await && answers(&b, &a).await);
        // SETTLE(testlink-leases-lost): the claim is a negative, that no entry of the
        // lease log crosses a link whose lease plane is lost. The leader sends at
        // every heartbeat, many times in this second.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(leased_at_b(), BTreeSet::from([0]));

        link.set_both(Plane::Leases, Switch::Open);
        link.set_both(Plane::Copies, Switch::Lost);
        until("the lease log did not come back", || {
            leased_at_b().contains(&1)
        })
        .await;
        assign(2).await.unwrap();
        until("the lease log stopped", || leased_at_b().contains(&2)).await;
        assert!(!answers(&a, &b).await && !answers(&b, &a).await);
    }

    /// An owner that is asked to catch a key up sends the key's entries back over
    /// the link the request came on, and waits for their acknowledgements, which
    /// come over that link too. A reader that waited for the request to be handled
    /// before it read on would never read them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_catch_up_over_a_link_does_not_wait_for_itself() {
        /// Sends the first entry of the key to the node that asked, and says
        /// whether it was taken.
        struct Refill {
            plane: DurablePlane,
            to: NodeId,
            took: mpsc::UnboundedSender<bool>,
        }
        #[async_trait::async_trait]
        impl CatchUpSource for Refill {
            async fn catch_up_key(&self, key: &str) {
                let first = append(key, 1);
                let sent = self.plane.transport().deliver(&self.to, 1, &first);
                let _ = self.took.send(sent.await);
            }
            async fn catch_up_key_to(&self, _key: &str, _target: &NodeId) {}
        }

        let (a, b) = (node("tl-a4").await, node("tl-b4").await);
        let _link = joined(&a, &b);
        let (took_tx, mut took) = mpsc::unbounded_channel();
        a.plane.set_catch_up_source(Arc::new(Refill {
            plane: a.plane.clone(),
            to: b.name.clone(),
            took: took_tx,
        }));
        b.plane.transport().request_catch_up(&a.name, "q/k");
        let took = tokio::time::timeout(Duration::from_secs(5), took.recv());
        assert_eq!(took.await.expect("the owner never answered"), Some(true));
        assert_eq!(b.plane.with_copies(|copy| copy.entries("q/k").len()), 1);
    }
}
