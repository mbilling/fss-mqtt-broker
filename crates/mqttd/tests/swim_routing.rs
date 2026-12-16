//! SWIM-driven cluster test: two nodes are given **no static peer list** — they
//! discover each other via SWIM gossip, the membership layer establishes the
//! peer link, and a publish on one node reaches a subscriber on the other.

mod common;

use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use mqtt_auth::basic::BasicAuthenticator;
use mqtt_auth::AllowAll;
use mqtt_cluster::placement::{Placement, DEFAULT_REPLICAS};
use mqtt_cluster::swim::{Config as SwimConfig, Swim};
use mqtt_cluster::swim_auth::{SwimAuth, KEY_LEN};
use mqtt_cluster::{swim_driver, NodeId};
use mqtt_codec::{
    packet::{Connect, Publish, Subscribe, SubscribeFilter},
    Packet, ProtocolVersion, QoS,
};
use mqtt_observability::AuditLog;
use mqtt_storage::MemorySessionStore;
use mqttd::conn::{ConnPolicy, ProxyContext};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::mpsc;
use tokio::time::timeout;

const V4: ProtocolVersion = ProtocolVersion::V311;

/// Tight SWIM timings so discovery converges in well under a second.
fn swim_cfg() -> SwimConfig {
    SwimConfig {
        protocol_period_ms: 150,
        ack_timeout_ms: 60,
        suspicion_timeout_ms: 500,
        suspicion_min_timeout_ms: 200,
        suspicion_confirmations: 3,
        dead_ttl_ms: 5000,
        indirect_probes: 2,
        gossip_fanout: 8,
        gossip_multiplier: 4,
        awareness_max: 8,
        isolation_rounds: 5,
        reprime_after: 3,
        reprime_on_rescued_probe: true,
        greet_pruned: true,
        suspicion_scales_with_log_n: false,
        confirm_before_dead: true,
        period_from_schedule: true,
        check_relayed_dead: true,
        whole_view_join_reply: true,
    }
}

/// Start one broker node with SWIM membership; returns its client and SWIM addrs.
async fn start_node(
    id: &str,
    swim_seeds: Vec<String>,
) -> (SocketAddr, String, Arc<RwLock<Placement>>) {
    let node_id = NodeId(id.to_string());
    let placement = Arc::new(RwLock::new(Placement::new(
        node_id.clone(),
        DEFAULT_REPLICAS,
    )));
    // One hub loop, or `MQTTD_HUB_SHARDS` data shards (ADR 0093).
    let hub_tx = common::spawn_node_hub(&node_id, std::sync::Arc::new(MemorySessionStore::new()));

    // Client listener.
    let cli = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cli_addr = cli.local_addr().unwrap();
    let conn_tx = hub_tx.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = cli.accept().await.unwrap();
            tokio::spawn(mqttd::conn::handle(stream, conn_tx.clone()));
        }
    });

    // Peer-link listener; its address is what SWIM gossips as our routing address.
    let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_addr = peer_listener.local_addr().unwrap().to_string();
    tokio::spawn(mqttd::peer::serve_listener(
        peer_listener,
        node_id.clone(),
        hub_tx.clone(),
        None,
        None,
        None,
    ));

    // SWIM membership driving the peer mesh. No static dialing anywhere.
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let swim_addr = socket.local_addr().unwrap().to_string();
    let swim = Swim::new(
        node_id.clone(),
        swim_addr.clone(),
        peer_addr,
        None,
        1,
        swim_cfg(),
        swim_seeds,
    );
    let (event_tx, event_rx) = mpsc::unbounded_channel();
    // The cluster-shared gossip key (ADR 0003): this test exercises the
    // authenticated path end-to-end.
    let auth = SwimAuth::new(&[0x5A; KEY_LEN]);
    tokio::spawn(swim_driver::run(
        socket,
        swim,
        Duration::from_millis(20),
        event_tx,
        Some(auth),
        None, // no anti-replay sequencing in this test
        None, // no reject sink in this test
        None, // no cluster identity in this harness
        None, // no isolation flag in this test
        std::future::pending(),
    ));
    tokio::spawn(mqttd::cluster::maintain_peer_links(
        event_rx,
        node_id,
        hub_tx,
        None,
        Some(placement.clone()),
        None,
        None,
    ));

    (cli_addr, swim_addr, placement)
}

struct Client {
    reader: mqtt_net::FrameReader<tokio::net::tcp::OwnedReadHalf>,
    writer: mqtt_net::FrameWriter<tokio::net::tcp::OwnedWriteHalf>,
}

impl Client {
    async fn connect(addr: SocketAddr, id: &str) -> Self {
        Self::connect_with(addr, id, true).await
    }

    /// Connect with an explicit clean-session flag; a persistent
    /// (`clean_session=false`) session may be relocated to its owner (ADR 0005).
    async fn connect_with(addr: SocketAddr, id: &str, clean_session: bool) -> Self {
        let (rh, wh) = TcpStream::connect(addr).await.unwrap().into_split();
        let mut c = Client {
            reader: mqtt_net::FrameReader::new(rh, V4),
            writer: mqtt_net::FrameWriter::new(wh, V4),
        };
        c.writer
            .send(&Packet::Connect(Connect {
                properties: mqtt_codec::Properties::new(),
                protocol: V4,
                clean_session,
                keep_alive: 30,
                client_id: id.to_string(),
                last_will: None,
                username: None,
                password: None,
            }))
            .await
            .unwrap();
        assert!(matches!(c.recv().await, Some(Packet::ConnAck(_))));
        c
    }

    async fn subscribe(&mut self, filter: &str) {
        self.writer
            .send(&Packet::Subscribe(Subscribe {
                properties: mqtt_codec::Properties::new(),
                pkid: 1,
                filters: vec![SubscribeFilter {
                    options: mqtt_codec::SubscriptionOptions::default(),
                    path: filter.to_string(),
                    qos: QoS::AtMostOnce,
                }],
            }))
            .await
            .unwrap();
        assert!(matches!(self.recv().await, Some(Packet::SubAck(_))));
    }

    async fn publish(&mut self, topic: &str, payload: &'static [u8]) {
        self.writer
            .send(&Packet::Publish(Publish {
                properties: mqtt_codec::Properties::new(),
                dup: false,
                qos: QoS::AtMostOnce,
                retain: false,
                topic: topic.to_string(),
                pkid: None,
                payload: bytes::Bytes::from_static(payload),
            }))
            .await
            .unwrap();
    }

    /// Receive the next packet within a short window, or `None` on timeout/close.
    async fn recv(&mut self) -> Option<Packet> {
        timeout(Duration::from_millis(300), self.reader.next_packet())
            .await
            .ok()
            .and_then(Result::ok)
            .flatten()
    }
}

/// Publish on `from` until `sub` receives `topic`, retrying while SWIM discovery
/// and interest propagation converge in the background.
async fn assert_routes(sub: &mut Client, from: &mut Client, topic: &str, payload: &'static [u8]) {
    for attempt in 0..50 {
        from.publish(topic, payload).await;
        if let Some(Packet::Publish(p)) = sub.recv().await {
            assert_eq!(p.topic, topic);
            assert_eq!(&p.payload[..], payload);
            return;
        }
        assert!(attempt < 49, "message never arrived across the cluster");
    }
}

#[tokio::test]
async fn swim_discovery_establishes_routing_both_ways() {
    // Node A is the seed; node B joins through it. Ids are ordered so A owns
    // the link (A dials), exercising the dial side and the accept side.
    let (cli_a, swim_a, _pa) = start_node("swim-node-a", vec![]).await;
    let (cli_b, _swim_b, _pb) = start_node("swim-node-b", vec![swim_a]).await;

    // A subscriber on A receives a publish originating on B...
    let mut sub_a = Client::connect(cli_a, "sub-a").await;
    sub_a.subscribe("swim/+/data").await;
    let mut pub_b = Client::connect(cli_b, "pub-b").await;
    assert_routes(&mut sub_a, &mut pub_b, "swim/zone1/data", b"b-to-a").await;

    // ...and the same link carries interest and messages the other way.
    let mut sub_b = Client::connect(cli_b, "sub-b").await;
    sub_b.subscribe("swim/back/#").await;
    let mut pub_a = Client::connect(cli_a, "pub-a").await;
    assert_routes(&mut sub_b, &mut pub_a, "swim/back/data", b"a-to-b").await;
}

/// ADR 0005 step 1: as SWIM membership converges, each node's placement ring
/// learns the other and the two nodes agree on every session's owner — the
/// determinism cross-node session affinity (step 2) and takeover (F) rely on.
#[tokio::test]
async fn placement_converges_across_the_cluster() {
    let (_cli_a, swim_a, pa) = start_node("place-a", vec![]).await;
    let (_cli_b, _swim_b, pb) = start_node("place-b", vec![swim_a]).await;

    // Wait for both rings to see two members (membership converged).
    let converged = {
        let mut ok = false;
        for _ in 0..200 {
            if pa.read().unwrap().member_count() == 2 && pb.read().unwrap().member_count() == 2 {
                ok = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        ok
    };
    assert!(converged, "placement rings did not converge to two members");

    // Both nodes compute the same owner for every client id, and ownership is
    // actually split between them (sharded, not all on one node).
    let (mut on_a, mut on_b) = (0, 0);
    for i in 0..200 {
        let client = format!("client-{i}");
        let owner_a = pa.read().unwrap().owner(&client);
        let owner_b = pb.read().unwrap().owner(&client);
        assert_eq!(owner_a, owner_b, "nodes disagree on owner of {client}");
        match owner_a.0.as_str() {
            "place-a" => on_a += 1,
            "place-b" => on_b += 1,
            other => panic!("unexpected owner {other}"),
        }
    }
    assert!(
        on_a > 0 && on_b > 0,
        "ownership not sharded: a={on_a} b={on_b}"
    );
}

/// Like [`start_node`], but with session relocation enabled (ADR 0005): the
/// client listener serves through `handle_stream` with a proxy-capable policy,
/// and the peer listener accepts sessions relocated here by other nodes. The
/// plaintext mesh is used, so the proxy connector is `None`.
async fn start_proxy_node(
    id: &str,
    swim_seeds: Vec<String>,
) -> (SocketAddr, String, Arc<RwLock<Placement>>) {
    let node_id = NodeId(id.to_string());
    let placement = Arc::new(RwLock::new(Placement::new(
        node_id.clone(),
        DEFAULT_REPLICAS,
    )));
    let policy = Arc::new(ConnPolicy {
        anonymous: None,
        auth: mqttd::conn::auth_handle(Arc::new(BasicAuthenticator {
            allow_anonymous: true,
        })),
        authz: mqttd::conn::authz_handle(Arc::new(AllowAll)),
        identity_source: mqtt_auth::mtls::IdentitySource::default(),
        audit: Arc::new(AuditLog::new()),
        proxy: Some(ProxyContext {
            node: node_id.clone(),
            placement: placement.clone(),
            connector: None, // plaintext mesh
            cluster_crl: None,
            own_cert_end: None,
            durable: false,
        }),
        node: Some(node_id.clone()),
        store: None,
        connect_timeout: std::time::Duration::from_secs(10),
        shutdown: None,
        metrics: None,
        enhanced: None,
        ingress: None,
        rules: None,
    });
    // One hub loop, or `MQTTD_HUB_SHARDS` data shards (ADR 0093).
    let hub_tx = common::spawn_node_hub(&node_id, std::sync::Arc::new(MemorySessionStore::new()));

    // Client listener: full handle_stream path (with relocation).
    let cli = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cli_addr = cli.local_addr().unwrap();
    let conn_tx = hub_tx.clone();
    let conn_policy = policy.clone();
    tokio::spawn(async move {
        loop {
            let (stream, peer) = cli.accept().await.unwrap();
            let p = conn_policy.clone();
            let h = conn_tx.clone();
            tokio::spawn(async move {
                mqttd::conn::handle_stream(stream, Some(peer), None, p, h).await;
            });
        }
    });

    // Peer listener serves sessions relocated here (Some(policy)).
    let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_addr = peer_listener.local_addr().unwrap().to_string();
    tokio::spawn(mqttd::peer::serve_listener(
        peer_listener,
        node_id.clone(),
        hub_tx.clone(),
        None,
        Some(policy.clone()),
        None,
    ));

    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let swim_addr = socket.local_addr().unwrap().to_string();
    let swim = Swim::new(
        node_id.clone(),
        swim_addr.clone(),
        peer_addr,
        None,
        1,
        swim_cfg(),
        swim_seeds,
    );
    let (event_tx, event_rx) = mpsc::unbounded_channel();
    let auth = SwimAuth::new(&[0x5A; KEY_LEN]);
    tokio::spawn(swim_driver::run(
        socket,
        swim,
        Duration::from_millis(20),
        event_tx,
        Some(auth),
        None, // no anti-replay sequencing in this test
        None, // no reject sink in this test
        None, // no cluster identity in this harness
        None, // no isolation flag in this test
        std::future::pending(),
    ));
    tokio::spawn(mqttd::cluster::maintain_peer_links(
        event_rx,
        node_id,
        hub_tx,
        None,
        Some(placement.clone()),
        None,
        None,
    ));

    (cli_addr, swim_addr, placement)
}

/// ADR 0005 step 2: a persistent session connecting to a node that is **not**
/// its placement owner is relocated to the owner and served there — a publish
/// reaches it across the proxy. This is the sharded-session-capacity milestone.
#[tokio::test]
async fn persistent_session_is_relocated_to_its_owner() {
    let (cli_a, swim_a, pa) = start_proxy_node("proxy-a", vec![]).await;
    let (cli_b, _swim_b, pb) = start_proxy_node("proxy-b", vec![swim_a]).await;

    // Wait for placement convergence.
    let converged = {
        let mut ok = false;
        for _ in 0..200 {
            if pa.read().unwrap().member_count() == 2 && pb.read().unwrap().member_count() == 2 {
                ok = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        ok
    };
    assert!(converged, "placement did not converge");

    // Find a client id owned by B, and connect its persistent session to A — the
    // non-owner. A must relocate it to B, where it really lives.
    let owned_by_b = (0..500)
        .map(|i| format!("dev-{i}"))
        .find(|c| pa.read().unwrap().owner(c).0 == "proxy-b")
        .expect("some client id is owned by proxy-b");

    let mut sub = Client::connect_with(cli_a, &owned_by_b, false).await;
    sub.subscribe("relocate/+/data").await;

    // A publisher on B publishes; the relocated subscriber (served on B, relayed
    // back through A) receives it. Retry while interest propagates.
    let mut publ = Client::connect(cli_b, "publisher").await;
    for attempt in 0..50 {
        publ.publish("relocate/z/data", b"via-owner").await;
        if let Some(Packet::Publish(p)) = sub.recv().await {
            assert_eq!(p.topic, "relocate/z/data");
            assert_eq!(&p.payload[..], b"via-owner");
            return;
        }
        assert!(attempt < 49, "relocated session never received the publish");
    }
}
