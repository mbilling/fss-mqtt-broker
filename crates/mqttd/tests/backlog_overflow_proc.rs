//! What a persistent session's flow-control backlog does at its bound, per store arm,
//! against the real binary (ADR 0041, 0041-T19, `MQTTD_BACKLOG_OVERFLOW`).
//!
//! The hub tests in `hub/tests/read_back.rs` prove read-back itself, with the switch
//! set by hand. `main.rs` sets that switch per store arm from `limits.backlog_overflow`,
//! and the maintainer's 2026-12-14 decision is about exactly that wiring: unset, the
//! in-memory store drops its oldest and a data directory reads back, and an explicit
//! value wins on either. Nothing below the binary can see which arm a running broker
//! took, so this boots it.
//!
//! The durable cluster arm is not booted here: it needs a lease group to come up. It
//! reads the same function with the same default as the data directory.

mod common;
mod listen_wait;
mod proc_common;

use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use common::Client;
use mqtt_codec::{Packet, QoS};
use proc_common::free_tcp_port;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

/// Named once, so a renamed series fails here rather than matching nothing.
const OVERFLOW: &str = "mqttd_publish_dropped_total{reason=\"backlog-overflow\"}";
const READ_BACK: &str = "mqttd_backlog_read_back_total";

/// More than the in-flight window (1) plus the backlog (2) can hold.
const MESSAGES: u16 = 10;

struct Broker(Child);

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Boot the binary on the in-memory store (`data_dir` false) or a data directory, with a
/// one-message in-flight window, a two-message backlog and `overflow` as
/// `MQTTD_BACKLOG_OVERFLOW` (`None` = unset).
async fn start(
    data_dir: bool,
    overflow: Option<&str>,
) -> (Broker, SocketAddr, SocketAddr, tempfile::TempDir) {
    let (child, (client, health, dir)) = listen_wait::spawn_listening(|| {
        let client: SocketAddr = format!("127.0.0.1:{}", free_tcp_port()).parse().unwrap();
        let health: SocketAddr = format!("127.0.0.1:{}", free_tcp_port()).parse().unwrap();
        let dir = tempfile::tempdir().expect("temp data dir");
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_mqttd"));
        for (k, _) in std::env::vars() {
            if k.starts_with("MQTTD_") {
                cmd.env_remove(k);
            }
        }
        cmd.env("MQTTD_NODE_ID", "backlog-node")
            .env("MQTTD_PLAINTEXT_BIND", client.to_string())
            .env("MQTTD_HEALTH_BIND", health.to_string())
            .env("MQTTD_ALLOW_ANONYMOUS", "1")
            .env("MQTTD_DURABLE_SESSIONS", "0")
            .env("MQTTD_MAX_INFLIGHT_MESSAGES", "1")
            .env("MQTTD_MAX_BACKLOG_MESSAGES", "2")
            .stderr(Stdio::null());
        if data_dir {
            cmd.env("MQTTD_DATA_DIR", dir.path());
        }
        if let Some(v) = overflow {
            cmd.env("MQTTD_BACKLOG_OVERFLOW", v);
        }
        (cmd, vec![client, health], (client, health, dir))
    })
    .await;
    (Broker(child), client, health, dir)
}

async fn metrics(health: SocketAddr) -> String {
    let mut stream = TcpStream::connect(health).await.expect("connect to health");
    stream
        .write_all(b"GET /metrics HTTP/1.0\r\nHost: localhost\r\n\r\n")
        .await
        .expect("send request");
    let mut body = Vec::new();
    stream.read_to_end(&mut body).await.expect("read response");
    String::from_utf8_lossy(&body).into_owned()
}

/// The value of `series` in a scrape. A labelled counter is not exported until it
/// moves, so absent is 0.
fn counter(body: &str, series: &str) -> u64 {
    body.lines()
        .find_map(|l| l.strip_prefix(series)?.strip_prefix(' '))
        .map_or(0, |v| v.trim().parse().expect("a counter value"))
}

/// Scrape until `series` is non-zero; return the last scrape either way.
async fn until_moved(health: SocketAddr, series: &str) -> String {
    let mut last = String::new();
    for _ in 0..100 {
        last = metrics(health).await;
        if counter(&last, series) > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    last
}

/// A persistent subscriber that takes one message and acks nothing, then `MESSAGES`
/// acknowledged publishes for it: the window holds one, the backlog two, and the rest
/// meet the bound.
async fn overrun_a_stalled_subscriber(addr: SocketAddr) -> Client {
    let (mut sub, _) = Client::connect_v311(addr, "slow", false).await;
    sub.subscribe(1, "t", QoS::AtLeastOnce).await;
    let (mut publisher, _) = Client::connect_v311(addr, "pub", true).await;
    for i in 1..=MESSAGES {
        publisher
            .publish(
                "t",
                i.to_string().as_bytes(),
                QoS::AtLeastOnce,
                Some(i),
                vec![],
            )
            .await;
        assert_eq!(publisher.recv().await, Packet::PubAck(i.into()));
    }
    sub
}

/// Ack each delivery as it arrives and return the payloads, until `MESSAGES` came.
async fn drain(sub: &mut Client) -> Vec<String> {
    let mut got = Vec::new();
    while got.len() < usize::from(MESSAGES) {
        let p = sub.expect_publish().await;
        got.push(String::from_utf8_lossy(&p.payload).into_owned());
        sub.puback(p.pkid.expect("a QoS 1 delivery has a packet id"))
            .await;
    }
    got
}

fn in_order() -> Vec<String> {
    (1..=MESSAGES).map(|i| i.to_string()).collect()
}

/// Unset on the in-memory store: drop-oldest, as before 1.4.0.
#[tokio::test]
async fn the_in_memory_store_drops_its_oldest_by_default() {
    let (_broker, addr, health, _dir) = start(false, None).await;
    let _sub = overrun_a_stalled_subscriber(addr).await;
    let body = until_moved(health, OVERFLOW).await;
    assert!(
        counter(&body, OVERFLOW) > 0,
        "no backlog-overflow drop:\n{body}"
    );
    assert_eq!(counter(&body, READ_BACK), 0, "{body}");
}

/// `read-back` on the in-memory store: nothing is dropped and everything arrives in order.
#[tokio::test]
async fn the_in_memory_store_reads_back_when_configured() {
    let (_broker, addr, health, _dir) = start(false, Some("read-back")).await;
    let mut sub = overrun_a_stalled_subscriber(addr).await;
    let body = until_moved(health, READ_BACK).await;
    assert!(
        counter(&body, READ_BACK) > 0,
        "no read-back started:\n{body}"
    );
    assert_eq!(drain(&mut sub).await, in_order());
    assert_eq!(counter(&metrics(health).await, OVERFLOW), 0);
}

/// Unset with a data directory: read-back, from the on-disk log, in order.
#[tokio::test]
async fn a_data_directory_reads_back_by_default() {
    let (_broker, addr, health, _dir) = start(true, None).await;
    let mut sub = overrun_a_stalled_subscriber(addr).await;
    let body = until_moved(health, READ_BACK).await;
    assert!(
        counter(&body, READ_BACK) > 0,
        "no read-back started:\n{body}"
    );
    assert_eq!(drain(&mut sub).await, in_order());
    assert_eq!(counter(&metrics(health).await, OVERFLOW), 0);
}

/// `drop-oldest` with a data directory: 1.3.0's rule.
#[tokio::test]
async fn a_data_directory_drops_its_oldest_when_configured() {
    let (_broker, addr, health, _dir) = start(true, Some("drop-oldest")).await;
    let _sub = overrun_a_stalled_subscriber(addr).await;
    let body = until_moved(health, OVERFLOW).await;
    assert!(
        counter(&body, OVERFLOW) > 0,
        "no backlog-overflow drop:\n{body}"
    );
    assert_eq!(counter(&body, READ_BACK), 0, "{body}");
}
