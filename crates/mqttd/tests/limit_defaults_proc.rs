//! Which release's default limits a booted broker applies, and what its cluster id records
//! (ADR 0041, 0041-T21a), against the real binary.
//!
//! The decision is taken in `main` before the cluster id and the data directory's node-id
//! stamp are written, from files only the binary sees at that moment, so it is booted
//! here: once per kind of data directory. A three-node cluster, where joiners take the
//! founder's answer, is in `cluster_proc.rs`.

mod common;
mod listen_wait;
mod proc_common;

use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use proc_common::{free_tcp_port, http_get};

const NODE_ID: &str = "defaults-node";

struct Broker(Child);

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Boot one node on a data directory (`with_dir`; `prepare` fills it first) or none, with
/// `env` set, and return the broker, its health address and the directory.
async fn boot(
    with_dir: bool,
    prepare: impl Fn(&Path),
    env: &[(&str, &str)],
    dir: Option<&tempfile::TempDir>,
) -> (Broker, SocketAddr, Option<tempfile::TempDir>) {
    let (child, (health, owned)) = listen_wait::spawn_listening(|| {
        let client: SocketAddr = format!("127.0.0.1:{}", free_tcp_port()).parse().unwrap();
        let health: SocketAddr = format!("127.0.0.1:{}", free_tcp_port()).parse().unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_mqttd"));
        for (k, _) in std::env::vars() {
            if k.starts_with("MQTTD_") {
                cmd.env_remove(k);
            }
        }
        cmd.env("MQTTD_NODE_ID", NODE_ID)
            .env("MQTTD_PLAINTEXT_BIND", client.to_string())
            .env("MQTTD_HEALTH_BIND", health.to_string())
            .env("MQTTD_ALLOW_ANONYMOUS", "1")
            .env("MQTTD_DURABLE_SESSIONS", "0")
            .stderr(Stdio::null());
        for (k, v) in env {
            cmd.env(k, v);
        }
        let mut owned = None;
        if with_dir {
            let path = if let Some(reused) = dir {
                reused.path().to_path_buf()
            } else {
                let fresh = tempfile::tempdir().expect("temp data dir");
                let path = fresh.path().to_path_buf();
                owned = Some(fresh);
                path
            };
            prepare(&path);
            cmd.env("MQTTD_DATA_DIR", &path);
        }
        (cmd, vec![client, health], (health, owned))
    })
    .await;
    (Broker(child), health, owned)
}

/// `/statusz`, once it answers.
async fn statusz(health: SocketAddr) -> serde_json::Value {
    for _ in 0..100 {
        if let Some(body) = http_get(health, "/statusz").await {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&body) {
                return v;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("/statusz never answered with JSON");
}

fn field<'a>(v: &'a serde_json::Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(serde_json::Value::as_str)
}

const UNTAGGED: &str = "0123456789abcdef0123456789abcdef";

/// An empty data directory founds a cluster on the 1.4 defaults and its id records it;
/// a restart over the same directory keeps both.
#[tokio::test]
async fn an_empty_data_directory_founds_a_1_4_cluster_and_keeps_it_across_a_restart() {
    let (broker, health, dir) = boot(true, |_| {}, &[], None).await;
    let dir = dir.expect("a fresh directory");
    let first = statusz(health).await;
    assert_eq!(field(&first, "limits_defaults"), Some("1.4"), "{first}");
    assert_eq!(
        field(&first, "limits_defaults_from"),
        Some("cluster"),
        "{first}"
    );
    assert_eq!(
        field(&first, "limits_defaults_cluster"),
        Some("1.4"),
        "{first}"
    );
    let id = field(&first, "cluster_id")
        .expect("a founder knows its id")
        .to_string();
    assert!(id.ends_with("-1.4"), "{id}");
    assert_eq!(
        std::fs::read_to_string(dir.path().join("cluster-id"))
            .unwrap()
            .trim(),
        id
    );
    drop(broker);

    // The directory now holds a node-id stamp and a store: a restart loads the id.
    let (_broker, health, _) = boot(true, |_| {}, &[], Some(&dir)).await;
    let again = statusz(health).await;
    assert_eq!(field(&again, "cluster_id"), Some(id.as_str()), "{again}");
    assert_eq!(field(&again, "limits_defaults"), Some("1.4"), "{again}");
}

/// A data directory from 1.3.0 holds an untagged id: it keeps the 1.3 defaults and its
/// id is not rewritten.
#[tokio::test]
async fn an_upgraded_data_directory_keeps_the_1_3_defaults_and_its_id() {
    let (_broker, health, dir) = boot(
        true,
        |d| std::fs::write(d.join("cluster-id"), format!("{UNTAGGED}\n")).unwrap(),
        &[],
        None,
    )
    .await;
    let v = statusz(health).await;
    assert_eq!(field(&v, "cluster_id"), Some(UNTAGGED), "{v}");
    assert_eq!(field(&v, "limits_defaults"), Some("1.3"), "{v}");
    assert_eq!(field(&v, "limits_defaults_from"), Some("cluster"), "{v}");
    assert_eq!(
        std::fs::read_to_string(dir.unwrap().path().join("cluster-id"))
            .unwrap()
            .trim(),
        UNTAGGED
    );
}

/// A data directory that holds install state but lost its id is an existing install: the
/// id it mints records 1.3.
#[tokio::test]
async fn a_stamped_data_directory_without_an_id_mints_a_1_3_id() {
    let (_broker, health, _dir) = boot(
        true,
        |d| std::fs::write(d.join("node-id"), NODE_ID).unwrap(),
        &[],
        None,
    )
    .await;
    let v = statusz(health).await;
    let id = field(&v, "cluster_id").expect("a founder mints");
    assert!(!id.contains('-'), "an untagged id: {id}");
    assert_eq!(field(&v, "limits_defaults"), Some("1.3"), "{v}");
}

/// No data directory records nothing, so an in-memory founder runs the 1.3 defaults,
/// unless `MQTTD_LIMITS_DEFAULTS` says otherwise, which its id then records.
#[tokio::test]
async fn without_a_data_directory_the_setting_decides_and_the_id_follows_it() {
    let (_broker, health, _) = boot(false, |_| {}, &[], None).await;
    let v = statusz(health).await;
    assert_eq!(field(&v, "limits_defaults"), Some("1.3"), "{v}");
    assert!(!field(&v, "cluster_id").unwrap().contains('-'), "{v}");

    let (_broker, health, _) = boot(false, |_| {}, &[("MQTTD_LIMITS_DEFAULTS", "1.4")], None).await;
    let v = statusz(health).await;
    assert_eq!(field(&v, "limits_defaults"), Some("1.4"), "{v}");
    assert_eq!(field(&v, "limits_defaults_from"), Some("setting"), "{v}");
    assert!(field(&v, "cluster_id").unwrap().ends_with("-1.4"), "{v}");
}

/// The setting wins over the id's column on this node and never rewrites the id.
#[tokio::test]
async fn the_setting_overrides_an_existing_id_without_rewriting_it() {
    let (_broker, health, _dir) = boot(
        true,
        |d| std::fs::write(d.join("cluster-id"), format!("{UNTAGGED}\n")).unwrap(),
        &[("MQTTD_LIMITS_DEFAULTS", "1.4")],
        None,
    )
    .await;
    let v = statusz(health).await;
    assert_eq!(field(&v, "limits_defaults"), Some("1.4"), "{v}");
    assert_eq!(field(&v, "limits_defaults_from"), Some("setting"), "{v}");
    assert_eq!(field(&v, "limits_defaults_cluster"), Some("1.3"), "{v}");
    assert_eq!(field(&v, "cluster_id"), Some(UNTAGGED), "{v}");
}
