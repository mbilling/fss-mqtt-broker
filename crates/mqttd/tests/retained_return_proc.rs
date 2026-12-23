//! A node that was away while a topic was cleared, on spawned processes (ADR 0037 §4):
//! `SIGKILL`, real data directories, a real return. The node still holds the old value in
//! its cache and in its copy of the log; whatever it offers when it comes back, the old
//! value must not win.
//!
//! The nodes run with the shipped timings, so one case takes two to three minutes: the
//! dead node has to leave the lease group before a clear is let go of, and then a whole
//! anti-entropy period has to pass. The nightly tier runs them with `--ignored`; the
//! rules themselves are checked in seconds by the hub tests (`hub/tests/retained_*.rs`)
//! and over a three-node log (`cluster_store/tests/retire.rs`).

mod common;
mod proc_common;

use proc_common::{
    build_topology, proc_over, retain_acked, retained_other_than, wait_all_ready, Proc,
};
use std::time::{Duration, Instant};

/// Enough topics that each of the three nodes owns some.
const TOPICS: usize = 12;
/// The node that goes away.
const AWAY: usize = 2;
/// `RETAINED_ANTIENTROPY_EVERY` sweep ticks of a second: a digest round, and how long a
/// clear is held at the least.
const ROUND: Duration = Duration::from_secs(30);

fn topics() -> Vec<String> {
    (0..TOPICS).map(|n| format!("return/{n}")).collect()
}

async fn retain_all(proc: &Proc, via: usize, payload: &[u8]) {
    for topic in topics() {
        retain_acked(proc.nodes[via].client_addr, &topic, payload).await;
    }
}

/// Every node gives new subscribers `expected`, and still does after another digest round.
async fn settles_on(proc: &mut Proc, expected: Option<&[u8]>, what: &str) {
    let deadline = Instant::now() + ROUND * 3;
    loop {
        let other = retained_other_than(&proc.nodes, &topics(), expected).await;
        if other.is_empty() {
            break;
        }
        if Instant::now() >= deadline {
            proc.fail(&format!("{what}: {}", other.join("; ")));
        }
    }
    // SETTLE(retained-return-second-round): that the old value does not come back later is
    // an absence. One whole digest round between the nodes is when it would.
    tokio::time::sleep(ROUND + Duration::from_secs(5)).await;
    let other = retained_other_than(&proc.nodes, &topics(), expected).await;
    if !other.is_empty() {
        proc.fail(&format!("{what}, a round later: {}", other.join("; ")));
    }
}

async fn start(seed: u64, root: &std::path::Path) -> Proc {
    let mut nodes = build_topology(seed, root).await;
    for node in &mut nodes {
        node.spawn();
    }
    wait_all_ready(&mut nodes, seed).await;
    proc_over(seed, nodes)
}

/// Retain a value on every topic, kill [`AWAY`], clear every topic, and wait until the
/// nodes that stayed have let go of the clears they let go of.
async fn clear_while_one_is_away(proc: &mut Proc) {
    for old in [b"old-1".as_slice(), b"old-2", b"old-3"] {
        retain_all(proc, 0, old).await;
    }
    settles_on(proc, Some(b"old-3"), "every node holds the value").await;
    proc.nodes[AWAY].kill().await;
    proc.alive[AWAY] = false;
    proc.note("killed".into());
    proc.quiesce().await;
    retain_all(proc, 0, b"").await;
    proc.note("cleared".into());
    // SETTLE(retained-return-away): the time away is the input. It has to outlast the dead
    // node's place in the lease group and then one round, after which nothing more happens
    // to a clear that is kept, so there is no state to await.
    tokio::time::sleep(ROUND * 3).await;
}

/// The topic was retained anew while the node was away. Every node is then restarted in
/// turn, so that what is served comes from the log and not from what a process remembers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "waits out the shipped timings (minutes); the nightly tier runs it"]
async fn a_value_retained_after_the_clear_outlives_the_return_of_an_absent_node() {
    let disk = tempfile::tempdir().expect("tempdir");
    let mut proc = start(3701, disk.path()).await;
    clear_while_one_is_away(&mut proc).await;
    retain_all(&proc, 0, b"new").await;
    proc.restart_step().await;
    proc.quiesce().await;
    settles_on(&mut proc, Some(b"new"), "the newer value stays").await;
    for i in 0..proc.nodes.len() {
        proc.nodes[i].kill().await;
        proc.alive[i] = false;
        proc.restart_step().await;
        proc.quiesce().await;
    }
    settles_on(&mut proc, Some(b"new"), "and after a restart of each node").await;
    // And the topics are not stuck: a clear still goes through everywhere.
    retain_all(&proc, 1, b"").await;
    settles_on(&mut proc, None, "a second clear takes").await;
}
