//! A node that was away while a topic was cleared, on spawned processes (ADR 0037 §4):
//! real data directories, a real return. The node still holds the old value in its cache
//! and in its copy of the log, and when it was only frozen also the value's commit token.
//! Whatever it offers when it comes back, the old value must not win.
//!
//! The nodes run with the shipped timings, so a case takes minutes: the absent node has to
//! leave the lease group, and then whole anti-entropy periods have to pass. The nightly
//! tier runs them with `--ignored`; the rules themselves are checked in seconds by the hub
//! tests (`hub/tests/retained_*.rs`) and over a three-node log
//! (`cluster_store/tests/retire.rs`).

mod common;
mod proc_common;

use proc_common::{
    build_topology, clear_many, proc_over, retain_acked, retained_other_than, wait_all_ready, Proc,
};
use std::time::{Duration, Instant};

/// Enough topics of a kind that each of the three nodes owns some.
const TOPICS: usize = 12;
/// The node that goes away.
const AWAY: usize = 2;
/// `RETAINED_ANTIENTROPY_EVERY` sweep ticks of a second: a digest round, and how long a
/// clear is held at the least.
const ROUND: Duration = Duration::from_secs(30);
/// `RETAINED_CLEARS_KEPT`, the clears a node keeps.
const KEPT: usize = 4096;

/// The topics that are cleared and stay so.
fn cleared() -> Vec<String> {
    (0..TOPICS).map(|n| format!("cleared/{n}")).collect()
}

/// The topics that are cleared and then retained anew.
fn anew() -> Vec<String> {
    (0..TOPICS).map(|n| format!("anew/{n}")).collect()
}

async fn retain_all(proc: &Proc, via: usize, topics: &[String], payload: &[u8]) {
    for topic in topics {
        retain_acked(proc.nodes[via].client_addr, topic, payload).await;
    }
}

/// What new subscribers are given on every node of each set of topics.
type Expected<'a> = &'a [(Vec<String>, Option<&'a [u8]>)];

async fn unexpected(proc: &Proc, expected: Expected<'_>) -> Vec<String> {
    let mut other = Vec::new();
    for (topics, value) in expected {
        other.extend(retained_other_than(&proc.nodes, topics, *value).await);
    }
    other
}

/// Every node gives new subscribers what is expected, and still does after another digest
/// round.
async fn settles_on(proc: &mut Proc, expected: Expected<'_>, what: &str) {
    let deadline = Instant::now() + ROUND * 3;
    loop {
        let other = unexpected(proc, expected).await;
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
    let other = unexpected(proc, expected).await;
    if !other.is_empty() {
        proc.fail(&format!("{what}, a round later: {}", other.join("; ")));
    }
}

/// How the node is away.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Absence {
    /// `SIGKILL`: it comes back with what is on its disk.
    Killed,
    /// `SIGSTOP`: it comes back as it was, commit tokens included, like a node that was cut
    /// off from the others.
    Frozen,
}

fn signal(proc: &Proc, name: &str) {
    let pid = proc.nodes[AWAY].pid().expect("the node runs").to_string();
    let sent = std::process::Command::new("kill")
        .args([name, &pid])
        .status();
    assert!(sent.is_ok_and(|s| s.success()), "kill {name} {pid} failed");
}

/// Start three nodes, retain a value on every topic, take [`AWAY`] away, clear every topic,
/// and wait until the nodes that stayed have let go of the clears they would let go of.
async fn cleared_while_one_is_away(seed: u64, root: &std::path::Path, how: Absence) -> Proc {
    let mut nodes = build_topology(seed, root).await;
    for node in &mut nodes {
        node.spawn();
    }
    wait_all_ready(&mut nodes, seed).await;
    let mut proc = proc_over(seed, nodes);

    let all = [cleared(), anew()].concat();
    for old in [b"old-1".as_slice(), b"old-2", b"old-3"] {
        retain_all(&proc, 0, &all, old).await;
    }
    let held = [(all.clone(), Some(b"old-3".as_slice()))];
    settles_on(&mut proc, &held, "every node holds the value").await;
    match how {
        Absence::Killed => proc.nodes[AWAY].kill().await,
        Absence::Frozen => signal(&proc, "-STOP"),
    }
    proc.alive[AWAY] = false;
    proc.note("away".into());
    proc.quiesce().await;
    retain_all(&proc, 0, &all, b"").await;
    proc.note("cleared".into());
    // SETTLE(retained-return-away): the time away is the input. It has to outlast the
    // absent node's place in the lease group and then one round, after which nothing more
    // happens to a clear that is kept, so there is no state to await.
    tokio::time::sleep(ROUND * 3).await;
    proc
}

/// Kill and restart the nodes that are there, one after the other, so that what is served
/// comes from the log and not from what a process remembers.
async fn restart_each(proc: &mut Proc) {
    for i in proc.alive_nodes() {
        proc.nodes[i].kill().await;
        proc.alive[i] = false;
        proc.restart_step().await;
        proc.quiesce().await;
    }
}

/// The cleared topics stay cleared, and the ones retained anew keep the newer value: when
/// the node is back, and after every node has restarted. And nothing is stuck: a second
/// clear goes through everywhere.
async fn the_old_values_stay_gone(proc: &mut Proc) {
    let expected = [(cleared(), None), (anew(), Some(b"new".as_slice()))];
    settles_on(proc, &expected, "the node is back").await;
    restart_each(proc).await;
    settles_on(proc, &expected, "every node has restarted").await;
    retain_all(proc, 1, &anew(), b"").await;
    let none = [([cleared(), anew()].concat(), None)];
    settles_on(proc, &none, "a second clear").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "waits out the shipped timings (minutes); the nightly tier runs it"]
async fn a_killed_node_does_not_bring_a_cleared_value_back() {
    let disk = tempfile::tempdir().expect("tempdir");
    let mut proc = cleared_while_one_is_away(3701, disk.path(), Absence::Killed).await;
    retain_all(&proc, 0, &anew(), b"new").await;
    proc.restart_step().await;
    proc.quiesce().await;
    the_old_values_stay_gone(&mut proc).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "waits out the shipped timings (minutes); the nightly tier runs it"]
async fn a_frozen_node_does_not_bring_a_cleared_value_back() {
    let disk = tempfile::tempdir().expect("tempdir");
    let mut proc = cleared_while_one_is_away(3702, disk.path(), Absence::Frozen).await;
    retain_all(&proc, 0, &anew(), b"new").await;
    signal(&proc, "-CONT");
    proc.alive[AWAY] = true;
    proc.note("thawed".into());
    proc.quiesce().await;
    the_old_values_stay_gone(&mut proc).await;
}

/// The nodes that saw the clears have all restarted when the node returns, so what they
/// know of them is what the log says.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "waits out the shipped timings (minutes); the nightly tier runs it"]
async fn a_cleared_value_stays_gone_when_the_others_restarted_first() {
    let disk = tempfile::tempdir().expect("tempdir");
    let mut proc = cleared_while_one_is_away(3703, disk.path(), Absence::Killed).await;
    retain_all(&proc, 0, &anew(), b"new").await;
    restart_each(&mut proc).await;
    proc.restart_step().await;
    proc.quiesce().await;
    the_old_values_stay_gone(&mut proc).await;
}

/// More topics are cleared while the node is away than clears are kept, and the nodes let
/// go of the oldest. A topic that is retained anew after that is safe all the same: its
/// offsets do not start over. One that is not can come back, which is the limit of what is
/// kept, so the test does not look at those.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "waits out the shipped timings (minutes); the nightly tier runs it"]
async fn a_value_retained_after_its_clear_was_let_go_of_outlives_the_return() {
    let disk = tempfile::tempdir().expect("tempdir");
    let mut proc = cleared_while_one_is_away(3704, disk.path(), Absence::Killed).await;
    let started = Instant::now();
    let crowd: Vec<String> = (0..KEPT + 200).map(|n| format!("crowd/{n}")).collect();
    clear_many(proc.nodes[0].client_addr, &crowd).await;
    eprintln!("{} clears in {:?}", crowd.len(), started.elapsed());
    let deadline = Instant::now() + ROUND * 6;
    loop {
        // SETTLE(retained-return-let-go): paces the scrapes below. The first also has to
        // come after the last clears have reached the other node, which takes milliseconds.
        tokio::time::sleep(Duration::from_secs(5)).await;
        let mut held = Vec::new();
        for i in proc.alive_nodes() {
            held.push(proc.nodes[i].metric("mqttd_retained_tombstones").await);
        }
        if held.iter().all(|n| *n == Some(KEPT as u64)) {
            break;
        }
        if Instant::now() >= deadline {
            proc.fail(&format!("not down to the clears that are kept: {held:?}"));
        }
    }
    retain_all(&proc, 0, &anew(), b"new").await;
    proc.restart_step().await;
    proc.quiesce().await;
    let expected = [(anew(), Some(b"new".as_slice()))];
    settles_on(&mut proc, &expected, "the node is back").await;
    restart_each(&mut proc).await;
    settles_on(&mut proc, &expected, "every node has restarted").await;
    retain_all(&proc, 1, &anew(), b"").await;
    settles_on(&mut proc, &[(anew(), None)], "a second clear").await;
}
