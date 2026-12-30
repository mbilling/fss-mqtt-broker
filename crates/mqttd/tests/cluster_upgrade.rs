//! The **two-binary rolling upgrade** over real spawned processes
//! ([ADR 0044](../../docs/adr/0044-release-readiness-assurance.md) P3;
//! closes the [ADR 0043](../../docs/adr/0043-elastic-cluster-resize.md)
//! recorded gap; builds the machinery [ADR 0039](../../docs/adr/0039-versioning-and-upgrade-policy.md)
//! T3's CI skew test rides once two releases exist).
//!
//! A cluster of BASELINE-version nodes serves acked durable load while every
//! node is rolled to HEAD **one node at a time** — the operator's motion:
//! `SIGTERM` (the ADR 0019 graceful stop), swap the binary, restart over the
//! SAME data dir, wait for `/readyz` re-admission, next node. Then the same
//! motion **back down** (HEAD → baseline): ADR 0058 clause 2 promises the roll
//! in both directions, and the reopen-across-versions is what fires the
//! ADR 0038 schema gates for real. Acked publishes flow through every phase
//! of both rolls — mixed-binary windows included — and every ack anywhere in
//! the story is a hard obligation at the end.
//!
//! The BASELINE is a **pinned ref** (`BASELINE_REF`) — since the 1.0 freeze,
//! the previous release's commit, advancing only with each release cut along
//! ADR 0039's skew policy (previous minor; gateway minor across majors). An
//! incompatible reshape of wire or schema FAILS this test, and post-freeze the
//! repair is a migration or a new negotiated frame — never moving the baseline
//! past the break. The baseline binary is built from a git worktree of that
//! ref into a cached target dir (the nightly tier's path: its checkout keeps
//! the full history for this), or supplied prebuilt via `MQTTD_BASELINE_BIN`.
//!
//! `#[ignore]` in the per-PR profile: building a second binary costs minutes.
//! The nightly tier (0044-P4) runs it with `--ignored`.

mod common;
mod proc_common;

use std::path::PathBuf;
use std::time::Duration;

use proc_common::{
    build_topology, establish_subscribers, oracle_acked_facts, proc_over, retain_acked,
    retained_other_than, wait_all_ready,
};

/// The pinned baseline: the **`v1.3.0` release commit** — the previous release,
/// as ADR 0039's skew policy demands from 1.0 on (0058-T3/T5). The roll this
/// test proves is exactly the one an operator performs: previous release ↔ this
/// tree, both directions, under acked load. From here the ref advances only
/// with each release cut (RELEASING.md): the previous minor within a major, the
/// previous major's gateway minor across a boundary — never bumped to absorb a
/// reshape, because the reshape-in-place motion closed at the freeze.
/// Previous baselines: the `v1.2.0` release commit (`0b87f056…`), before it
/// the `v1.1.0` release commit (`d0368fb9…`), before it
/// the `v1.0.7` release commit (`38497aba…`), before it
/// `v1.0.6` (`ea50bbb7…`), `v1.0.5` (`bf0bc1f9…`), `v1.0.4` (`81658d62…`),
/// `v1.0.3` (`e93bdc7b…`), `v1.0.2` (`ab735581…`), `v1.0.1` (`aa4739e1…`),
/// `v1.0.0` (`101554fc…` — the freeze tag itself), and before that `v0.9.1`
/// (`0f7042c2…`), which proved the roll INTO the 1.0 line before the freeze.
/// Pre-1.0 history (kept as the process scar it is): the baseline was a
/// hand-bumped commit pin — last `c6b84f23…` (the issue #227/#232 retained-expiry
/// reshape, which landed WITHOUT its bump and broke the next oracle run), before
/// that `e39b6e13…` (the issue #92 SWIM generation reshape).
const BASELINE_REF: &str = "5c16308a353b04c90a2bea4724c24d9b458ff02f";

/// The baseline `mqttd` binary: `MQTTD_BASELINE_BIN` if set (a prebuilt one;
/// nothing in CI sets it), else built from [`BASELINE_REF`] via a git worktree
/// into a per-ref cached target dir (so repeat runs pay nothing).
///
/// Serialized: two tests in this binary need the baseline, and the test
/// harness runs them on parallel threads — unguarded, both raced into
/// `git worktree add` and each corrupted the other's checkout.
fn baseline_binary() -> PathBuf {
    static BASELINE_BUILD: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _serialized = BASELINE_BUILD.lock().unwrap();
    if let Ok(p) = std::env::var("MQTTD_BASELINE_BIN") {
        return PathBuf::from(p);
    }
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("workspace root")
        .to_path_buf();
    let short = &BASELINE_REF[..12];
    let target = repo_root.join("target").join(format!("baseline-{short}"));
    let bin = target.join("debug").join("mqttd");
    if bin.exists() {
        return bin;
    }
    let worktree = target.join("src");
    let run = |args: &[&str], cwd: &std::path::Path| {
        let out = std::process::Command::new(args[0])
            .args(&args[1..])
            .current_dir(cwd)
            .output()
            .unwrap_or_else(|e| panic!("spawn {args:?}: {e}"));
        assert!(
            out.status.success(),
            "{args:?} failed:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    if !worktree.exists() {
        run(
            &[
                "git",
                "worktree",
                "add",
                "--detach",
                worktree.to_str().unwrap(),
                BASELINE_REF,
            ],
            &repo_root,
        );
    }
    // Build the baseline as it was: its own sources and lockfile, its own
    // target dir (never contaminating the primary build cache).
    let out = std::process::Command::new("cargo")
        .args(["build", "-p", "mqttd", "--bin", "mqttd"])
        .env("CARGO_TARGET_DIR", &target)
        .current_dir(&worktree)
        .output()
        .expect("spawn cargo build for baseline");
    assert!(
        out.status.success(),
        "baseline build failed:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(bin.exists(), "baseline build produced no binary");
    bin
}

/// One node's roll (ADR 0044 P3): graceful stop (SIGTERM, the operator's
/// motion), swap the binary, restart over the SAME data dir, wait for
/// re-admission. Acked load flows before and after each swap — the
/// mixed-binary window is exactly where upgrade bugs live.
async fn roll(proc: &mut proc_common::Proc, i: usize, to: &std::path::Path, label: &str) {
    proc.publish_step().await;
    let rolled_at = std::time::Instant::now();
    proc.nodes[i].terminate().await;
    let stop_secs = rolled_at.elapsed().as_secs_f64();
    // The roll's client cost, measured (issue #248): only the subscribers whose
    // connection went THROUGH the rolled node lose it; everyone else's live
    // connection is untouched by the roll.
    let mut dropped = 0usize;
    for sub in &mut proc.subs {
        if sub.conn.is_some() && sub.via_node == i {
            sub.conn = None;
            dropped += 1;
        }
    }
    let kept = proc.subs.iter().filter(|s| s.conn.is_some()).count();
    proc.nodes[i].binary = to.to_path_buf();
    // Rejoin via the whole topology (the restarted-founder rule).
    proc.nodes[i].swim_seeds = proc
        .nodes
        .iter()
        .enumerate()
        .filter(|(j, _)| *j != i)
        .map(|(_, n)| n.swim_bind.clone())
        .collect::<Vec<_>>()
        .join(",");
    proc.nodes[i].spawn();
    let id = proc.nodes[i].id.clone();
    proc.note(format!("ROLLED {id} to {label}"));
    proc.publish_step().await;
    if !proc.wait_node_serving(i, Duration::from_secs(30)).await && proc.nodes[i].died() {
        proc.nodes[i].spawn(); // lost the port-rebind race: once more
    }
    assert!(
        proc.wait_node_serving(i, Duration::from_mins(1)).await,
        "rolled node {id} never re-admitted ({label})"
    );
    // The per-roll numbers OPERATIONS.md cites (issue #248): graceful-stop
    // time, stop-to-readmission time, and how many subscribers lost their
    // connection (vs how many rode through untouched).
    eprintln!(
        "roll_cost({label}): {id}: stop={stop_secs:.1}s, \
         stop-to-readmission={:.1}s, subscribers dropped={dropped}, \
         untouched live connections={kept}",
        rolled_at.elapsed().as_secs_f64(),
    );
}

/// The rolling upgrade and rollback (ADR 0044 P3): baseline cluster → HEAD one
/// node at a time under acked load, then HEAD → baseline the same way. Every
/// phase's acks are hard obligations; the oracle runs after both rolls.
// One linear story — baseline bring-up, roll up, roll down, oracle — like the
// other schedules; splitting it would scatter the acked facts from the checks.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "builds a second binary (minutes); run explicitly or in the nightly tier (0044-P4)"]
async fn a_rolling_upgrade_and_rollback_lose_no_acked_fact() {
    let seed = 3939;
    let baseline = baseline_binary();
    let head = PathBuf::from(env!("CARGO_BIN_EXE_mqttd"));

    let disk = tempfile::tempdir().expect("tempdir");
    let mut nodes = build_topology(seed, disk.path()).await;
    for n in &mut nodes {
        n.binary.clone_from(&baseline);
        n.spawn();
    }
    wait_all_ready(&mut nodes, seed).await;
    let mut proc = proc_over(seed, nodes);
    establish_subscribers(&mut proc, 2).await;

    // Roll UP: baseline → HEAD, one node at a time.
    for i in 0..3 {
        roll(&mut proc, i, &head, "HEAD").await;
    }
    proc.quiesce().await;
    proc.note("upgrade roll complete: every node on HEAD".into());

    // Roll BACK: HEAD → baseline, one node at a time (ADR 0058 clause 2: the
    // roll holds in BOTH directions; the baseline binary must reopen dirs HEAD
    // wrote — the ADR 0038 schema gates fire here if a reshape forgot the
    // baseline bump).
    for i in 0..3 {
        roll(&mut proc, i, &baseline, "baseline").await;
    }
    proc.quiesce().await;
    proc.note("rollback roll complete: every node on baseline".into());

    // The oracle: every ack from every phase — baseline-only, mixed windows,
    // HEAD-only, and back — replays to the resumed subscribers.
    oracle_acked_facts(&mut proc).await;
    let count = |needle: &str| proc.trace.iter().filter(|l| l.contains(needle)).count();
    eprintln!(
        "cluster_upgrade: seed {seed}: 6 rolls (3 up, 3 back), {} publishes ({} owed)",
        count("publish #"),
        count("ACKED (obligation)"),
    );
    for node in &mut proc.nodes {
        node.kill().await;
    }
}

/// Clear every topic, let the clears go, and retain `value` on them again.
async fn clear_let_go_and_retain(proc: &mut proc_common::Proc, topics: &[String], value: &str) {
    clear(proc, topics).await;
    let_go_and_retain(proc, topics, value).await;
}

async fn clear(proc: &mut proc_common::Proc, topics: &[String]) {
    proc.quiesce().await;
    for topic in topics {
        retain_acked(proc.nodes[0].client_addr, topic, b"").await;
    }
}

/// Wait until each node has let go of the clears, as it does while one node is on the
/// baseline, and retain `value` on the topics: where a topic's offsets go on from then is
/// what the two releases differ in.
async fn let_go_and_retain(proc: &mut proc_common::Proc, topics: &[String], value: &str) {
    proc.quiesce().await;
    let via = proc.nodes[2].client_addr;
    // SETTLE(roll-clears-counted): the gauge is refreshed once a second. Read at once it can
    // still say that no clear is held, from before they were made.
    tokio::time::sleep(Duration::from_secs(3)).await;
    // A clear is held for one digest round of 30 s at the least; four rounds and the
    // removal itself are ample.
    let deadline = std::time::Instant::now() + Duration::from_mins(3);
    loop {
        let mut held = Vec::new();
        for node in &proc.nodes {
            held.push(node.metric("mqttd_retained_tombstones").await);
        }
        if held.iter().all(|n| *n == Some(0)) {
            break;
        }
        if std::time::Instant::now() >= deadline {
            proc.fail(&format!("{value}: clears still held: {held:?}"));
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    for topic in topics {
        retain_acked(via, topic, value.as_bytes()).await;
    }
    serves(proc, topics, value).await;
    proc.note(format!("{value}: cleared, let go of and retained again"));
}

/// Every node gives a new subscriber `value` on every topic, within two digest rounds.
async fn serves(proc: &mut proc_common::Proc, topics: &[String], value: &str) {
    let deadline = std::time::Instant::now() + Duration::from_mins(1);
    loop {
        let other = retained_other_than(&proc.nodes, topics, Some(value.as_bytes())).await;
        if other.is_empty() {
            return;
        }
        if std::time::Instant::now() >= deadline {
            proc.fail(&format!("not {value}: {}", other.join("; ")));
        }
    }
}

/// Cleared topics across the roll, both ways. This tree remembers per group how far the
/// offsets of the topics it let go of had got (the `f/` keys of ADR 0037 §4); 1.3.0 does
/// not know those keys and starts such a topic at offset 1. Wherever a topic's owner is in
/// a mixed cluster, a value retained after the clear reaches every node, and each release
/// opens and serves what the other has written.
///
/// Not in it: a floor that this tree wrote and 1.3.0 then reads. A floor is written only
/// when a clear is let go of for good, which needs every node on this tree and more
/// clears than a node keeps, or clears from the last minute before the last 1.3.0 node
/// was rolled. No phase here does that. That 1.3.0 leaves such keys alone rests on
/// reading its code: it lists and serves only keys under `m/`, `q/` and `r/`.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "builds a second binary (minutes); run explicitly or in the nightly tier (0044-P4)"]
async fn cleared_topics_can_be_retained_again_at_every_stage_of_a_roll() {
    let seed = 3737;
    let baseline = baseline_binary();
    let head = PathBuf::from(env!("CARGO_BIN_EXE_mqttd"));
    // Enough of them that each node owns some.
    let topics: Vec<String> = (0..12).map(|n| format!("rolled/{n}")).collect();

    let disk = tempfile::tempdir().expect("tempdir");
    let mut nodes = build_topology(seed, disk.path()).await;
    for n in &mut nodes {
        n.binary.clone_from(&baseline);
        n.spawn();
    }
    wait_all_ready(&mut nodes, seed).await;
    let mut proc = proc_over(seed, nodes);
    establish_subscribers(&mut proc, 1).await;

    for topic in &topics {
        retain_acked(proc.nodes[0].client_addr, topic, b"first").await;
    }
    clear_let_go_and_retain(&mut proc, &topics, "all on the baseline").await;
    roll(&mut proc, 0, &head, "HEAD").await;
    clear_let_go_and_retain(&mut proc, &topics, "one on HEAD").await;
    roll(&mut proc, 1, &head, "HEAD").await;
    clear_let_go_and_retain(&mut proc, &topics, "two on HEAD").await;
    roll(&mut proc, 2, &head, "HEAD").await;
    proc.quiesce().await;
    serves(&mut proc, &topics, "two on HEAD").await;

    // With every node on HEAD the clears stay, until one goes back to the baseline.
    // SETTLE(roll-last-handshake): each node knows the last one by its old release until
    // their first handshake, and a clear made before that is not kept. The gauge of links is
    // refreshed once a second and can still show the link from before the restart.
    tokio::time::sleep(Duration::from_secs(3)).await;
    clear(&mut proc, &topics).await;
    // SETTLE(roll-clears-kept): that nobody lets go of the clears is an absence. Two digest
    // rounds are longer than a clear is held where it is not kept.
    tokio::time::sleep(Duration::from_mins(1)).await;
    for node in &proc.nodes {
        let clears = node.metric("mqttd_retained_tombstones").await;
        assert_eq!(clears, Some(topics.len() as u64), "{} keeps them", node.id);
    }
    roll(&mut proc, 0, &baseline, "baseline").await;
    let_go_and_retain(&mut proc, &topics, "one back on the baseline").await;
    // And clears that this node, on the baseline now, has seen made.
    clear_let_go_and_retain(&mut proc, &topics, "with one on the baseline").await;
    roll(&mut proc, 1, &baseline, "baseline").await;
    roll(&mut proc, 2, &baseline, "baseline").await;
    proc.quiesce().await;
    serves(&mut proc, &topics, "with one on the baseline").await;
    clear_let_go_and_retain(&mut proc, &topics, "all back on the baseline").await;
    for node in &mut proc.nodes {
        node.kill().await;
    }
}

/// The config half of the 0039-T3 skew story (ADR 0058 §E residual): an operator
/// rolls a node BACK, and the rolled-back binary reads the config the newer
/// release rendered — containing a key it has never heard of. Under the default
/// posture that boot refuses loudly, naming the key; under the documented hatch
/// (`MQTTD_CONFIG_UNKNOWN_KEYS=warn`, issue #230) it validates and serves. Run
/// against the REAL previous release ([`BASELINE_REF`]) via `--check-config`, so
/// the smoke needs no ports and no cluster — just the released binary's parser
/// meeting the future's file.
#[test]
#[ignore = "builds a second binary from BASELINE_REF; the nightly tier runs it (0044-P4)"]
fn a_rolled_back_binary_reads_a_newer_config_under_warn() {
    let baseline = baseline_binary();
    let path = std::env::temp_dir().join(format!("skew-config-{}.toml", std::process::id()));
    // A config a NEWER minor would render: everything the baseline knows, plus a
    // key it does not. Unknown-KEY tolerance is the promise; a changed value
    // *type* is deliberately outside it (ADR 0058 §E names that residual).
    std::fs::write(
        &path,
        "[node]\nid = \"skew-smoke\"\n[durable]\nenabled = false\nknob_from_the_future = true\n",
    )
    .unwrap();

    let run = |warn: bool| {
        let mut c = std::process::Command::new(&baseline);
        for (k, _) in std::env::vars() {
            if k.starts_with("MQTTD_") {
                c.env_remove(k);
            }
        }
        if warn {
            c.env("MQTTD_CONFIG_UNKNOWN_KEYS", "warn");
        }
        c.arg("--check-config")
            .arg("--config")
            .arg(&path)
            .output()
            .unwrap()
    };

    let refused = run(false);
    assert_eq!(
        refused.status.code(),
        Some(1),
        "the previous release must refuse an unknown key by default; stderr={}",
        String::from_utf8_lossy(&refused.stderr)
    );
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("knob_from_the_future"),
        "the refusal must name the key; stderr={}",
        String::from_utf8_lossy(&refused.stderr)
    );

    let warned = run(true);
    assert!(
        warned.status.success(),
        "under warn the previous release must validate the newer config; stderr={}",
        String::from_utf8_lossy(&warned.stderr)
    );
    let _ = std::fs::remove_file(&path);
}
