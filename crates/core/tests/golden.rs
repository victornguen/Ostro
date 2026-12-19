//! Golden files: the journal a fixed script records, each fact as its kind and the encoder's bytes, one per line,
//! and the snapshot of the state it folds to, exactly as a standby writes it. Later binaries must write these same
//! bytes until a feature that changes them is enabled: that is what lets an older binary follow their journal and
//! read their snapshots, and what makes a roll-back safe before the feature is enabled.
//!
//! Do not regenerate the files to make a failure go away: a difference means this binary writes something an older
//! one may not read. Regenerate them only when the script itself changes, with encoders whose output is known to be
//! unchanged, and say so in the commit: `OSTRO_WRITE_GOLDEN=1 cargo test -p ostro-core --test golden`, then once
//! more without the variable (the other tests read the files while they are written).
#![allow(clippy::unwrap_used, clippy::panic)]

mod bench;

use std::path::PathBuf;

use bench::*;
use ostro_core::fact::{Data, KINDS, Ref, Value, decode, encode};
use ostro_core::leader::{Input, LEASE_MARGIN_MS, Outcome};
use ostro_core::schedule::Schedule;
use ostro_core::state::State;
use serde_json::json;

const LEASE: i64 = 5 * MINUTE;

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/golden").join(name)
}

/// Flow `f`: `a` writes by reference and may retry; `b` and `e` share limit `x`; `c` runs only if `a` failed; `d`
/// follows `b`.
fn main_flow(version: &str) -> ostro_core::ir::Flow {
    let x = json!({"limits": [{"name": "x", "weight": 1}]});
    let a = json!({"retry": {"max_attempts": 2, "delay_ms": 1000, "backoff": 1.0, "max_delay_ms": 1000},
                   "outputs": [{"name": "return", "type": {"type": "integer"}, "inline": false}]});
    let tasks = vec![
        task("a", a),
        task("b", merge(json!({"after": ["a"]}), &x)),
        task("c", json!({"after": ["a"], "rule": "any_failed"})),
        task("d", json!({"after": ["b"]})),
        task("e", merge(json!({"after": ["a"]}), &x)),
    ];
    flow(tasks, json!({"version": version, "max_active_runs": 5}))
}

/// Flow `s`: one task, hourly from `T0`.
fn scheduled_flow() -> ostro_core::ir::Flow {
    let schedule = Schedule::Every { ms: HOUR, anchor: T0, interval: false };
    flow(vec![task("t", json!({}))], json!({"id": "s", "version": "s1", "schedule": schedule}))
}

fn by_ref() -> Outcome {
    let stored = Ref {
        uri: "s3://bucket/n/f/a/return".into(),
        version_id: "v1".into(),
        checksum: "sha256:00".into(),
        size: 2,
        schema: json!({"type": "integer"}),
    };
    Outcome::Success { outputs: vec![Data { name: "return".into(), value: Value::Ref(stored) }] }
}

fn trigger(bench: &mut Bench, key: &str, params: serde_json::Value) {
    bench.send(Input::Trigger { flow: "f".into(), key: key.into(), params, existing: None });
}

/// Records every fact kind, and ends with unfinished runs whose tasks are in most of the states a task can rest in,
/// so that the snapshot holds every part of the state. Time and nonces are fixed by the bench.
fn script() -> Bench {
    let mut bench = Bench::new();
    bench.limit("x", 1);
    bench.send(Input::PutFlow(main_flow("f1")));
    bench.send(Input::PutFlow(scheduled_flow()));
    bench.agent("w", 10);

    // Run `one` fails, after every way an attempt can end.
    trigger(&mut bench, "one", json!({"z": 1, "a": 0.1 + 0.2, "m": "é\n"}));
    let (agent, token) = bench.token("a");
    bench.send(Input::AskStart { agent, token }); // never accepted: abandoned
    bench.run("a", failed()); // fails, with a retry
    bench.wait_until(bench.now + SECOND);
    bench.start("a");
    bench.send(Input::AgentGone { agent: "w".into() }); // lost with its agent
    bench.agent("x", 10);
    bench.start("a");
    bench.wait_until(bench.now + LEASE + LEASE_MARGIN_MS); // silent: suspected
    bench.run("a", by_ref()); // `c` is not taken
    bench.run("b", Outcome::Failure { retry: false }); // `d` fails upstream
    bench.run("e", ok());

    // Run `two` is cancelled while `a` runs.
    trigger(&mut bench, "two", json!({}));
    let (agent, token) = bench.start("a");
    bench.send(Input::Cancel { run: token.run });
    bench.send(Input::Result { agent, token, outcome: ok() });

    // The schedule creates a run, which succeeds, and the flow is deactivated.
    bench.wait_until(T0 + HOUR);
    bench.run("t", ok());
    bench.send(Input::Deactivate { flow: "s".into() });

    // Left unfinished. `open`: `a` succeeded, `b` runs holding `x`, `c` not taken, `d` pending, `e` ready behind `x`.
    trigger(&mut bench, "open", json!({}));
    bench.run("a", by_ref());
    bench.start("b");
    // `cancelling`: `a` is being killed.
    trigger(&mut bench, "cancelling", json!({}));
    let (_, token) = bench.start("a");
    bench.send(Input::Cancel { run: token.run });
    // A second version; the runs above stay on the first.
    bench.send(Input::PutFlow(main_flow("f2")));
    // `retrying`: `a` waits for its retry. `assigned`: `a` is not accepted yet. `failing`: `a` failed, `b`, `d` and
    // `e` failed upstream, `c` is assigned. `later`: queued behind five.
    trigger(&mut bench, "retrying", json!({}));
    bench.run("a", failed());
    trigger(&mut bench, "assigned", json!({}));
    trigger(&mut bench, "failing", json!({}));
    bench.run("a", Outcome::Failure { retry: false });
    trigger(&mut bench, "later", json!({}));
    bench
}

/// One line per fact: its kind and the encoder's exact bytes, which are JSON without a line break.
fn journal(bench: &Bench) -> String {
    let mut text = String::new();
    for fact in &bench.journal {
        let (kind, body) = encode(fact).unwrap();
        text.push_str(&format!("{{\"kind\":\"{kind}\",\"body\":{}}}\n", String::from_utf8(body).unwrap()));
    }
    text
}

fn parse_line(line: &str) -> (&str, &str) {
    let parsed = line.strip_prefix("{\"kind\":\"").and_then(|rest| rest.strip_suffix('}'));
    let parsed = parsed.and_then(|rest| rest.split_once("\",\"body\":"));
    parsed.unwrap_or_else(|| panic!("not a journal line: {line}"))
}

fn write_or_compare_journal(actual: &str) {
    if std::env::var_os("OSTRO_WRITE_GOLDEN").is_some() {
        return std::fs::write(fixture("journal.jsonl"), actual).unwrap();
    }
    let golden = std::fs::read_to_string(fixture("journal.jsonl")).unwrap();
    for (number, (want, got)) in golden.lines().zip(actual.lines()).enumerate() {
        let kind = parse_line(got).0;
        assert!(want == got, "fact {} ({kind}) is not the golden one\ngolden: {want}\nnow:    {got}", number + 1);
    }
    let (want, got) = (golden.lines().count(), actual.lines().count());
    assert_eq!(want, got, "the golden journal has {want} facts, the script now records {got}");
    assert!(golden == actual, "the journals differ outside the facts");
}

fn write_or_compare_snapshot(actual: &[u8]) {
    if std::env::var_os("OSTRO_WRITE_GOLDEN").is_some() {
        return std::fs::write(fixture("snapshot.json"), actual).unwrap();
    }
    compare_snapshot(&std::fs::read(fixture("snapshot.json")).unwrap(), actual);
}

fn compare_snapshot(golden: &[u8], actual: &[u8]) {
    if golden == actual {
        return;
    }
    let at = golden.iter().zip(actual).take_while(|(want, got)| want == got).count();
    let around =
        |bytes: &[u8]| String::from_utf8_lossy(&bytes[at.saturating_sub(80)..bytes.len().min(at + 80)]).to_string();
    let (golden, actual) = (around(golden), around(actual));
    panic!("the snapshot differs from the golden one at byte {at}\ngolden: …{golden}…\nnow:    …{actual}…");
}

#[test]
fn the_script_records_the_golden_journal_and_snapshot() {
    let bench = script();
    let snapshot = serde_json::to_vec(&bench.replica).unwrap();
    assert_eq!(snapshot, serde_json::to_vec(bench.leader.state()).unwrap(), "the leader and the replica differ");
    write_or_compare_journal(&journal(&bench));
    write_or_compare_snapshot(&snapshot);
}

#[test]
fn folding_the_golden_journal_gives_the_golden_snapshot() {
    let journal = std::fs::read_to_string(fixture("journal.jsonl")).unwrap();
    let golden = std::fs::read(fixture("snapshot.json")).unwrap();
    let mut state = State::default();
    let mut kinds = Vec::new();
    for (number, line) in journal.lines().enumerate() {
        let (kind, body) = parse_line(line);
        let fact = decode(kind, body.as_bytes()).unwrap_or_else(|error| panic!("fact {}: {error}", number + 1));
        state.fold(&fact).unwrap_or_else(|error| panic!("fact {}: {error}", number + 1));
        kinds.push(kind);
    }
    kinds.sort_unstable();
    kinds.dedup();
    let mut every = KINDS.to_vec();
    every.sort_unstable();
    assert_eq!(kinds, every, "the golden journal must hold every kind of fact");
    compare_snapshot(&golden, &serde_json::to_vec(&state).unwrap());
    let read: State = serde_json::from_slice(&golden).unwrap();
    assert!(read == state, "the golden snapshot reads back as another state");
}

/// A snapshot written by a newer binary may hold what this one does not know. Loading it would drop that, and the
/// node would fold on from a state the journal never had.
#[test]
fn a_snapshot_with_an_unknown_field_at_any_level_is_refused() {
    let golden: serde_json::Value = serde_json::from_slice(&std::fs::read(fixture("snapshot.json")).unwrap()).unwrap();
    let runs = golden["runs"].as_object().unwrap();
    let open = runs.iter().find(|(_, run)| run["key"] == "open").map(|(id, _)| id).unwrap();
    let levels = [
        String::new(),
        "/limits/x".into(),
        "/flows/f".into(),
        "/flows/f/versions/f1".into(),
        "/flows/f/versions/f1/tasks/0".into(),
        "/flows/f/versions/f1/tasks/0/retry".into(),
        "/flows/f/versions/f1/tasks/0/outputs/0".into(),
        "/flows/f/versions/f1/tasks/1/limits/0".into(),
        "/flows/s/versions/s1/schedule".into(),
        format!("/runs/{open}"),
        format!("/runs/{open}/tasks/0"),
        format!("/runs/{open}/tasks/0/token"),
        format!("/runs/{open}/tasks/0/outputs/0"),
        format!("/runs/{open}/tasks/0/outputs/0/value"),
        format!("/runs/{open}/tasks/0/outputs/0/value/ref"),
    ];
    let read = serde_json::from_slice::<State>(&serde_json::to_vec(&golden).unwrap());
    assert!(read.is_ok(), "the golden snapshot itself cannot be read: {read:?}");
    for level in levels {
        let mut snapshot = golden.clone();
        let object = snapshot.pointer_mut(&level).and_then(serde_json::Value::as_object_mut);
        let object = object.unwrap_or_else(|| panic!("the golden snapshot has no object at `{level}`"));
        object.insert("from_a_newer_binary".into(), json!(true));
        let read = serde_json::from_slice::<State>(&serde_json::to_vec(&snapshot).unwrap());
        assert!(read.is_err(), "a snapshot with an unknown field at `{level}` was read");
    }
}
