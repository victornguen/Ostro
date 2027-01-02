//! Golden files: the journal a fixed script records, each fact as its kind and the encoder's bytes, one per line,
//! and the snapshot of the state it folds to, exactly as a standby writes it. Later binaries must write these same
//! bytes until a feature that changes them is enabled: that is what lets an older binary follow their journal and
//! read their snapshots, and what makes a roll-back safe before the feature is enabled.
//!
//! Do not regenerate the files to make a failure go away: a difference means this binary writes something an older
//! one may not read. Regenerate them only when the script itself changes, with encoders whose output is known to be
//! unchanged, and say so in the commit: `OSTRO_WRITE_GOLDEN=1 cargo test -p ostro-core --test golden`, which writes
//! them and fails, then once more without the variable. A script that grows should only append facts.
//! The nonces come from the leader's generator with a fixed seed, so it is pinned too.
//!
//! A second pair, `feature-*`, is written by a script that enables a feature: it pins the new content and the kind
//! that enables it. It is written the same way with `OSTRO_WRITE_GOLDEN=feature`, which never touches the first pair.
//! A third pair, `times-*`, does the same for the times in the state, with `OSTRO_WRITE_GOLDEN=times`, and a fourth,
//! `pause-*`, for the pause of a flow's schedule, with `OSTRO_WRITE_GOLDEN=pause`. A fifth, `secrets-*`, for a task
//! that declares secrets, with `OSTRO_WRITE_GOLDEN=secrets`.
#![allow(clippy::unwrap_used, clippy::panic)]

mod bench;

use std::path::PathBuf;

use bench::*;
use ostro_core::fact::{Data, Feature, KINDS, Ref, Value, decode, encode};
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

/// Flow `g`, in pool `q`: one task with a one-second lease, and an hour between retries.
fn short_lease_flow() -> ostro_core::ir::Flow {
    let q = json!({"lease_ms": SECOND,
                   "retry": {"max_attempts": 3, "delay_ms": HOUR, "backoff": 1.0, "max_delay_ms": HOUR}});
    flow(vec![task("q", q)], json!({"id": "g", "version": "g1", "pool": "q"}))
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
    trigger_in(bench, "f", key, params);
}

fn trigger_in(bench: &mut Bench, flow: &str, key: &str, params: serde_json::Value) {
    bench.send(Input::Trigger { flow: flow.into(), key: key.into(), params, existing: None, partition: None });
}

/// Accepts the current attempt of a task of the run with this key in flow `f`, which starts it.
fn accept(bench: &mut Bench, key: &str, task: u16) {
    let state = bench.leader.state();
    let entry = state.task(state.flows()["f"].keys[key], task).unwrap();
    let (agent, token) = (entry.agent.clone().unwrap(), entry.token.unwrap());
    bench.send(Input::Accepted { agent, token });
}

fn agent_in_q(bench: &mut Bench, agent: &str, capacity: u32) {
    bench.send(Input::AgentUp {
        agent: agent.into(),
        pool: "q".into(),
        capacity,
        build: Default::default(),
        attempts: vec![],
    });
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
    // `d` fails upstream. What the agent says of the cause is not recorded while the feature is off.
    bench.run("b", fail(false, true, "its agent restarted under it"));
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
    // `e` failed upstream, `c` is assigned. `later`: queued behind five. (The first three move on below.)
    trigger(&mut bench, "retrying", json!({}));
    bench.run("a", failed());
    trigger(&mut bench, "assigned", json!({}));
    trigger(&mut bench, "failing", json!({}));
    bench.run("a", fail(false, false, "ValueError: no reason is recorded while the feature is off"));
    trigger(&mut bench, "later", json!({}));

    // Added later, so that the snapshot also holds the counts of lost and suspected attempts; everything above
    // records the same facts as before. No accept deadline may pass in the wait below: `retrying`'s `a` is assigned
    // again and starts, and `assigned`'s `a` and `failing`'s `c` start.
    bench.wait_until(bench.now + SECOND);
    accept(&mut bench, "retrying", 0);
    accept(&mut bench, "assigned", 0);
    accept(&mut bench, "failing", 2);
    bench.send(Input::PutFlow(short_lease_flow()));
    agent_in_q(&mut bench, "z", 10);
    // `lost`: its first attempt is lost with its agent, the second is abandoned in the wait, the third is assigned.
    trigger_in(&mut bench, "g", "lost", json!({"day": "2026-01-01", "rows": [1, 2]}));
    bench.start("q");
    bench.send(Input::AgentGone { agent: "z".into() });
    agent_in_q(&mut bench, "z2", 10);
    // `retry`: waits an hour for its retry.
    trigger_in(&mut bench, "g", "retry", json!({}));
    bench.run("q", failed());
    // `suspected`: its agent goes silent and the lease runs out; no agent of `q` is left to take it again.
    trigger_in(&mut bench, "g", "suspected", json!({}));
    bench.start("q");
    bench.send(Input::AgentCut { agent: "z2".into() });
    bench.wait_until(bench.now + SECOND + LEASE_MARGIN_MS);
    // Room for one: the longest waiting, `lost`, is assigned; `suspected` stays suspected.
    agent_in_q(&mut bench, "z3", 1);
    bench
}

/// The pairs of the scripts that enable a feature, and the kinds that only such a script records: each pair holds its
/// own.
const GATED: [(&str, &[&str]); 4] = [
    ("feature-", &["feature_enabled"]),
    ("times-", &["feature_enabled"]),
    ("pause-", &["feature_enabled", "schedule_paused"]),
    ("secrets-", &["feature_enabled"]),
];

/// Flow `h`: one task with three attempts and a second between them.
fn retrying_flow() -> ostro_core::ir::Flow {
    let a = json!({"retry": {"max_attempts": 3, "delay_ms": SECOND, "backoff": 1.0, "max_delay_ms": SECOND}});
    flow(vec![task("a", a)], json!({"id": "h", "version": "h1"}))
}

/// A failure before the feature in the old form, then the feature, then failures in the new form: a reason, and an
/// infrastructure failure that the agent reported, which spends the platform's budget whatever `retry` says. Ends
/// with a task waiting for its retry with a reason, so that the snapshot holds the new state.
fn feature_script() -> Bench {
    let mut bench = Bench::new();
    bench.send(Input::PutFlow(retrying_flow()));
    bench.agent("w", 10);
    // `before`: fails once before the feature and once after, then succeeds.
    trigger_in(&mut bench, "h", "before", json!({}));
    bench.run("a", fail(true, true, "its agent restarted under it"));
    bench.send(Input::EnableFeature { name: Feature::FailureCause.name().into() });
    bench.wait_until(bench.now + SECOND);
    bench.run("a", fail(true, false, "ValueError: \"é\"\n"));
    bench.wait_until(bench.now + SECOND);
    bench.run("a", ok());
    // `after`: its agent reports an infrastructure failure, then the agent is lost; no agent is left to retry it.
    trigger_in(&mut bench, "h", "after", json!({}));
    bench.run("a", fail(false, true, "the agent cannot record it: no space left on device"));
    bench.start("a");
    bench.send(Input::AgentGone { agent: "w".into() });
    bench
}

/// `attempt-times` alone, enabled while an attempt runs. Time moves between the steps of an attempt, and the runs
/// left are in the states that hold different times: a second attempt that runs, one being killed in a cancelled run, one
/// that waits for its retry, and one that is assigned.
fn times_script() -> Bench {
    let mut bench = Bench::new();
    let later = |bench: &mut Bench| bench.wait_until(bench.now + 100);
    let end = |bench: &mut Bench, outcome: Outcome| {
        let (agent, token) = bench.token("a");
        bench.send(Input::Result { agent, token, outcome });
    };
    bench.send(Input::PutFlow(retrying_flow()));
    bench.agent("w", 10);
    trigger_in(&mut bench, "h", "running", json!({}));
    bench.start("a");
    later(&mut bench);
    bench.send(Input::EnableFeature { name: Feature::AttemptTimes.name().into() });
    later(&mut bench);
    end(&mut bench, failed());
    bench.wait_until(bench.now + SECOND);
    later(&mut bench);
    bench.start("a");
    trigger_in(&mut bench, "h", "cancelling", json!({}));
    later(&mut bench);
    let (_, token) = bench.start("a");
    later(&mut bench);
    bench.send(Input::Cancel { run: token.run });
    trigger_in(&mut bench, "h", "retrying", json!({}));
    later(&mut bench);
    bench.start("a");
    later(&mut bench);
    end(&mut bench, failed());
    trigger_in(&mut bench, "h", "assigned", json!({}));
    bench
}

/// `schedule-pause` alone. Flow `s` is paused over a due time and resumed, and its next run comes on time; it is left
/// with a new version that was published during a second pause. Flow `r` is left resumed, so that the snapshot holds
/// one of each.
fn pause_script() -> Bench {
    let mut bench = Bench::new();
    let set = |bench: &mut Bench, flow: &str, paused: bool| {
        bench.send(Input::SetPaused { flow: flow.into(), paused });
    };
    bench.send(Input::PutFlow(scheduled_flow()));
    bench.send(Input::EnableFeature { name: Feature::SchedulePause.name().into() });
    set(&mut bench, "s", true);
    bench.wait_until(T0 + HOUR + MINUTE);
    set(&mut bench, "s", false);
    bench.wait_until(T0 + 2 * HOUR);
    set(&mut bench, "s", true);
    let ir = scheduled_flow().ir().clone();
    for (id, version) in [("s", "s2"), ("r", "r1")] {
        let ir = ostro_core::ir::Ir { id: id.into(), version: version.into(), ..ir.clone() };
        bench.send(Input::PutFlow(ostro_core::ir::Flow::new(ir).unwrap()));
    }
    set(&mut bench, "r", true);
    bench.wait_until(T0 + 3 * HOUR + MINUTE);
    set(&mut bench, "r", false);
    bench
}

/// `secrets` alone: a flow with a task that declares two and one that declares none.
fn secrets_script() -> Bench {
    let mut bench = Bench::new();
    bench.send(Input::EnableFeature { name: Feature::Secrets.name().into() });
    let tasks = vec![task("a", json!({"secrets": ["crm", "mail-2"]})), task("b", json!({"after": ["a"]}))];
    bench.send(Input::PutFlow(flow(tasks, json!({"id": "h", "version": "h1"}))));
    trigger_in(&mut bench, "h", "waits", json!({}));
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

fn compare_journal(name: &str, actual: &str) {
    let golden = std::fs::read_to_string(fixture(name)).unwrap();
    for (number, (want, got)) in golden.lines().zip(actual.lines()).enumerate() {
        let kind = parse_line(got).0;
        assert!(want == got, "fact {} ({kind}) is not the golden one\ngolden: {want}\nnow:    {got}", number + 1);
    }
    let (want, got) = (golden.lines().count(), actual.lines().count());
    assert_eq!(want, got, "the golden journal has {want} facts, the script now records {got}");
    assert!(golden == actual, "the journals differ outside the facts");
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

/// The script's journal and snapshot against the pair `{prefix}journal.jsonl` and `{prefix}snapshot.json`, which
/// `OSTRO_WRITE_GOLDEN={write}` writes instead.
fn check_pair(bench: &Bench, prefix: &str, write: &str) {
    let snapshot = serde_json::to_vec(&bench.replica).unwrap();
    assert_eq!(snapshot, serde_json::to_vec(bench.leader.state()).unwrap(), "the leader and the replica differ");
    let journal = journal(bench);
    let (journal_name, snapshot_name) = (format!("{prefix}journal.jsonl"), format!("{prefix}snapshot.json"));
    // Only this value, and a run that writes fails: it compared nothing, and must never pass for a check.
    if std::env::var_os("OSTRO_WRITE_GOLDEN").is_some_and(|value| value == write) {
        std::fs::write(fixture(&journal_name), journal).unwrap();
        std::fs::write(fixture(&snapshot_name), &snapshot).unwrap();
        panic!("wrote the golden files: run the tests again without OSTRO_WRITE_GOLDEN");
    }
    compare_journal(&journal_name, &journal);
    compare_snapshot(&std::fs::read(fixture(&snapshot_name)).unwrap(), &snapshot);
}

/// Folds the pair's journal, compares the state with its snapshot, and returns the kinds the journal holds.
fn fold_pair(prefix: &str) -> Vec<String> {
    let journal = std::fs::read_to_string(fixture(&format!("{prefix}journal.jsonl"))).unwrap();
    let golden = std::fs::read(fixture(&format!("{prefix}snapshot.json"))).unwrap();
    let mut state = State::default();
    let mut kinds = Vec::new();
    for (number, line) in journal.lines().enumerate() {
        let (kind, body) = parse_line(line);
        let fact = decode(kind, body.as_bytes()).unwrap_or_else(|error| panic!("fact {}: {error}", number + 1));
        state.fold(&fact).unwrap_or_else(|error| panic!("fact {}: {error}", number + 1));
        kinds.push(kind.to_owned());
    }
    kinds.sort_unstable();
    kinds.dedup();
    compare_snapshot(&golden, &serde_json::to_vec(&state).unwrap());
    let read: State = serde_json::from_slice(&golden).unwrap();
    assert!(read == state, "the golden snapshot reads back as another state");
    kinds
}

/// With no feature enabled, a binary writes what the binaries before every feature write, whatever its agents say.
#[test]
fn the_script_records_the_golden_journal_and_snapshot() {
    check_pair(&script(), "", "1");
}

#[test]
fn the_feature_script_records_the_feature_journal_and_snapshot() {
    check_pair(&feature_script(), "feature-", "feature");
}

#[test]
fn the_times_script_records_the_times_journal_and_snapshot() {
    check_pair(&times_script(), "times-", "times");
}

#[test]
fn the_pause_script_records_the_pause_journal_and_snapshot() {
    check_pair(&pause_script(), "pause-", "pause");
}

#[test]
fn the_secrets_script_records_the_secrets_journal_and_snapshot() {
    check_pair(&secrets_script(), "secrets-", "secrets");
}

#[test]
fn folding_the_golden_journal_gives_the_golden_snapshot() {
    let ungated: Vec<&str> =
        KINDS.into_iter().filter(|kind| !GATED.iter().any(|(_, gated)| gated.contains(kind))).collect();
    let mut ungated = ungated.into_iter().map(str::to_owned).collect::<Vec<_>>();
    ungated.sort_unstable();
    assert_eq!(fold_pair(""), ungated, "the golden journal must hold every kind of fact but the gated ones");
    for (prefix, gated) in GATED {
        let with_feature = fold_pair(prefix);
        for kind in gated {
            assert!(with_feature.iter().any(|known| known == kind), "the {prefix} journal lacks {kind}");
        }
    }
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

/// A newer binary may know a feature this one does not. Its snapshot then names that feature, and this binary must
/// not load it and write as if the feature were off.
#[test]
fn a_snapshot_with_an_unknown_feature_is_refused() {
    let golden: serde_json::Value =
        serde_json::from_slice(&std::fs::read(fixture("feature-snapshot.json")).unwrap()).unwrap();
    assert!(serde_json::from_value::<State>(golden.clone()).is_ok(), "the feature snapshot itself cannot be read");
    assert_eq!(golden["features"], json!(["failure-cause"]));
    let mut newer = golden;
    newer["features"] = json!(["failure-cause", "from-a-newer-binary"]);
    let read = serde_json::from_value::<State>(newer);
    assert!(read.is_err_and(|error| error.to_string().contains("from-a-newer-binary")), "an unknown feature was read");
}
