//! The core that records facts: `decide` on the leader, `fold` everywhere else. Every test runs through the
//! bench, which checks after each decision that a replica folding the committed facts equals the leader, that
//! code starts only after `Running` is recorded, and that no assignment exceeds a limit.

mod bench;

use bench::ops::{apply, drain, ops, prelude, shapes};
use bench::*;
use ostro_core::fact::Token;
use ostro_core::fact::{Cause, CodecError, Fact, Feature, RunEnd, SkipReason, Trigger, Value, decode, encode};
use ostro_core::ir::{Flow, Ir, IrError};
use ostro_core::leader::{
    ACCEPT_MS, Build, Effect, INLINE_MAX, Input, LEASE_MARGIN_MS, Outcome, PARAMS_ROOM, Phase, Refusal, Reply,
    SCHEMA_MAX, is_scheduled_key, scheduled_key,
};
use ostro_core::schedule::{Planned, Schedule};
use ostro_core::state::{State, TaskState};
use proptest::prelude::*;
use serde_json::json;

const LEASE: i64 = 5 * MINUTE;

fn chain() -> Flow {
    let b = task(
        "b",
        json!({"inputs": [{"name": "rows", "from": {"output": {"task": "a", "name": "return"}}},
                                        {"name": "day", "from": {"param": "day"}}]}),
    );
    flow(vec![task("a", json!({})), b], json!({}))
}

fn one(extra: serde_json::Value) -> Flow {
    flow(vec![task("a", extra)], json!({}))
}

#[test]
fn a_flow_runs_to_success_and_passes_outputs_on() {
    let mut bench = Bench::with(chain());
    let input = Input::Trigger {
        flow: "f".into(),
        key: "k".into(),
        params: json!({"day": "d"}),
        existing: None,
        partition: None,
    };
    let Reply::Run(run) = bench.send(input).reply else { panic!() };
    assert_eq!(bench.facts(), ["run_created", "run_started", "task_ready", "task_assigned"]);
    bench.run("a", ok());
    let Effect::Assign { work, .. } = &bench.out.effects[1] else { panic!("{:?}", bench.out.effects) };
    let inputs: Vec<_> = work.inputs.iter().map(|data| (data.name.as_str(), data.value.clone())).collect();
    assert_eq!(inputs, [("rows", Value::Inline(json!(1))), ("day", Value::Inline(json!("d")))]);
    assert_eq!(work.idempotency_key, "f/k/1/b");
    bench.run("b", ok());
    assert_eq!(bench.end(run), Some(RunEnd::Succeeded));
    assert!(bench.leader.state().runs().is_empty(), "a finished run leaves the state");
}

#[test]
fn a_trigger_without_a_partition_records_the_bytes_it_always_did() {
    let mut bench = Bench::with(one(json!({})));
    let Reply::Run(run) = bench.send(trigger_with("k", json!({"day": "d"}))).reply else { panic!() };
    assert_eq!(work_of(&bench, run).unwrap().partition, None, "nor is its task told of one");
    let stored: Vec<_> = bench.out.facts.iter().map(|fact| encode(fact).unwrap()).collect();
    let stored: Vec<_> = stored.iter().map(|(kind, bytes)| (*kind, std::str::from_utf8(bytes).unwrap())).collect();
    let expected = [
        (
            "run_created",
            r#"{"kind":"run_created","at":1767225600000,"run":4294967297,"flow":"f","version":"1","key":"k","partition":null,"generation":1,"params":{"day":"d"},"trigger":"manual"}"#,
        ),
        ("run_started", r#"{"kind":"run_started","at":1767225600000,"run":4294967297}"#),
        ("task_ready", r#"{"kind":"task_ready","at":1767225600000,"run":4294967297,"task":0}"#),
        (
            "task_assigned",
            r#"{"kind":"task_assigned","at":1767225600000,"token":{"run":4294967297,"task":0,"attempt":1,"nonce":10451216379200822465},"agent":"w"}"#,
        ),
    ];
    assert_eq!(stored, expected);
}

/// A run started by hand, with a partition.
fn for_partition(key: &str, partition: &str, existing: Option<i64>) -> Input {
    let partition = Some(partition.into());
    Input::Trigger { flow: "f".into(), key: key.into(), params: json!({}), existing, partition }
}

/// What the latest assignment of run `run` in the latest output tells the agent.
fn work_of(bench: &Bench, run: i64) -> Option<ostro_core::leader::Work> {
    bench.out.effects.iter().rev().find_map(|effect| match effect {
        Effect::Assign { token, work, .. } if token.run == run => Some((**work).clone()),
        _ => None,
    })
}

#[test]
fn a_manual_run_keeps_the_partition_it_was_given() {
    let hourly = Schedule::Every { ms: HOUR, anchor: T0, interval: false };
    let retried = json!({"retry": {"max_attempts": 2, "delay_ms": 1000, "backoff": 1.0, "max_delay_ms": 1000}});
    let mut bench = Bench::with(flow(vec![task("a", retried)], json!({"schedule": hourly})));
    let (due, at) = ("2026-01-01T03:00:00Z", T0 + 3 * HOUR);
    assert_eq!(hourly.due(due).map(scheduled_key), Ok(due.to_owned()), "what a caller resolves and passes on");
    // The key stays the caller's, and the schedule's keys stay the schedule's.
    assert_eq!(bench.send(for_partition(due, due, None)).reply, Reply::Refused(Refusal::ReservedKey));
    assert!(bench.out.facts.is_empty());

    let Reply::Run(manual) = bench.send(for_partition("by-hand", due, None)).reply else { panic!() };
    let Fact::RunCreated { key, partition, trigger, .. } = &bench.out.facts[0] else { panic!("{:?}", bench.facts()) };
    assert_eq!((key.as_str(), partition.as_deref(), *trigger), ("by-hand", Some(due), Trigger::Manual));
    let first = work_of(&bench, manual).unwrap();
    assert_eq!(first.partition.as_deref(), Some(due));

    // Another leader, which read the run from a snapshot, gives it to the next attempt.
    bench.run("a", failed());
    bench.snapshot();
    bench.take_over_from_snapshot();
    bench.wait_until(bench.now + SECOND);
    bench.agent("w", 10);
    let second = work_of(&bench, manual).unwrap();
    assert_eq!((second.partition.as_deref(), second.attempt), (Some(due), 2));

    // The schedule's own run of that due time is another run: same partition, another key to deduplicate by.
    bench.wait_until(at);
    let scheduled = bench.leader.state().flows()["f"].keys[due];
    assert_ne!(scheduled, manual);
    let theirs = work_of(&bench, scheduled).unwrap();
    assert_eq!(theirs.partition, first.partition);
    assert_eq!((&*first.idempotency_key, &*second.idempotency_key), ("f/by-hand/1/a", "f/by-hand/1/a"));
    assert_eq!(theirs.idempotency_key, "f/2026-01-01T03:00:00Z/1/a");
}

#[test]
fn a_retry_names_the_image_of_its_runs_version() {
    let retried = json!({"retry": {"max_attempts": 2, "delay_ms": 1000, "backoff": 1.0, "max_delay_ms": 1000}});
    let version =
        |id: &str, image: &str| flow(vec![task("a", retried.clone())], json!({"version": id, "image": image}));
    let named = |bench: &Bench, run| {
        let work = work_of(bench, run).unwrap();
        (work.version, work.image, work.attempt)
    };
    let mut bench = Bench::with(version("1", "code:sha256:one"));
    bench.agent_with("w", 10, Build { features: ["code".to_owned()].into(), ..Build::default() });
    let old = bench.trigger("old");
    assert_eq!(named(&bench, old), ("1".into(), "code:sha256:one".into(), 1));
    bench.run("a", failed());

    bench.send(Input::PutFlow(version("2", "local")));
    bench.wait_until(bench.now + SECOND);
    assert_eq!(named(&bench, old), ("1".into(), "code:sha256:one".into(), 2));
    let new = bench.trigger("new");
    assert_eq!(named(&bench, new), ("2".into(), "local".into(), 1));
}

#[test]
fn a_repeated_trigger_finds_its_run_whatever_partition_it_names() {
    let mut bench = Bench::with(one(json!({})));
    let Reply::Run(run) = bench.send(for_partition("k", "p1", None)).reply else { panic!() };
    for again in [for_partition("k", "p2", None), trigger_with("k", json!({}))] {
        assert_eq!(bench.send(again).reply, Reply::Run(run));
        assert!(bench.out.facts.is_empty());
    }
    assert_eq!(bench.leader.state().runs()[&run].partition.as_deref(), Some("p1"), "the first call's stands");
    assert_eq!(bench.send(for_partition("old", "p2", Some(77))).reply, Reply::Run(77), "the store knew the key");
    assert!(bench.out.facts.is_empty());
}

#[test]
fn the_core_passes_a_partitions_text_on_unread() {
    let mut bench = Bench::with(one(json!({})));
    // An empty text is not the absence of one: a task can tell them apart.
    for (key, text) in [("empty", ""), ("other", "not a time")] {
        let Reply::Run(run) = bench.send(for_partition(key, text, None)).reply else { panic!("{key}") };
        assert_eq!(work_of(&bench, run).unwrap().partition.as_deref(), Some(text));
    }
}

/// `due` against the leader itself: the runs a schedule creates on time, over the days the clocks change.
#[test]
fn what_a_date_or_a_time_names_is_what_the_schedule_creates() {
    // New York, 2026: 02:00 to 03:00 does not exist on March 8, and 01:00 to 02:00 comes twice on November 1.
    for (expression, day, runs, first) in [
        ("30 2 * * *", "2026-03-08", 1, "2026-03-08T07:30:00Z"), // moved to 03:30
        ("30 1 * * *", "2026-11-01", 1, "2026-11-01T06:30:00Z"), // the second 01:30
        ("*/15 2 * * *", "2026-03-08", 1, "2026-03-08T07:00:00Z"), // all four moved, and only the first is reached
        ("0 * * * *", "2026-03-08", 23, "2026-03-08T05:00:00Z"),
        ("0 * * * *", "2026-11-01", 25, "2026-11-01T04:00:00Z"),
    ] {
        let schedule = Schedule::Cron { expression: expression.into(), tz: "America/New_York".into(), interval: false };
        let date: jiff::civil::Date = day.parse().unwrap();
        let mut bench = Bench::new();
        bench.now = date.yesterday().unwrap().at(12, 0, 0, 0).in_tz("UTC").unwrap().timestamp().as_millisecond();
        bench.send(Input::PutFlow(flow(vec![task("a", json!({}))], json!({"schedule": schedule}))));
        bench.wait_until(bench.now + 3 * 24 * HOUR);
        let zone = jiff::tz::TimeZone::get("America/New_York").unwrap();
        let mut created: Vec<String> = Vec::new();
        for run in bench.leader.state().runs().values() {
            let at: jiff::Timestamp = run.partition.as_deref().unwrap().parse().unwrap();
            assert_eq!(schedule.due(&run.key), Ok(at.as_millisecond()), "{expression}: a run's own time is due");
            if zone.to_datetime(at).date() == date {
                created.push(run.key.clone());
            }
        }
        assert_eq!((created.len(), created[0].as_str()), (runs, first), "{expression} on {day}");
        match schedule.due(day) {
            Ok(at) => assert_eq!(vec![scheduled_key(at)], created, "{expression} on {day}"),
            Err(why) => {
                let several =
                    format!("{runs} runs are due on {day} in America/New_York: name one, such as {}", created[0]);
                assert_eq!(why, several);
                assert!(runs > 1, "{why}");
            }
        }
    }
}

/// A flow whose `day` must be given, and whose `n` and `label` have defaults: `label`'s is null.
fn declared(extra: serde_json::Value) -> Flow {
    let params = json!({"day": {"type": {"kind": "date"}}, "n": {"type": {"kind": "int"}, "default": 1000},
                        "label": {"type": {"kind": "str"}, "default": null}});
    flow(vec![task("a", json!({}))], merge(json!({"params": params}), &extra))
}

fn trigger_with(key: &str, params: serde_json::Value) -> Input {
    Input::Trigger { flow: "f".into(), key: key.into(), params, existing: None, partition: None }
}

#[test]
fn a_run_gets_the_defaults_of_the_parameters_it_was_not_given() {
    let mut bench = Bench::with(declared(json!({})));
    // `other` is not declared: it passes through as it always did.
    let Reply::Run(run) = bench.send(trigger_with("k", json!({"day": "d", "other": 7}))).reply else { panic!() };
    let all = json!({"day": "d", "other": 7, "n": 1000, "label": null});
    let created = bench.out.facts.iter().find_map(|fact| match fact {
        Fact::RunCreated { params, .. } => Some(params.clone()),
        _ => None,
    });
    assert_eq!(created, Some(all.clone()), "the journal records what the run got");
    assert_eq!(bench.leader.state().runs()[&run].params, all);
}

#[test]
fn a_parameter_that_was_given_keeps_its_value_even_null() {
    let mut bench = Bench::with(declared(json!({})));
    let given = json!({"day": "d", "n": null, "label": "x"});
    let Reply::Run(run) = bench.send(trigger_with("k", given.clone())).reply else { panic!() };
    assert_eq!(bench.leader.state().runs()[&run].params, given);
}

#[test]
fn a_trigger_without_a_parameter_that_has_no_default_is_refused() {
    let mut bench = Bench::with(declared(json!({})));
    let refused = Reply::Refused(Refusal::MissingParams(vec!["day".into()]));
    assert_eq!(bench.send(trigger_with("k", json!({"n": 2}))).reply, refused);
    assert!(bench.out.facts.is_empty(), "a refused trigger records nothing");
    assert!(!bench.leader.knows_key("f", "k"));
    // Only a run that would be created is checked: a repeated trigger still finds its run, whether the leader
    // remembers the key or the store found it.
    let Reply::Run(run) = bench.send(trigger_with("k", json!({"day": "d"}))).reply else { panic!() };
    assert_eq!(bench.send(trigger_with("k", json!({}))).reply, Reply::Run(run));
    let old =
        Input::Trigger { flow: "f".into(), key: "old".into(), params: json!({}), existing: Some(77), partition: None };
    assert_eq!(bench.send(old).reply, Reply::Run(77));
    // Null is a value: a parameter may be declared to take it, and only the runner knows the types.
    assert!(matches!(bench.send(trigger_with("null", json!({"day": null}))).reply, Reply::Run(_)));
}

#[test]
fn a_scheduled_run_gets_the_defaults_and_is_created_whatever_is_missing() {
    let hourly = json!({"schedule": Schedule::Every { ms: HOUR, anchor: T0, interval: false }});
    let mut bench = Bench::with(declared(hourly));
    bench.wait_until(T0 + HOUR);
    let run = bench.leader.state().flows()["f"].keys["2026-01-01T01:00:00Z"];
    // The compiler refuses a scheduled flow with a parameter that has no default. A flow made otherwise still gets
    // its runs, and a task that reads `day` gets null for it, as before.
    assert_eq!(bench.leader.state().runs()[&run].params, json!({"n": 1000, "label": null}));
}

#[test]
fn a_late_schedule_creates_runs_with_large_defaults_over_several_decisions() {
    // Forty runs are due at once, each with 200 kB of defaults: 8 MB, where one decision is one journal batch.
    let params = json!({"blob": {"type": {"kind": "str"}, "default": "x".repeat(200_000)}});
    let extra = json!({"params": params, "max_active_runs": 1, "catch_up": {"all": {"window_ms": HOUR}},
                       "schedule": Schedule::Every { ms: MINUTE, anchor: T0, interval: false }});
    let mut bench = Bench::with(flow(vec![task("a", json!({}))], extra));
    bench.now = T0 + 40 * MINUTE;
    bench.take_over_from_snapshot();
    let (mut created, mut decisions) = (0, 0);
    while bench.leader.next_wakeup().is_some_and(|at| at <= bench.now) {
        let facts = &bench.send(Input::Tick).facts;
        let bytes: usize = facts.iter().map(|fact| encode(fact).unwrap().1.len()).sum();
        let runs = facts.iter().filter(|fact| matches!(fact, Fact::RunCreated { .. })).count();
        assert!(bytes <= PARAMS_ROOM + 201_000 + 16 * 1024, "one decision recorded {bytes} bytes in {runs} runs");
        created += runs;
        decisions += 1;
        assert!(decisions <= 40, "the schedule does not get on");
    }
    assert_eq!(created, 40, "every due run is created, a few at a time");
    assert!(decisions > 1);
}

#[test]
fn a_parameter_schema_the_core_cannot_read_declares_nothing() {
    // The last is a JSON Schema: neither `properties` nor `additionalProperties`, an object with a `type`, is a
    // parameter of that name.
    let schema = json!({"type": "object", "properties": {"day": {"type": "string"}}, "required": ["day"],
                        "additionalProperties": {"type": "string"}});
    for params in [json!([1, 2]), json!("text"), json!({"day": 3, "n": [{"default": 1}], "m": {"default": 1}}), schema]
    {
        let mut bench = Bench::with(flow(vec![task("a", json!({}))], json!({"params": params})));
        let Reply::Run(run) = bench.send(trigger_with("k", json!({"x": 1}))).reply else { panic!("{params}") };
        assert_eq!(bench.leader.state().runs()[&run].params, json!({"x": 1}), "{params}");
    }
}

#[test]
fn floats_in_params_and_outputs_survive_the_journal_and_snapshots() {
    let mut bench = Bench::with(chain());
    let params = json!({"day": 0.1 + 0.2, "tiny": 2.291712365432881e-9, "x": 985.6906946328695});
    let input =
        Input::Trigger { flow: "f".into(), key: "k".into(), params: params.clone(), existing: None, partition: None };
    bench.send(input);
    let value = Value::Inline(json!([0.1 + 0.2, 2.291712365432881e-9]));
    let output = ostro_core::fact::Data { name: "return".into(), value: value.clone() };
    bench.run("a", Outcome::Success { outputs: vec![output] });
    bench.take_over_from_snapshot();
    bench.agent("w", 10);
    let Effect::Assign { work, .. } = &bench.out.effects[0] else { panic!("{:?}", bench.out.effects) };
    assert_eq!(work.inputs[0].value, value, "exactly the value the upstream returned");
    assert_eq!(work.params, params);
}

#[test]
fn inv4_folding_the_journal_gives_the_leaders_state() {
    proptest!(ProptestConfig::with_cases(256), |(shapes in shapes(), ops in ops(false))| {
        let mut bench = Bench::new();
        prelude(&mut bench, &shapes);
        for op in &ops {
            apply(&mut bench, &shapes, op);
        }
        bench.take_over_by_fold();
        drain(&mut bench);
    });
}

#[test]
fn inv5_code_starts_only_after_running_is_recorded() {
    let mut bench = Bench::with(one(json!({})));
    bench.trigger("k");
    let (agent, token) = bench.token("a");
    bench.send(Input::AskStart { agent: agent.clone(), token });
    assert_eq!(bench.out.effects[0], Effect::Abandon { agent: agent.clone(), token }, "not running yet");
    assert!(!bench.facts().contains(&"task_running"));
    assert!(!bench.out.effects.iter().any(|effect| matches!(effect, Effect::Start { .. })));
    let (agent, token) = bench.token("a");
    bench.send(Input::Accepted { agent: agent.clone(), token });
    assert_eq!(bench.facts(), ["task_running"]);
    assert_eq!(bench.out.effects, [Effect::Start { agent, token }]);
    // The bench checks every output of these sequences as well.
    proptest!(ProptestConfig::with_cases(64), |(shapes in shapes(), ops in ops(false))| {
        let mut bench = Bench::new();
        prelude(&mut bench, &shapes);
        for op in &ops {
            apply(&mut bench, &shapes, op);
        }
    });
}

#[test]
fn inv6_a_new_attempt_waits_for_the_old_one_to_be_gone() {
    for confirmed in [false, true] {
        let mut bench = Bench::with(one(json!({"lease_ms": LEASE})));
        let run = bench.trigger("k");
        bench.start("a");
        let started = bench.now;
        bench.send(Input::AgentCut { agent: "w".into() });
        bench.agent("x", 10);
        if confirmed {
            bench.send(Input::AgentGone { agent: "w".into() });
            assert_eq!(bench.facts(), ["task_failed", "task_ready", "task_assigned"], "at once, on proof");
            continue;
        }
        bench.wait_until(started + LEASE + LEASE_MARGIN_MS - 1);
        assert_eq!(bench.state_of(run, 0), TaskState::Running, "silence is not proof");
        bench.wait_until(started + LEASE + LEASE_MARGIN_MS);
        assert_eq!(bench.facts(), ["attempt_suspected", "task_ready", "task_assigned"]);
        assert_eq!(bench.token("a").0, "x");
    }
}

#[test]
fn inv7_one_result_is_accepted_per_task() {
    let retries = json!({"retry": {"max_attempts": 3, "delay_ms": 0, "backoff": 1.0, "max_delay_ms": 0}});
    let mut bench = Bench::with(one(retries.clone()));
    let run = bench.trigger("k");
    let (old_agent, old) = bench.start("a");
    bench.send(Input::AgentGone { agent: "w".into() });
    bench.agent("x", 10);
    let (agent, current) = bench.start("a");
    assert_ne!(old, current);

    bench.send(Input::Result { agent: old_agent.clone(), token: old, outcome: ok() });
    assert!(bench.out.facts.is_empty(), "a stale token changes nothing: {:?}", bench.out.facts);
    assert_eq!(bench.out.effects, [Effect::Settled { agent: old_agent, token: old }]);
    bench.send(Input::Result { agent: "w".into(), token: current, outcome: ok() });
    assert!(bench.out.facts.is_empty(), "only the agent the attempt was assigned to may report it");
    bench.send(Input::Result { agent: agent.clone(), token: current, outcome: ok() });
    assert_eq!(bench.facts(), ["task_succeeded", "run_finished"]);
    bench.send(Input::Result { agent: agent.clone(), token: current, outcome: ok() });
    assert!(bench.out.facts.is_empty(), "a repeated result is harmless");
    assert_eq!(bench.out.effects, [Effect::Settled { agent, token: current }]);
    assert_eq!(bench.end(run), Some(RunEnd::Succeeded));

    // A suspected attempt's success counts until a newer attempt is assigned, and not after.
    for reassigned in [false, true] {
        let mut bench = Bench::with(one(retries.clone()));
        let run = bench.trigger("k");
        let (agent, token) = bench.start("a");
        bench.send(Input::AgentCut { agent: "w".into() });
        bench.wait_until(bench.now + LEASE + LEASE_MARGIN_MS);
        assert_eq!(bench.state_of(run, 0), TaskState::Ready);
        if reassigned {
            bench.agent("x", 10);
            assert_eq!(bench.facts(), ["task_assigned"]);
        }
        bench.send(Input::Result { agent: agent.clone(), token, outcome: failed() });
        assert!(bench.out.facts.is_empty(), "a late failure changes nothing");
        bench.send(Input::Result { agent: "x".into(), token, outcome: ok() });
        assert!(bench.out.facts.is_empty(), "nor does a success from another agent");
        bench.send(Input::Result { agent, token, outcome: ok() });
        if reassigned {
            assert!(bench.out.facts.is_empty(), "too late: {:?}", bench.out.facts);
        } else {
            assert_eq!(bench.facts(), ["task_succeeded", "run_finished"]);
        }
    }
}

#[test]
fn inv8_a_key_creates_one_run() {
    let mut bench = Bench::with(one(json!({})));
    let run = bench.trigger("k");
    assert_eq!(bench.trigger("k"), run);
    assert!(bench.out.facts.is_empty());
    bench.take_over_by_fold();
    assert!(bench.leader.knows_key("f", "k"));
    assert_eq!(bench.trigger("k"), run, "the key survives a takeover");
    assert!(bench.out.facts.is_empty());

    assert!(!bench.leader.knows_key("f", "old"));
    let input =
        Input::Trigger { flow: "f".into(), key: "old".into(), params: json!({}), existing: Some(77), partition: None };
    assert_eq!(bench.send(input).reply, Reply::Run(77), "the store knew the key of a finished run");
    assert!(bench.out.facts.is_empty());

    // A run that ends in the output that created it keeps its key: the store may not have it yet.
    let mut bench = Bench::with(flow(vec![], json!({})));
    let run = bench.trigger("k");
    assert_eq!(bench.end(run), Some(RunEnd::Succeeded));
    assert_eq!(bench.trigger("k"), run);
    assert!(bench.out.facts.is_empty(), "{:?}", bench.facts());

    let mut bench = Bench::with(flow(vec![task("a", json!({}))], json!({"max_active_runs": 1})));
    bench.trigger("first");
    let queued = bench.trigger("k");
    bench.send(Input::Cancel { run: queued });
    assert_eq!(bench.end(queued), Some(RunEnd::Cancelled));
    assert_eq!(bench.trigger("k"), queued);
    assert!(bench.out.facts.is_empty());

    // Recent keys are forgotten an hour after their run finished, when another run finishes.
    bench.take_over_from_snapshot();
    assert!(bench.leader.knows_key("f", "k"), "a takeover keeps them");
    bench.now += ostro_core::state::RECENT_KEYS_MS + 1;
    bench.agent("w", 10);
    bench.run("a", ok());
    assert!(!bench.leader.knows_key("f", "k"));
    assert!(bench.leader.knows_key("f", "first"), "its run just finished");
}

#[test]
fn inv9_limit_holders_never_exceed_capacity() {
    let mut bench = Bench::with(flow(
        (0..3).map(|i| task(&format!("t{i}"), json!({"limits": [{"name": "x", "weight": 1}]}))).collect(),
        json!({}),
    ));
    bench.limit("x", 2);
    let run = bench.trigger("k");
    assert_eq!(bench.leader.state().limits()["x"].held, 2);
    bench.start("t0");
    bench.limit("x", 1);
    assert!(bench.out.effects.is_empty(), "lowering a capacity preempts nothing: {:?}", bench.out.effects);
    assert_eq!(bench.state_of(run, 0), TaskState::Running);
    bench.run("t1", ok());
    assert_eq!(bench.state_of(run, 2), TaskState::Ready, "one slot is still more than the capacity");
    proptest!(ProptestConfig::with_cases(256), |(shapes in shapes(), ops in ops(true))| {
        let mut bench = Bench::new();
        prelude(&mut bench, &shapes);
        for op in &ops {
            apply(&mut bench, &shapes, op);
        }
        drain(&mut bench);
    });
}

#[test]
fn a_task_without_room_in_a_limit_reserves_it() {
    let uses = |weight: u32| json!({"limits": [{"name": "x", "weight": weight}]});
    for (heavy, passed) in [(2, false), (3, true)] {
        let tasks = vec![task("light0", uses(1)), task("heavy", uses(heavy)), task("light1", uses(1))];
        let mut bench = Bench::with(flow(tasks, json!({})));
        bench.limit("x", 2);
        let run = bench.trigger("k");
        let light1 = if passed { TaskState::Assigned } else { TaskState::Ready };
        assert_eq!((bench.state_of(run, 1), bench.state_of(run, 2)), (TaskState::Ready, light1), "heavy {heavy}");
        if !passed {
            bench.run("light0", ok());
            assert_eq!((bench.state_of(run, 1), bench.state_of(run, 2)), (TaskState::Assigned, TaskState::Ready));
        }
    }
}

#[test]
fn a_task_waiting_for_an_unknown_limit_reserves_nothing() {
    let x = |weight: u32| json!({"name": "x", "weight": weight});
    let tasks = vec![
        task("holder", json!({"limits": [x(1)]})),
        task("blocked", json!({"limits": [x(2), {"name": "nobody", "weight": 1}]})),
        task("light", json!({"limits": [x(1)]})),
    ];
    let mut bench = Bench::with(flow(tasks, json!({})));
    bench.limit("x", 2);
    let run = bench.trigger("k");
    assert_eq!((bench.state_of(run, 1), bench.state_of(run, 2)), (TaskState::Ready, TaskState::Assigned));
}

#[test]
fn inv11_journaled_time_never_decreases() {
    let mut bench = Bench::with(one(json!({})));
    bench.now = T0 + HOUR;
    bench.limit("x", 1);
    bench.take_over_by_fold();
    bench.now = T0;
    bench.limit("x", 2);
    assert_eq!(bench.out.facts[0].at(), T0 + HOUR, "the new leader's clock was behind");

    let mut state = bench.leader.state().clone();
    let older = Fact::LimitSet { at: T0, name: "x".into(), capacity: 3 };
    assert!(state.fold(&older).is_err());
    assert_eq!(state, *bench.leader.state(), "a refused fact changes nothing");
}

#[test]
fn inv12_an_inline_value_over_the_limit_is_refused() {
    let mut bench = Bench::with(one(json!({})));
    let run = bench.trigger("k");
    let large = ostro_core::fact::Data { name: "return".into(), value: Value::Inline(json!("x".repeat(INLINE_MAX))) };
    bench.run("a", Outcome::Success { outputs: vec![large] });
    assert_eq!(bench.facts(), ["task_failed", "run_finished"]);
    assert_eq!(bench.end(run), Some(RunEnd::Failed));
    assert!(bench.journal.iter().all(|fact| !matches!(fact, Fact::TaskSucceeded { .. })));
}

/// Task `a` declares `return` inline and `table` by reference, and may run three times.
fn two_outputs() -> Flow {
    let outputs =
        json!([{"name": "return", "type": {}, "inline": true}, {"name": "table", "type": {}, "inline": false}]);
    let retry = json!({"max_attempts": 3, "delay_ms": 1000, "backoff": 1.0, "max_delay_ms": 1000});
    one(json!({"outputs": outputs, "retry": retry}))
}

fn inline(name: &str) -> ostro_core::fact::Data {
    ostro_core::fact::Data { name: name.into(), value: Value::Inline(json!(1)) }
}

fn stored(name: &str, schema: serde_json::Value) -> ostro_core::fact::Data {
    let stored = ostro_core::fact::Ref {
        uri: "s3://b/artifacts/n/f/1/a/1/table".into(),
        version_id: "v".into(),
        checksum: "etag:0".into(),
        size: 1,
        schema,
    };
    ostro_core::fact::Data { name: name.into(), value: Value::Ref(stored) }
}

#[test]
fn an_assignment_carries_the_namespace_and_the_declared_outputs() {
    let mut bench = Bench::with(two_outputs());
    bench.trigger("k");
    let Effect::Assign { work, .. } = &bench.out.effects[0] else { panic!("{:?}", bench.out.effects) };
    let declared: Vec<_> = work.outputs.iter().map(|output| (output.name.as_str(), output.inline)).collect();
    assert_eq!((work.namespace.as_str(), declared), ("n", vec![("return", true), ("table", false)]));
}

/// A success whose outputs are not exactly the declared ones, each of its declared kind, is the task's failure
/// without retry, whose reason names the output: the same code would answer the same again.
#[test]
fn a_success_with_other_outputs_than_declared_is_the_tasks_failure_without_retry() {
    let mut bench = Bench::with(two_outputs());
    enable(&mut bench);
    let schema = || json!({"kind": "table"});
    let cases = [
        (vec![inline("return")], "declared output `table` is missing"),
        (vec![inline("return"), stored("table", schema()), inline("extra")], "output `extra` is not declared"),
        (vec![inline("return"), inline("table")], "output `table` is declared by reference but came inline"),
        (
            vec![stored("return", schema()), stored("table", schema())],
            "output `return` is declared inline but came by reference",
        ),
        (vec![inline("return"), stored("table", schema()), inline("return")], "output `return` came twice"),
        (vec![], "declared output `return` is missing"),
    ];
    for (n, (outputs, reason)) in cases.into_iter().enumerate() {
        let run = bench.trigger(&format!("k{n}"));
        bench.run("a", Outcome::Success { outputs });
        assert_eq!(bench.end(run), Some(RunEnd::Failed), "case {n}");
        let last = failures(&bench).pop();
        assert_eq!(last, Some((Cause::User, None, Some(reason.to_owned()))), "case {n}");
    }
    let run = bench.trigger("matching");
    bench.run("a", Outcome::Success { outputs: vec![stored("table", schema()), inline("return")] });
    assert_eq!(bench.end(run), Some(RunEnd::Succeeded), "the declared outputs, in any order");
}

/// The schema is the only text of a reference that the task supplies: one over its bound is refused like an inline
/// value over its own, with a retry.
#[test]
fn a_reference_whose_schema_is_over_its_bound_is_refused() {
    let mut bench = Bench::with(two_outputs());
    enable(&mut bench);
    let run = bench.trigger("k");
    // A JSON string: its two quotes make it one byte longer than allowed.
    let schema = json!("x".repeat(SCHEMA_MAX - 1));
    bench.run("a", Outcome::Success { outputs: vec![inline("return"), stored("table", schema)] });
    let reason = format!("the schema of output `table` is larger than {SCHEMA_MAX} bytes of JSON");
    let failed = failures(&bench);
    assert_eq!(failed.len(), 1);
    assert_eq!((failed[0].0, failed[0].1.is_some(), failed[0].2.as_deref()), (Cause::User, true, Some(&*reason)));
    let schema = json!("x".repeat(SCHEMA_MAX - 2));
    bench.wait_until(bench.now + SECOND);
    bench.run("a", Outcome::Success { outputs: vec![inline("return"), stored("table", schema)] });
    assert_eq!(bench.end(run), Some(RunEnd::Succeeded), "a schema of exactly the bound is accepted");
}

/// A late success of a suspected attempt is accepted only if it is one the core would accept in time.
#[test]
fn a_late_success_with_other_outputs_than_declared_changes_nothing() {
    let mut bench = Bench::with(two_outputs());
    let run = bench.trigger("k");
    let (agent, token) = bench.start("a");
    bench.send(Input::AgentCut { agent: "w".into() });
    bench.wait_until(bench.now + LEASE + LEASE_MARGIN_MS);
    assert_eq!(bench.state_of(run, 0), TaskState::Ready);
    let before = bench.leader.state().clone();
    bench.send(Input::Result { agent, token, outcome: Outcome::Success { outputs: vec![inline("return")] } });
    assert!(bench.out.facts.is_empty(), "{:?}", bench.out.facts);
    assert!(*bench.leader.state() == before);
}

#[test]
fn a_lost_accepted_abandons_the_attempt_and_its_late_acceptance() {
    let mut bench = Bench::with(one(json!({})));
    let run = bench.trigger("k");
    let (agent, first) = bench.token("a");
    bench.wait_until(bench.now + ACCEPT_MS);
    assert_eq!(bench.facts(), ["assignment_abandoned", "task_assigned"]);
    assert_eq!(bench.out.effects[0], Effect::Abandon { agent: agent.clone(), token: first });
    bench.send(Input::Accepted { agent: agent.clone(), token: first });
    assert_eq!(bench.out.effects, [Effect::Abandon { agent, token: first }]);
    let task = bench.leader.state().task(run, 0).unwrap();
    assert_eq!((task.attempts, task.user_failures, task.infra_failures), (2, 0, 0), "no budget was used");
}

#[test]
fn a_lost_start_is_sent_again() {
    let mut bench = Bench::with(one(json!({})));
    bench.trigger("k");
    let (agent, token) = bench.start("a");
    for input in [Input::AskStart { agent: agent.clone(), token }, Input::Accepted { agent: agent.clone(), token }] {
        bench.send(input);
        assert!(bench.out.facts.is_empty());
        assert_eq!(bench.out.effects, [Effect::Start { agent: agent.clone(), token }]);
    }
}

#[test]
fn lost_agents_do_not_use_the_authors_retries() {
    let retries = json!({"retry": {"max_attempts": 2, "delay_ms": 0, "backoff": 1.0, "max_delay_ms": 0}});
    let mut bench = Bench::with(one(retries));
    let run = bench.trigger("k");
    for agent in ["w", "x"] {
        bench.start("a");
        bench.send(Input::AgentGone { agent: agent.into() });
        bench.agent(if agent == "w" { "x" } else { "y" }, 10);
    }
    bench.run("a", failed());
    let task = bench.leader.state().task(run, 0).unwrap();
    assert_eq!((task.state, task.user_failures, task.infra_failures), (TaskState::Assigned, 1, 2));
    bench.start("a");
    bench.send(Input::AgentGone { agent: "y".into() });
    assert_eq!(bench.end(run), Some(RunEnd::Failed), "the third lost worker fails the task");
}

fn enable(bench: &mut Bench) {
    bench.send(Input::EnableFeature { name: Feature::FailureCause.name().into() });
}

/// The cause and the reason of each failure the journal holds.
fn failures(bench: &Bench) -> Vec<(Cause, Option<i64>, Option<String>)> {
    let failed = bench.journal.iter().filter_map(|fact| match fact {
        Fact::TaskFailed { cause, retry_at, reason, .. } => Some((*cause, *retry_at, reason.clone())),
        _ => None,
    });
    failed.collect()
}

#[test]
fn an_infrastructure_failure_spends_no_retry_of_the_task_and_three_end_it() {
    let mut bench = Bench::with(one(json!({})));
    enable(&mut bench);
    let run = bench.trigger("k");
    // One attempt allowed, and `retry` false: neither counts for a failure that was not the task's.
    bench.run("a", fail(false, true, "its agent restarted under it"));
    let task = bench.leader.state().task(run, 0).unwrap();
    assert_eq!((task.state, task.user_failures, task.infra_failures), (TaskState::Assigned, 0, 1));
    assert_eq!(task.reason.as_deref(), Some("its agent restarted under it"));
    bench.run("a", fail(true, true, ""));
    bench.run("a", fail(true, true, "the agent cannot record it: no space left on device"));
    assert_eq!(bench.end(run), Some(RunEnd::Failed), "the third infrastructure failure ends the task");
    let causes: Vec<_> = failures(&bench).into_iter().map(|(cause, retry_at, _)| (cause, retry_at.is_some())).collect();
    assert_eq!(causes, [(Cause::Infra, true), (Cause::Infra, true), (Cause::Infra, false)]);
    assert_eq!(failures(&bench)[1].2, None, "an empty reason is no reason");
}

#[test]
fn before_the_feature_every_failure_is_the_tasks_own_and_has_no_reason() {
    let mut bench = Bench::with(one(json!({})));
    let run = bench.trigger("k");
    bench.run("a", fail(true, true, "its agent restarted under it"));
    assert_eq!(bench.end(run), Some(RunEnd::Failed), "one attempt, spent");
    assert_eq!(failures(&bench), [(Cause::User, None, None)]);
    let (_, bytes) = encode(&bench.journal[bench.journal.len() - 2]).unwrap();
    let old =
        format!(r#"{{"kind":"task_failed","at":{},"run":{run},"task":0,"cause":"user","retry_at":null}}"#, bench.now);
    assert_eq!(String::from_utf8(bytes).unwrap(), old, "the form the binaries before the feature write");
}

#[test]
fn a_late_infrastructure_failure_of_a_suspected_attempt_changes_nothing() {
    let mut bench = Bench::with(one(json!({})));
    enable(&mut bench);
    let run = bench.trigger("k");
    let (agent, token) = bench.start("a");
    bench.send(Input::AgentCut { agent: "w".into() });
    bench.wait_until(bench.now + LEASE + LEASE_MARGIN_MS);
    assert_eq!(bench.state_of(run, 0), TaskState::Ready);
    let before = bench.leader.state().clone();
    bench.send(Input::Result { agent, token, outcome: fail(true, true, "its agent restarted under it") });
    assert!(bench.out.facts.is_empty(), "{:?}", bench.out.facts);
    assert!(*bench.leader.state() == before);
}

#[test]
fn a_feature_is_enabled_once_and_an_unknown_one_is_refused() {
    let mut bench = Bench::new();
    let fact = Fact::FeatureEnabled { at: T0, feature: Feature::FailureCause };
    enable(&mut bench);
    assert_eq!(bench.out.facts, std::slice::from_ref(&fact));
    enable(&mut bench);
    assert!(bench.out.facts.is_empty() && bench.out.reply == Reply::Done, "enabled twice");
    let unknown = Input::EnableFeature { name: "from-a-newer-binary".into() };
    assert_eq!(bench.send(unknown).reply, Reply::Refused(Refusal::Feature));
    assert!(bench.out.facts.is_empty());
    // A journal of a newer binary: its fact is refused where it is read, as a fact of an unknown kind is.
    let (kind, bytes) = encode(&fact).unwrap();
    assert!(decode(kind, &bytes).is_ok());
    let newer = String::from_utf8(bytes).unwrap().replace("failure-cause", "from-a-newer-binary");
    let refused = decode(kind, newer.as_bytes()).unwrap_err();
    assert!(refused.to_string().contains("from-a-newer-binary"), "{refused}");
    let mut state = bench.replica.clone();
    assert!(state.fold(&fact).is_err(), "enabled twice");
    assert!(state == bench.replica);
}

/// A task and its assigned, started and ended times, in milliseconds after `T0`.
type Times = (u16, [Option<i64>; 3]);

/// How many facts of [`times_script`] come before the feature: task 0 runs by then, and task 7 is assigned.
const ENABLED_AFTER: usize = 8;

/// One run through every fact that changes a task's times, each `n` milliseconds after `T0`, with the times its task
/// must have after it once `attempt-times` is enabled.
fn times_script() -> Vec<(Fact, Option<Times>)> {
    let (run, agent, outputs) = (1, "w".to_owned(), vec![]);
    let assigned = |n: i64, task, attempt| {
        let token = Token { run, task, attempt, nonce: n as u64 };
        Fact::TaskAssigned { at: T0 + n, token, agent: agent.clone() }
    };
    let succeeded = |n: i64, task, attempt, nonce| {
        let token = Token { run, task, attempt, nonce };
        Fact::TaskSucceeded { at: T0 + n, token, outputs: outputs.clone() }
    };
    let ready = |n: i64, task| Fact::TaskReady { at: T0 + n, run, task };
    let running = |n: i64, task| Fact::TaskRunning { at: T0 + n, run, task };
    let failed = |n: i64, task, cause| Fact::TaskFailed {
        at: T0 + n,
        run,
        task,
        cause,
        retry_at: Some(T0 + n + 1),
        reason: None,
    };
    let tasks = ["old", "retried", "abandoned", "suspected", "skipped", "cancelled", "killed", "early"];
    let flow = flow(tasks.into_iter().map(|id| task(id, json!({}))).collect(), json!({}));
    let created = Fact::RunCreated {
        at: T0,
        run,
        flow: "f".into(),
        version: "1".into(),
        key: "k".into(),
        partition: None,
        generation: 1,
        params: json!({}),
        trigger: Trigger::Manual,
    };
    vec![
        (Fact::FlowRegistered { at: T0, flow }, None),
        (created, None),
        (Fact::RunStarted { at: T0, run }, None),
        (ready(1, 0), None),
        (assigned(2, 0, 1), None),
        (running(3, 0), None),
        (ready(4, 7), None),
        (assigned(4, 7, 1), None),
        // Here the feature is enabled. What came before it is not made up.
        (running(6, 7), Some((7, [None, Some(6), None]))),
        (succeeded(7, 7, 1, 4), Some((7, [None, Some(6), Some(7)]))),
        (succeeded(10, 0, 1, 2), Some((0, [None, None, Some(10)]))),
        // Fails, and its second attempt starts from nothing.
        (ready(11, 1), Some((1, [None, None, None]))),
        (assigned(12, 1, 1), Some((1, [Some(12), None, None]))),
        (running(13, 1), Some((1, [Some(12), Some(13), None]))),
        (failed(14, 1, Cause::User), Some((1, [Some(12), Some(13), Some(14)]))),
        (ready(15, 1), Some((1, [Some(12), Some(13), Some(14)]))),
        (assigned(16, 1, 2), Some((1, [Some(16), None, None]))),
        (running(17, 1), Some((1, [Some(16), Some(17), None]))),
        (succeeded(18, 1, 2, 16), Some((1, [Some(16), Some(17), Some(18)]))),
        (ready(20, 2), Some((2, [None, None, None]))),
        (assigned(21, 2, 1), Some((2, [Some(21), None, None]))),
        (Fact::AssignmentAbandoned { at: T0 + 22, run, task: 2 }, Some((2, [None, None, None]))),
        (assigned(23, 2, 2), Some((2, [Some(23), None, None]))),
        // Given up on, then its success arrives after all.
        (ready(30, 3), Some((3, [None, None, None]))),
        (assigned(31, 3, 1), Some((3, [Some(31), None, None]))),
        (running(32, 3), Some((3, [Some(31), Some(32), None]))),
        (
            Fact::AttemptSuspected { at: T0 + 33, run, task: 3, retry_at: Some(T0 + 34) },
            Some((3, [Some(31), Some(32), Some(33)])),
        ),
        (succeeded(35, 3, 1, 31), Some((3, [Some(31), Some(32), Some(35)]))),
        (
            Fact::TaskSkipped { at: T0 + 40, run, task: 4, reason: SkipReason::NotTaken },
            Some((4, [None, None, Some(40)])),
        ),
        (ready(41, 6), Some((6, [None, None, None]))),
        (assigned(42, 6, 1), Some((6, [Some(42), None, None]))),
        (running(43, 6), Some((6, [Some(42), Some(43), None]))),
        (Fact::RunCancelling { at: T0 + 50, run }, None),
        (Fact::TaskCancelled { at: T0 + 51, run, task: 5 }, Some((5, [None, None, Some(51)]))),
        // Being killed is not the end of it.
        (Fact::TaskCancelling { at: T0 + 52, run, task: 6 }, Some((6, [Some(42), Some(43), None]))),
        (Fact::TaskCancelled { at: T0 + 53, run, task: 6 }, Some((6, [Some(42), Some(43), Some(53)]))),
    ]
}

#[test]
fn the_state_keeps_the_times_of_the_latest_attempts_once_their_feature_is_enabled() {
    let times = |state: &State, task| {
        let task = state.task(1, task).unwrap();
        [task.assigned_at, task.started_at, task.ended_at].map(|at| at.map(|at| at - T0))
    };
    let (mut without, mut with) = (State::default(), State::default());
    for (n, (fact, expected)) in times_script().into_iter().enumerate() {
        if n == ENABLED_AFTER {
            with.fold(&Fact::FeatureEnabled { at: T0 + 5, feature: Feature::AttemptTimes }).unwrap();
        }
        without.fold(&fact).unwrap();
        with.fold(&fact).unwrap();
        if let Some((task, expected)) = expected {
            assert_eq!(times(&with, task), expected, "after {fact:?}");
        }
        // Without the feature the snapshot has the fields it had before there was one. A run always had `started_at`.
        let snapshot = serde_json::to_value(&without).unwrap();
        for run in snapshot["runs"].as_object().unwrap().values() {
            assert!(run.get("cancel_at").is_none(), "after {fact:?}");
            for task in run["tasks"].as_array().unwrap() {
                let named = ["assigned_at", "started_at", "ended_at"].map(|name| task.get(name).is_some());
                assert_eq!(named, [false; 3], "after {fact:?}");
            }
        }
    }
    let cancel_at = |state: &State| state.run(1).unwrap().cancel_at;
    assert_eq!((cancel_at(&without), cancel_at(&with)), (None, Some(T0 + 50)));
    for task in 0..8 {
        assert_eq!(times(&without, task), [None; 3]);
    }
    let read: State = serde_json::from_slice(&serde_json::to_vec(&with).unwrap()).unwrap();
    assert_eq!(read, with, "the times survive a snapshot");
}

#[test]
fn trigger_rules_decide_from_the_upstreams() {
    use TaskState::*;
    let cases = [
        ("all_success", [true, true], Ready),
        ("all_success", [false, true], UpstreamFailed),
        ("all_done", [false, true], Ready),
        ("any_failed", [false, true], Ready),
        ("any_failed", [true, true], NotTaken),
    ];
    for (rule, outcomes, expected) in cases {
        // A limit nobody created keeps the task from being assigned, so its verdict stays visible.
        let t = task("t", json!({"after": ["u0", "u1"], "rule": rule, "limits": [{"name": "hold", "weight": 1}]}));
        let mut bench = Bench::with(flow(vec![task("u0", json!({})), task("u1", json!({})), t], json!({})));
        let run = bench.trigger("k");
        for (up, success) in ["u0", "u1"].into_iter().zip(outcomes) {
            bench.run(up, if success { ok() } else { failed() });
        }
        assert_eq!(bench.state_of(run, 2), expected, "{rule} after {outcomes:?}");
    }
    // A failure decides at once; a task not taken passes that on and does not fail the run.
    let tasks = || {
        vec![
            task("u", json!({})),
            task("slow", json!({})),
            task("t", json!({"after": ["u", "slow"]})),
            task("cleanup", json!({"after": ["u"], "rule": "any_failed"})),
            task("next", json!({"after": ["cleanup"]})),
        ]
    };
    let mut bench = Bench::with(flow(tasks(), json!({})));
    let run = bench.trigger("k");
    bench.run("u", failed());
    assert_eq!(bench.state_of(run, 2), TaskState::UpstreamFailed, "without waiting for `slow`");
    let mut bench = Bench::with(flow(tasks(), json!({})));
    let run = bench.trigger("k");
    bench.run("u", ok());
    assert_eq!((bench.state_of(run, 3), bench.state_of(run, 4)), (TaskState::NotTaken, TaskState::NotTaken));
    bench.run("slow", ok());
    bench.run("t", ok());
    assert_eq!(bench.end(run), Some(RunEnd::Succeeded));
}

#[test]
fn a_retry_waits_twice_as_long_each_time_up_to_the_cap() {
    let retry = json!({"retry": {"max_attempts": 5, "delay_ms": 60_000, "backoff": 2.0, "max_delay_ms": 200_000}});
    let mut bench = Bench::with(one(retry));
    let run = bench.trigger("k");
    let mut waits = Vec::new();
    for _ in 0..4 {
        bench.run("a", failed());
        let at = bench.leader.state().task(run, 0).and_then(|entry| entry.retry_at).unwrap();
        waits.push(at - bench.now);
        bench.wait_until(at);
    }
    assert_eq!(waits, [60_000, 120_000, 200_000, 200_000], "delay, doubled, then capped");
}

#[test]
fn cancelling_a_run_ends_each_task_by_its_state() {
    let retry = json!({"retry": {"max_attempts": 2, "delay_ms": 600_000, "backoff": 1.0, "max_delay_ms": 600_000}});
    let tasks = vec![
        task("running", json!({})),
        task("assigned", json!({})),
        task("waiting", retry),
        task("ready", json!({"limits": [{"name": "none", "weight": 1}]})),
        task("pending", json!({"after": ["running"]})),
    ];
    let mut bench = Bench::with(flow(tasks, json!({})));
    let run = bench.trigger("k");
    let (agent, running) = bench.start("running");
    bench.run("waiting", failed());
    let (_, assigned) = bench.token("assigned");
    let states: Vec<_> = (0..5).map(|task| bench.state_of(run, task)).collect();
    use TaskState::*;
    assert_eq!(states, [Running, Assigned, RetryWait, Ready, Pending]);

    bench.send(Input::Cancel { run });
    let cancelled: Vec<_> = (0..5).map(|task| bench.state_of(run, task)).collect();
    assert_eq!(cancelled, [Cancelling, Cancelling, Cancelled, Cancelled, Cancelled]);
    assert_eq!(bench.out.effects.len(), 2, "both live attempts are killed: {:?}", bench.out.effects);
    bench.send(Input::Accepted { agent: agent.clone(), token: assigned });
    assert_eq!(bench.out.effects, [Effect::Abandon { agent: agent.clone(), token: assigned }]);
    bench.send(Input::Result { agent, token: running, outcome: ok() });
    assert_eq!(bench.facts(), ["task_cancelled"], "the kill is confirmed");
    bench.wait_until(bench.now + ACCEPT_MS);
    assert_eq!(bench.facts(), ["task_cancelled", "run_finished"], "the assignment never started");
    assert_eq!(bench.end(run), Some(RunEnd::Cancelled));

    // A queued run ends at once, and a cancelling task whose agent went silent ends with its lease.
    let mut bench = Bench::with(flow(vec![task("a", json!({"lease_ms": LEASE}))], json!({"max_active_runs": 1})));
    let first = bench.trigger("one");
    let second = bench.trigger("two");
    bench.send(Input::Cancel { run: second });
    assert_eq!(bench.end(second), Some(RunEnd::Cancelled));
    bench.start("a");
    bench.send(Input::Cancel { run: first });
    bench.wait_until(bench.now + LEASE + LEASE_MARGIN_MS);
    assert_eq!(bench.end(first), Some(RunEnd::Cancelled));
}

#[test]
fn catch_up_policies_decide_what_a_late_schedule_creates() {
    let hourly = Schedule::Every { ms: HOUR, anchor: T0, interval: false };
    let day = json!({"all": {"window_ms": 24 * HOUR}});
    let two_hours = json!({"all": {"window_ms": 2 * HOUR}});
    for (policy, keys) in [
        (day, vec!["2026-01-01T01:00:00Z", "2026-01-01T02:00:00Z", "2026-01-01T03:00:00Z"]),
        (two_hours, vec!["2026-01-01T02:00:00Z", "2026-01-01T03:00:00Z"]),
        (json!("latest"), vec!["2026-01-01T03:00:00Z"]),
        (json!("none"), vec![]),
    ] {
        let mut bench = Bench::with(flow(vec![task("a", json!({}))], json!({"schedule": hourly, "catch_up": policy})));
        bench.now = T0 + 3 * HOUR + 30 * MINUTE;
        bench.take_over_from_snapshot();
        bench.send(Input::Tick);
        let created: Vec<_> = bench.leader.state().runs().values().map(|run| run.key.clone()).collect();
        assert_eq!(created, keys, "{policy}");
        bench.wait_until(T0 + 4 * HOUR);
        assert!(bench.leader.knows_key("f", "2026-01-01T04:00:00Z"), "{policy}: on time is never missed");
    }
}

#[test]
fn a_client_cannot_use_the_text_of_a_scheduled_key() {
    let hourly = json!({"schedule": Schedule::Every { ms: HOUR, anchor: T0, interval: false }});
    let mut bench = Bench::with(flow(vec![task("a", json!({}))], hourly));
    let due = "2026-01-01T03:00:00Z";
    let manual =
        Input::Trigger { flow: "f".into(), key: due.into(), params: json!({}), existing: None, partition: None };
    // Refused up to the moment the schedule fires, whatever the state holds.
    assert_eq!(bench.send(manual.clone()).reply, Reply::Refused(Refusal::ReservedKey));
    assert!(bench.out.facts.is_empty());
    bench.wait_until(T0 + 3 * HOUR);
    let run = bench.leader.state().flows()["f"].keys[due];
    assert_eq!(bench.leader.state().runs()[&run].trigger, ostro_core::fact::Trigger::Schedule);
    // And after it: no lookup of a scheduled run by this route either.
    assert_eq!(bench.send(manual).reply, Reply::Refused(Refusal::ReservedKey));
    assert_eq!(bench.trigger("k1"), bench.trigger("k1"), "other keys still find their run");
}

#[test]
fn only_the_text_the_schedule_prints_is_a_scheduled_key() {
    // Year boundaries, milliseconds and the ends of the range that prints as a date.
    let instants = [
        0,
        1,
        999,
        1_000,
        1_234,
        T0,
        T0 + 100,
        T0 - 1,
        T0 + 3 * HOUR + 30 * MINUTE,
        1_767_225_599_999,
        1_767_225_600_000,
        -1,
        jiff::Timestamp::MAX.as_millisecond(),
        jiff::Timestamp::MIN.as_millisecond(),
        4_102_444_800_000,
    ];
    for at in instants {
        let key = scheduled_key(at);
        assert!(is_scheduled_key(&key), "{key}");
    }
    for key in [
        "k1",
        "",
        "2026-12-21",
        "2026-12-21T18:00:00",
        "backfill-2026-12-21T18:00:00Z-x",
        "2026-12-21T18:00:00+00:00",
        "2026-12-21T18:00:00+03:00",
        "2026-12-21T18:00:00z",
        "2026-12-21t18:00:00Z",
        "2026-12-21 18:00:00Z",
        "2026-12-21T18:00:00.000Z",
        "2026-12-21T18:00:00.120Z",
        "2026-12-21T18:00:00.123456Z",
        " 2026-12-21T18:00:00Z",
        "2026-12-21T18:00:00Z ",
        "2026-12-21T18:00Z",
    ] {
        assert!(!is_scheduled_key(key), "{key:?}");
    }
}

#[test]
fn a_custom_timetable_creates_exactly_its_runs_in_order() {
    let planned = |at| Planned { at, logical: at - HOUR, interval_start: at - HOUR, interval_end: at };
    let dates = Schedule::Dates { runs: vec![planned(T0 + HOUR), planned(T0 + 2 * HOUR), planned(T0 + 5 * HOUR)] };
    let (first, second, last) = ("2026-01-01T01:00:00Z", "2026-01-01T02:00:00Z", "2026-01-01T05:00:00Z");
    // Three and a half hours in: the first two dates are past. The policy decides which of them still get a run, and
    // `at_or_before` of the timetable tells it which is the latest.
    for (policy, keys) in [
        (json!({"all": {"window_ms": 24 * HOUR}}), vec![first, second]),
        (json!({"all": {"window_ms": 90 * MINUTE}}), vec![second]),
        (json!("latest"), vec![second]),
        (json!("none"), vec![]),
    ] {
        let mut bench = Bench::with(flow(vec![task("a", json!({}))], json!({"schedule": dates, "catch_up": policy})));
        bench.now = T0 + 3 * HOUR + 30 * MINUTE;
        bench.take_over_from_snapshot();
        bench.send(Input::Tick);
        let created: Vec<_> = bench.leader.state().runs().values().map(|run| run.key.clone()).collect();
        assert_eq!(created, keys, "{policy}");
        // The last date comes on time, and after it the timetable has nothing more.
        bench.wait_until(T0 + 30 * HOUR);
        let all: Vec<_> = bench.leader.state().runs().values().map(|run| run.key.clone()).collect();
        assert_eq!(all, [keys, vec![last]].concat(), "{policy}");
    }
}

#[test]
fn a_schedule_creates_no_runs_for_time_it_was_not_active() {
    let hourly = json!({"schedule": Schedule::Every { ms: HOUR, anchor: T0, interval: false },
                        "catch_up": {"all": {"window_ms": 1000 * HOUR}}});
    let scheduled =
        |version: &str| flow(vec![task("a", json!({}))], merge(hourly.clone(), &json!({"version": version})));
    // A schedule added to a flow that had none starts when it is added.
    let mut bench = Bench::with(flow(vec![task("a", json!({}))], json!({})));
    bench.now = T0 + 30 * 24 * HOUR;
    bench.send(Input::PutFlow(scheduled("2")));
    assert_eq!(bench.leader.state().runs().len(), 0, "no runs for the month without a schedule");
    bench.wait_until(T0 + 30 * 24 * HOUR + HOUR);
    assert_eq!(bench.leader.state().runs().len(), 1);

    // A flow reactivated after a pause does not make up for the pause.
    let mut bench = Bench::with(scheduled("1"));
    bench.wait_until(T0 + HOUR + 30 * MINUTE);
    bench.send(Input::Deactivate { flow: "f".into() });
    bench.wait_until(T0 + 5 * HOUR + 30 * MINUTE);
    bench.send(Input::PutFlow(scheduled("1")));
    let keys: Vec<_> = bench.leader.state().flows()["f"].keys.keys().cloned().collect();
    assert_eq!(keys, ["2026-01-01T01:00:00Z"], "nothing for the hours it was inactive");
    bench.wait_until(T0 + 6 * HOUR);
    assert!(bench.leader.knows_key("f", "2026-01-01T06:00:00Z"));
}

#[test]
fn runs_beyond_max_active_runs_wait_their_turn() {
    let mut bench = Bench::with(flow(vec![task("a", json!({}))], json!({"max_active_runs": 1})));
    let first = bench.trigger("one");
    let second = bench.trigger("two");
    assert_eq!(bench.facts(), ["run_created"]);
    bench.run("a", ok());
    assert_eq!(bench.end(first), Some(RunEnd::Succeeded));
    assert!(bench.facts().ends_with(&["run_finished", "run_started", "task_ready", "task_assigned"]));
    assert_eq!(bench.token("a").1.run, second);
}

#[test]
fn a_reconnecting_agent_is_reconciled_with_the_journal() {
    let mut bench = Bench::with(flow(vec![task("a", json!({})), task("b", json!({}))], json!({})));
    let run = bench.trigger("k");
    let (_, running) = bench.start("a");
    let (_, assigned) = bench.token("b");
    bench.take_over_from_snapshot();
    let mut unknown = running;
    unknown.nonce ^= 1;
    let attempts = vec![(unknown, ostro_core::leader::Phase::Running)];
    bench.send(Input::AgentUp {
        agent: "w".into(),
        pool: "p".into(),
        capacity: 10,
        build: Default::default(),
        attempts,
    });
    assert!(matches!(bench.out.effects[0], Effect::Kill { token, .. } if token == unknown));
    assert!(matches!(bench.out.effects[1], Effect::Assign { token, .. } if token == assigned), "sent again");
    assert_eq!(bench.out.effects.len(), 2);
    assert!(bench.out.facts.is_empty());
    let task = bench.leader.state().task(run, 0).unwrap();
    assert_eq!((task.state, task.token), (TaskState::Running, Some(running)), "left out is not proof of loss");
}

/// A message that was decided for an agent's stream is lost with that stream. The next one starts with an `Up` of the
/// attempts the agent has. Then it asks for the start of those it has prepared, sends its results again and renews what
/// it runs. So every kind of message comes again.
#[test]
fn what_an_agent_did_not_hear_is_said_again_after_its_next_up() {
    let up = |attempts: Vec<(Token, Phase)>| {
        let (agent, pool) = ("w".to_owned(), "p".to_owned());
        Input::AgentUp { agent, pool, capacity: 10, build: Default::default(), attempts }
    };
    let begin = || {
        let mut bench = Bench::with(flow(vec![task("a", json!({}))], json!({})));
        let run = bench.trigger("k");
        let (agent, token) = bench.token("a");
        (bench, run, agent, token)
    };

    // The assignment, which the agent does not have then.
    let (mut bench, _, agent, token) = begin();
    bench.send(up(vec![]));
    assert!(matches!(&bench.out.effects[..], [Effect::Assign { token: again, .. }] if *again == token));

    // The start.
    bench.send(Input::Accepted { agent: agent.clone(), token });
    bench.send(up(vec![(token, Phase::Prepared)]));
    bench.send(Input::AskStart { agent: agent.clone(), token });
    assert_eq!(bench.out.effects, [Effect::Start { agent: agent.clone(), token }]);

    // The answer to a renewal, with the number of the new one.
    bench.send(Input::Renew { agent: agent.clone(), token, seq: 1 });
    bench.send(up(vec![(token, Phase::Running)]));
    bench.send(Input::Renew { agent: agent.clone(), token, seq: 2 });
    assert!(matches!(bench.out.effects[..], [Effect::Renewed { seq: 2, .. }]));

    // That the result is taken. It counts once.
    let result = || Input::Result { agent: agent.clone(), token, outcome: ok() };
    bench.send(result());
    bench.send(up(vec![(token, Phase::Finished)]));
    bench.send(result());
    assert_eq!(bench.out.effects, [Effect::Settled { agent: agent.clone(), token }]);
    assert!(bench.out.facts.is_empty());

    // That an assignment is given up, told to the agent when it did not accept in time.
    let (mut bench, _, agent, token) = begin();
    bench.send(Input::AgentCut { agent: agent.clone() });
    bench.wait_until(T0 + ACCEPT_MS);
    assert_eq!(bench.out.effects, [Effect::Abandon { agent: agent.clone(), token }]);
    bench.send(up(vec![(token, Phase::Prepared)]));
    assert_eq!(bench.out.effects[0], Effect::Abandon { agent, token });

    // A kill, whatever the agent says of the attempt, and even once the task is over without it.
    for reported in [vec![], vec![Phase::Prepared], vec![Phase::Running]] {
        let (mut bench, run, agent, token) = begin();
        bench.send(Input::Accepted { agent: agent.clone(), token });
        bench.send(Input::Cancel { run });
        let kill = [Effect::Kill { agent, token }];
        assert_eq!(bench.out.effects, kill);
        bench.send(up(reported.into_iter().map(|phase| (token, phase)).collect()));
        assert_eq!(bench.out.effects, kill);
    }
    let (mut bench, run, agent, token) = begin();
    bench.send(Input::Accepted { agent: agent.clone(), token });
    bench.send(Input::Cancel { run });
    bench.send(Input::AgentCut { agent: agent.clone() });
    bench.wait_until(T0 + 10 * HOUR);
    assert_eq!(bench.end(run), Some(RunEnd::Cancelled));
    bench.send(up(vec![(token, Phase::Running)]));
    assert_eq!(bench.out.effects, [Effect::Kill { agent, token }]);
}

/// An agent's list of attempts may be old or repeated: leaving an attempt out of it never ends the attempt.
#[test]
fn an_attempt_left_out_of_an_agents_list_ends_only_by_its_lease() {
    let mut bench = Bench::with(flow(vec![task("a", json!({"lease_ms": LEASE}))], json!({})));
    let run = bench.trigger("k");
    let (agent, token) = bench.start("a");
    let started = bench.now;
    let up = |attempts: Vec<(Token, Phase)>| Input::AgentUp {
        agent: agent.clone(),
        pool: "p".into(),
        capacity: 10,
        build: Default::default(),
        attempts,
    };
    // Empty, repeated, and older (from before the start): none of them may start a second attempt.
    for attempts in [vec![], vec![], vec![(token, Phase::Prepared)]] {
        bench.send(up(attempts));
        assert!(bench.out.facts.is_empty(), "{:?}", bench.out.facts);
        assert!(bench.out.effects.is_empty(), "{:?}", bench.out.effects);
    }
    bench.wait_until(started + LEASE + LEASE_MARGIN_MS - 1);
    assert_eq!(bench.state_of(run, 0), TaskState::Running);
    assert_eq!(bench.assigned.len(), 1, "no second attempt");
    bench.wait_until(started + LEASE + LEASE_MARGIN_MS);
    assert_eq!(bench.facts(), ["attempt_suspected", "task_ready", "task_assigned"]);

    // A cancelling attempt left out is killed again, and still ends only with its lease.
    let mut bench = Bench::with(flow(vec![task("a", json!({"lease_ms": LEASE}))], json!({})));
    let run = bench.trigger("k");
    let (agent, token) = bench.start("a");
    let started = bench.now;
    bench.send(Input::Cancel { run });
    bench.send(Input::AgentUp {
        agent: agent.clone(),
        pool: "p".into(),
        capacity: 10,
        build: Default::default(),
        attempts: vec![],
    });
    assert!(bench.out.facts.is_empty());
    assert_eq!(bench.out.effects, [Effect::Kill { agent, token }]);
    bench.wait_until(started + LEASE + LEASE_MARGIN_MS - 1);
    assert_eq!(bench.state_of(run, 0), TaskState::Cancelling);
    bench.wait_until(started + LEASE + LEASE_MARGIN_MS);
    assert_eq!(bench.end(run), Some(RunEnd::Cancelled));
}

/// An agent that cannot run work says so with a later `Up` of capacity 0: it is given nothing new, what it runs goes
/// on, and an `Up` with room brings it back.
#[test]
fn an_agent_that_tells_no_room_is_given_nothing_until_it_tells_room_again() {
    let mut bench = Bench::with(flow(vec![task("a", json!({}))], json!({})));
    let first = bench.trigger("k1");
    let (agent, token) = bench.start("a");
    let attempts = vec![(token, Phase::Running)];
    bench.send(Input::AgentUp {
        agent: agent.clone(),
        pool: "p".into(),
        capacity: 0,
        build: Default::default(),
        attempts: attempts.clone(),
    });
    assert!(bench.out.facts.is_empty() && bench.out.effects.is_empty(), "{:?}", bench.out);
    let second = bench.trigger("k2");
    assert_eq!(bench.state_of(second, 0), TaskState::Ready, "given to an agent that told no room");
    assert_eq!(bench.state_of(first, 0), TaskState::Running);
    bench.send(Input::AgentUp { agent, pool: "p".into(), capacity: 10, build: Default::default(), attempts });
    assert_eq!(bench.state_of(second, 0), TaskState::Assigned);
    assert_eq!(bench.state_of(first, 0), TaskState::Running);
}

/// After lost writes the journal may hold as assigned an attempt its agent runs: it keeps its slot for a lease.
#[test]
fn an_assigned_attempt_its_agent_reports_running_keeps_its_slot_for_a_lease() {
    let mut bench = Bench::with(one(json!({"lease_ms": LEASE, "limits": [{"name": "x", "weight": 1}]})));
    bench.limit("x", 1);
    let run = bench.trigger("k");
    let (agent, token) = bench.token("a");
    let reported = bench.now;
    let attempts = vec![(token, Phase::Running)];
    bench.send(Input::AgentUp {
        agent: agent.clone(),
        pool: "p".into(),
        capacity: 10,
        build: Default::default(),
        attempts,
    });
    assert!(bench.out.facts.is_empty());
    assert_eq!(bench.out.effects, [Effect::Kill { agent, token }]);
    bench.wait_until(reported + LEASE + LEASE_MARGIN_MS - 1);
    assert_eq!(bench.state_of(run, 0), TaskState::Assigned, "not freed at the accept deadline");
    // The state alone cannot tell: an attempt reassigned every accept deadline is `Assigned` at this instant too.
    let held = bench.leader.state().task(run, 0).and_then(|task| task.token);
    assert_eq!(held, Some(token), "the same attempt holds the slot for the whole lease");
    bench.wait_until(reported + LEASE + LEASE_MARGIN_MS);
    assert_eq!(bench.facts(), ["assignment_abandoned", "task_assigned"]);
    let task = bench.leader.state().task(run, 0).unwrap();
    assert_eq!((task.user_failures, task.infra_failures), (0, 0), "no budget was used");
}

#[test]
fn asking_to_start_an_attempt_never_accepted_abandons_it_at_once() {
    let mut bench = Bench::with(flow(vec![task("a", json!({"limits": [{"name": "x", "weight": 1}]}))], json!({})));
    bench.limit("x", 1);
    let run = bench.trigger("k");
    let (agent, token) = bench.token("a");
    bench.send(Input::AskStart { agent: agent.clone(), token });
    assert_eq!(bench.facts(), ["assignment_abandoned", "task_assigned"], "the slot is free at once");
    assert_eq!(bench.out.effects[0], Effect::Abandon { agent: agent.clone(), token });
    let task = bench.leader.state().task(run, 0).unwrap();
    assert_eq!((task.attempts, task.user_failures, task.infra_failures), (2, 0, 0), "no budget was used");
    bench.send(Input::Accepted { agent: agent.clone(), token });
    assert_eq!(bench.out.effects, [Effect::Abandon { agent, token }], "the old attempt never starts");
}

#[test]
fn a_renewal_is_answered_with_its_number() {
    let mut bench = Bench::with(one(json!({"lease_ms": LEASE})));
    bench.trigger("k");
    let (agent, token) = bench.start("a");
    bench.send(Input::Renew { agent: agent.clone(), token, seq: 7 });
    assert_eq!(bench.out.effects, [Effect::Renewed { agent, token, lease_ms: LEASE, seq: 7 }]);
}

#[test]
fn a_success_names_the_attempt_it_came_from() {
    let mut bench = Bench::with(one(json!({})));
    let run = bench.trigger("k");
    let (agent, token) = bench.start("a");
    let before = bench.leader.state().clone();
    bench.send(Input::Result { agent, token, outcome: ok() });
    let Fact::TaskSucceeded { token: recorded, .. } = &bench.out.facts[0] else { panic!("{:?}", bench.out.facts) };
    assert_eq!(*recorded, token);
    let (_, bytes) = encode(&bench.out.facts[0]).unwrap();
    assert!(String::from_utf8(bytes).unwrap().contains(r#""token":{"#), "the token is in the stored form");
    let mut other = token;
    other.nonce ^= 1;
    let stale = Fact::TaskSucceeded { at: bench.now, token: other, outputs: vec![] };
    let mut state = before;
    assert!(state.fold(&stale).is_err(), "only the current attempt of run {run} may succeed");
}

#[test]
fn facts_that_cannot_be_read_or_applied_are_refused() {
    assert!(matches!(decode("task_teleported", b"{}"), Err(CodecError::UnknownKind(_))));
    let fact = Fact::RunStarted { at: T0, run: 1 };
    let (_, bytes) = encode(&fact).unwrap();
    assert!(matches!(decode("run_finished", &bytes), Err(CodecError::KindMismatch { .. })));
    let mut state = State::default();
    assert!(state.fold(&fact).is_err(), "the run does not exist");
    assert_eq!(state, State::default());
    let with_extra = br#"{"kind": "run_started", "at": 1, "run": 1, "spare": 0}"#;
    assert!(decode("run_started", with_extra).is_err(), "unknown fields are refused");
}

#[test]
fn invalid_flows_are_refused() {
    let ir = |tasks: Vec<serde_json::Value>| -> Ir {
        let base = serde_json::to_value(flow(vec![task("a", json!({}))], json!({})).ir()).unwrap();
        serde_json::from_value(merge(base, &json!({"tasks": tasks}))).unwrap()
    };
    let cycle = ir(vec![task("a", json!({"after": ["b"]})), task("b", json!({"after": ["a"]}))]);
    assert_eq!(Flow::new(cycle), Err(IrError::Cycle("a".into())));
    let twice = ir(vec![task("a", json!({})), task("a", json!({}))]);
    assert_eq!(Flow::new(twice), Err(IrError::Duplicate("a".into())));
    let output = json!({"inputs": [{"name": "x", "from": {"output": {"task": "a", "name": "missing"}}}]});
    let missing = ir(vec![task("a", json!({})), task("b", output)]);
    assert!(matches!(Flow::new(missing), Err(IrError::UnknownOutput { .. })));
    let no_lease = ir(vec![task("a", json!({"lease_ms": 0}))]);
    assert_eq!(Flow::new(no_lease), Err(IrError::OutOfRange("lease_ms", 1)));
    // Deadlines are sums of a time and these durations: they must not overflow.
    let endless = ir(vec![task("a", json!({"lease_ms": i64::MAX}))]);
    assert_eq!(Flow::new(endless), Err(IrError::OutOfRange("lease_ms", 1)));
    let retry = json!({"retry": {"max_attempts": 2, "delay_ms": 0, "backoff": 1.0, "max_delay_ms": i64::MAX}});
    assert_eq!(Flow::new(ir(vec![task("a", retry)])), Err(IrError::OutOfRange("max_delay_ms", 0)));
    let timeout = ir(vec![task("a", json!({"timeout_ms": i64::MAX}))]);
    assert_eq!(Flow::new(timeout), Err(IrError::OutOfRange("timeout_ms", 1)));
    let mut window = ir(vec![task("a", json!({}))]);
    window.catch_up = ostro_core::ir::CatchUp::All { window_ms: 0 };
    assert_eq!(Flow::new(window), Err(IrError::OutOfRange("window_ms", 1)));
    let mut old = ir(vec![task("a", json!({}))]);
    old.format = 1;
    assert_eq!(Flow::new(old), Err(IrError::Format(1)));
}

/// A version whose outputs the agent could not tell apart, or not store, is refused when it is put; one read back is
/// not checked again.
#[test]
fn outputs_that_cannot_be_told_apart_or_stored_are_refused() {
    let ir = |namespace: &str, task_id: &str, outputs: serde_json::Value| -> Ir {
        let base = serde_json::to_value(flow(vec![task("a", json!({}))], json!({})).ir()).unwrap();
        let task = merge(task(task_id, json!({})), &json!({"outputs": outputs}));
        serde_json::from_value(merge(base, &json!({"namespace": namespace, "tasks": [task]}))).unwrap()
    };
    let check = |ir: Ir| Flow::new(ir).unwrap().check_outputs();
    let both = json!([{"name": "x", "type": {}, "inline": true}, {"name": "x", "type": {}, "inline": false}]);
    assert_eq!(check(ir("n", "a", both)), Err(IrError::DuplicateOutput { task: "a".into(), output: "x".into() }));
    let twice = json!([{"name": "x", "type": {}, "inline": true}, {"name": "x", "type": {}, "inline": true}]);
    assert!(check(ir("n", "a", twice.clone())).is_err(), "twice inline");
    assert!(Flow::new(ir("n", "a", twice)).is_ok(), "a version put before the check must still be read back");
    let stored = |name: &str| json!([{"name": name, "type": {}, "inline": false}]);
    let unstorable = |what, name: &str| Err(IrError::Unstorable { task: name.into(), what, name: name.into() });
    assert_eq!(check(ir("n", "..", stored("t"))), unstorable("id", ".."));
    assert_eq!(
        check(ir("n", "a", stored("."))),
        Err(IrError::Unstorable { task: "a".into(), what: "output", name: ".".into() })
    );
    assert_eq!(
        check(ir("n", "a", stored(""))),
        Err(IrError::Unstorable { task: "a".into(), what: "output", name: "".into() })
    );
    let namespace = Err(IrError::Unstorable { task: "a".into(), what: "namespace", name: "".into() });
    assert_eq!(check(ir("", "a", stored("t"))), namespace);
    // Inline outputs never make a key; names the IR allowed before stay allowed for them.
    assert_eq!(check(ir("", "a", json!([{"name": "", "type": {}, "inline": true}]))), Ok(()));
    assert_eq!(
        check(ir(
            "n",
            "a",
            json!([{"name": "x", "type": {}, "inline": true}, {"name": "a/b é", "type": {}, "inline": false}])
        )),
        Ok(())
    );
}

#[test]
fn unknown_flows_and_runs_are_refused() {
    let mut bench = Bench::new();
    let input =
        Input::Trigger { flow: "f".into(), key: "k".into(), params: json!({}), existing: None, partition: None };
    assert_eq!(bench.send(input).reply, Reply::Refused(Refusal::Flow));
    assert_eq!(bench.send(Input::Cancel { run: 1 }).reply, Reply::Refused(Refusal::UnknownRun));
}
