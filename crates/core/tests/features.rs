//! Work that needs a feature goes only to agents that said they have it, and holds nothing while it waits for one.
#![allow(clippy::unwrap_used, clippy::panic)]

mod bench;

use std::collections::BTreeSet;

use bench::*;
use ostro_core::fact::Feature;
use ostro_core::ir::{Flow, Ir, IrError};
use ostro_core::leader::{ACCEPT_MS, Build, Effect, Input, LEASE_MARGIN_MS, Phase, Refusal, Reply};
use ostro_core::model::RunId;
use ostro_core::state::{Block, Room, TaskState};
use serde_json::json;

/// A flow of one task `t` that takes `weight` of limit `x`. Packed code is what needs the feature `code`.
fn taking(id: &str, packed: bool, weight: u32) -> Flow {
    let limits = json!({"limits": [{"name": "x", "weight": weight}]});
    let image = if packed { format!("code:sha256:{}", "0".repeat(64)) } else { "local".to_owned() };
    flow(vec![task("t", limits)], json!({"id": id, "image": image}))
}

/// The build of an agent with these features.
fn with(features: &[&str]) -> Build {
    Build { protocol: 2, features: features.iter().map(|&feature| feature.to_owned()).collect() }
}

fn trigger(bench: &mut Bench, flow: &str, key: &str) -> RunId {
    let (flow, key) = (flow.into(), key.into());
    match bench.send(Input::Trigger { flow, key, params: json!({}), existing: None, partition: None }).reply {
        Reply::Run(run) => run,
        ref other => panic!("no run: {other:?}"),
    }
}

fn state(bench: &Bench, run: RunId) -> (TaskState, Option<&str>) {
    let task = bench.leader.state().task(run, 0).unwrap();
    (task.state, task.agent.as_deref())
}

/// Limit `x` of 2, the flow `packed` that takes all of it, and `plain` that takes half.
fn mixed() -> Bench {
    let mut bench = Bench::new();
    bench.send(Input::PutFlow(taking("packed", true, 2)));
    bench.send(Input::PutFlow(taking("plain", false, 1)));
    bench.limit("x", 2);
    bench
}

#[test]
fn inv9_work_that_no_agent_can_do_waits_with_no_slot_and_no_limit_and_holds_up_nothing() {
    let mut bench = mixed();
    // Every one of them is older than the work that can be done, so a pass comes to it first.
    let packed: Vec<_> = (0..3).map(|n| trigger(&mut bench, "packed", &format!("k{n}"))).collect();
    bench.now += SECOND;
    let first = trigger(&mut bench, "plain", "k0");
    bench.agent("old", 3);
    assert_eq!(state(&bench, first), (TaskState::Assigned, Some("old")), "work behind it was held up");
    // The limit has one left, which is too little for the packed one: it must not keep that either.
    let second = trigger(&mut bench, "plain", "k1");
    assert_eq!(state(&bench, second), (TaskState::Assigned, Some("old")), "it kept a limit it cannot use");
    for &run in &packed {
        assert_eq!(state(&bench, run), (TaskState::Ready, None));
    }
    let leader = bench.leader.state();
    assert_eq!(leader.limits()["x"].held, 2, "only what runs holds the limit");
    assert_eq!(leader.held_by()["old"], BTreeSet::from([(first, 0), (second, 0)]));
}

#[test]
fn work_goes_out_when_an_agent_that_can_do_it_connects_and_to_that_one() {
    let mut bench = mixed();
    bench.agent("old", 10);
    let run = trigger(&mut bench, "packed", "k");
    assert_eq!(state(&bench, run).0, TaskState::Ready);
    bench.agent_with("new", 1, with(&["code"]));
    assert_eq!(state(&bench, run), (TaskState::Assigned, Some("new")));

    // While the one that can is full, the work waits for it and not for the other, and the other goes on.
    bench.limit("x", 10);
    let (waits, plain) = (trigger(&mut bench, "packed", "l"), trigger(&mut bench, "plain", "l"));
    assert_eq!(state(&bench, waits).0, TaskState::Ready);
    assert_eq!(state(&bench, plain), (TaskState::Assigned, Some("old")));
    bench.agent_with("newer", 1, with(&["code"]));
    assert_eq!(state(&bench, waits), (TaskState::Assigned, Some("newer")));
}

#[test]
fn an_agent_with_features_nobody_knows_is_as_any_other() {
    let mut bench = mixed();
    let (packed, plain) = (trigger(&mut bench, "packed", "k"), trigger(&mut bench, "plain", "k"));
    bench.agent_with("odd", 10, with(&["Code", "code2", "teleport"]));
    assert_eq!(state(&bench, packed).0, TaskState::Ready);
    assert_eq!(state(&bench, plain), (TaskState::Assigned, Some("odd")));
    let agent = bench.leader.agents().next().unwrap();
    let told: Vec<_> = agent.build.features.iter().map(String::as_str).collect();
    assert_eq!((agent.build.protocol, told), (2, vec!["Code", "code2", "teleport"]), "kept as they were said");
}

/// An agent's name outlives its build: what was on its way to the one is not sent again to the other.
#[test]
fn an_assignment_is_not_sent_again_to_an_agent_that_came_back_without_the_feature() {
    let mut bench = mixed();
    bench.agent_with("w", 10, with(&["code"]));
    let run = trigger(&mut bench, "packed", "k");
    let (_, token) = bench.assigned.last().cloned().unwrap();
    bench.agent_with("w", 10, with(&["code"]));
    assert!(matches!(&bench.out.effects[..], [Effect::Assign { token: again, .. }] if *again == token));

    bench.agent_with("w", 10, with(&[]));
    assert_eq!(bench.out.effects, [], "sent to an agent that cannot do it");
    // Nothing proves that the build before has let it go, so it ends as any assignment nobody accepts.
    assert_eq!(state(&bench, run).0, TaskState::Assigned);
    bench.wait_until(T0 + ACCEPT_MS);
    assert_eq!(state(&bench, run).0, TaskState::Ready);
    assert_eq!(bench.leader.state().limits()["x"].held, 0);
}

#[test]
fn a_feature_that_no_agent_has_is_told_before_any_limit_and_keeps_none() {
    let mut bench = mixed();
    bench.send(Input::PutFlow(taking("missing", true, 3)));
    let small = trigger(&mut bench, "missing", "k");
    bench.now += SECOND;
    let (packed, plain) = (trigger(&mut bench, "packed", "k"), trigger(&mut bench, "plain", "k"));
    let state = bench.leader.state();
    let lacks = |run| ((run, 0), Block::FeatureMissing { feature: "code".into() });
    let room = |lacking| {
        move |pool: &str, needs: &[&str]| {
            assert_eq!(pool, "p");
            if needs == ["code"] { lacking } else { Room::Free }
        }
    };
    assert_eq!(state.blocks(room(Room::Lacking)), [lacks(small), lacks(packed)].into());
    // Those that have it are full: what the state says stands, and what a pass hands out is not counted for them.
    let never = ((small, 0), Block::LimitTooSmall { limit: "x".into(), capacity: 2, weight: 3 });
    assert_eq!(state.blocks(room(Room::Full)), [never.clone()].into());
    let full = ((plain, 0), Block::LimitFull { limit: "x".into(), held: 2, capacity: 2, weight: 1 });
    assert_eq!(state.blocks(room(Room::Free)), [never, full].into(), "with room it goes out, before the other");
}

/// The server gives an agent nothing that was decided for an earlier stream of its name. Should such work still reach a
/// build that never said the feature, and that accepts it in good faith, the core does not start it.
#[test]
fn inv9_an_agent_without_the_feature_that_accepts_the_work_gets_no_start_and_the_slot_is_free_at_once() {
    let mut bench = mixed();
    bench.agent_with("w", 10, with(&["code"]));
    let run = trigger(&mut bench, "packed", "k");
    let (_, token) = bench.assigned.last().cloned().unwrap();
    bench.agent("w", 10);
    for late in [Input::Accepted { agent: "w".into(), token }, Input::AskStart { agent: "w".into(), token }] {
        bench.send(late);
        assert_eq!(bench.out.effects, [Effect::Abandon { agent: "w".into(), token }]);
        // It never ran, so nothing is left to wait for, and it costs the task no retry.
        let task = bench.leader.state().task(run, 0).unwrap();
        assert_eq!((task.state, task.user_failures, task.infra_failures), (TaskState::Ready, 0, 0));
        assert_eq!(bench.leader.state().limits()["x"].held, 0);
    }

    // The next attempt is another one, and an agent that has the feature starts it.
    bench.agent_with("new", 1, with(&["code"]));
    let (agent, next) = bench.assigned.last().cloned().unwrap();
    assert_eq!((agent.as_str(), next.attempt, next == token), ("new", 2, false));
    bench.send(Input::Accepted { agent: "w".into(), token });
    assert_eq!(bench.out.effects, [Effect::Abandon { agent: "w".into(), token }], "the first is over");
    bench.send(Input::Accepted { agent: "new".into(), token: next });
    assert_eq!(bench.out.effects, [Effect::Start { agent: "new".into(), token: next }]);
}

/// A leader from before the features may have recorded the start. That the code did not run is not certain then, so the
/// attempt keeps its slot until its lease is over, as a silent one does.
#[test]
fn inv9_an_attempt_recorded_as_running_is_not_started_without_the_feature_and_keeps_its_slot_for_its_lease() {
    let mut bench = mixed();
    bench.agent_with("w", 10, with(&["code"]));
    let run = trigger(&mut bench, "packed", "k");
    let (_, token) = bench.assigned.last().cloned().unwrap();
    bench.send(Input::Accepted { agent: "w".into(), token });
    bench.take_over_by_fold();
    let (agent, pool, attempts) = ("w".to_owned(), "p".to_owned(), vec![(token, Phase::Prepared)]);
    bench.send(Input::AgentUp { agent, pool, capacity: 10, build: Build::default(), attempts });
    bench.send(Input::AskStart { agent: "w".into(), token });
    assert_eq!(bench.out.effects, [Effect::Abandon { agent: "w".into(), token }]);
    bench.agent_with("new", 1, with(&["code"]));
    assert_eq!(state(&bench, run), (TaskState::Running, Some("w")), "given to another while it may run");
    assert_eq!(bench.leader.state().limits()["x"].held, 2);
    bench.wait_until(T0 + 5 * MINUTE + LEASE_MARGIN_MS);
    assert_eq!(state(&bench, run), (TaskState::Assigned, Some("new")));
}

/// A flow of one task that reads secret `crm`.
fn reading(id: &str, packed: bool) -> Flow {
    let image = if packed { format!("code:sha256:{}", "0".repeat(64)) } else { "local".to_owned() };
    flow(vec![task("t", json!({"secrets": ["crm"]}))], json!({"id": id, "image": image}))
}

#[test]
fn a_flow_with_secrets_is_refused_until_the_journal_may_hold_them() {
    let mut bench = Bench::new();
    let refused = Reply::Refused(Refusal::FeatureOff(Feature::Secrets));
    assert_eq!(bench.send(Input::PutFlow(reading("r", false))).reply, refused);
    assert!(bench.journal.is_empty() && bench.leader.state().flows().is_empty(), "nothing of it is recorded");
    bench.send(Input::PutFlow(taking("plain", false, 1)));
    assert_eq!(bench.out.reply, Reply::Done, "a flow without secrets needs nothing");

    bench.send(Input::EnableFeature { name: "secrets".into() });
    assert_eq!(bench.send(Input::PutFlow(reading("r", false))).reply, Reply::Done);
    assert_eq!(bench.leader.state().flows()["r"].current().unwrap().tasks()[0].secrets, ["crm"]);
}

/// The names and no more: the core has nothing else of a secret to give.
#[test]
fn a_task_with_secrets_goes_to_an_agent_that_gives_them_with_their_names() {
    let mut bench = Bench::new();
    bench.send(Input::EnableFeature { name: "secrets".into() });
    bench.send(Input::PutFlow(reading("r", false)));
    bench.send(Input::PutFlow(reading("both", true)));
    bench.agent_with("coded", 10, with(&["code"]));
    let (run, both) = (trigger(&mut bench, "r", "k"), trigger(&mut bench, "both", "k"));
    assert_eq!((state(&bench, run).0, state(&bench, both).0), (TaskState::Ready, TaskState::Ready));
    bench.agent_with("secret", 10, with(&["secrets"]));
    assert_eq!(state(&bench, run), (TaskState::Assigned, Some("secret")));
    let assigned = bench.out.effects.iter().find_map(|effect| match effect {
        Effect::Assign { work, .. } => Some(work.secrets.clone()),
        _ => None,
    });
    assert_eq!(assigned.unwrap(), ["crm"]);
    // One agent has the one feature and another the other: neither can run what needs both.
    assert_eq!(state(&bench, both).0, TaskState::Ready);
    bench.agent_with("able", 10, with(&["code", "secrets"]));
    assert_eq!(state(&bench, both), (TaskState::Assigned, Some("able")));
}

#[test]
fn what_a_task_waits_for_names_the_feature_that_is_missing() {
    let mut bench = Bench::new();
    bench.send(Input::EnableFeature { name: "secrets".into() });
    bench.send(Input::PutFlow(reading("both", true)));
    let run = trigger(&mut bench, "both", "k");
    let told = |has: &'static [&'static [&'static str]]| {
        let room = move |_: &str, needs: &[&str]| {
            if has.iter().any(|agent| needs.iter().all(|need| agent.contains(need))) {
                Room::Free
            } else {
                Room::Lacking
            }
        };
        match bench.leader.state().blocks(room).remove(&(run, 0)) {
            Some(Block::FeatureMissing { feature }) => Some(feature),
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(told(&[&["code"]]).as_deref(), Some("secrets"));
    assert_eq!(told(&[&["secrets"]]).as_deref(), Some("code"));
    assert_eq!(told(&[&["code"], &["secrets"]]).as_deref(), Some("code and secrets"), "each has one of the two");
}

#[test]
fn the_names_of_secrets_are_checked() {
    let check = |namespace: &str, secrets: serde_json::Value| {
        let base = serde_json::to_value(reading("r", false).ir()).unwrap();
        let task = task("t", json!({"secrets": secrets}));
        let ir: Ir = serde_json::from_value(merge(base, &json!({"namespace": namespace, "tasks": [task]}))).unwrap();
        Flow::new(ir).map(|_| ())
    };
    let many = |count: usize| json!((0..count).map(|n| format!("s{n}")).collect::<Vec<_>>());
    let long = |length: usize| json!(["s".repeat(length)]);
    for fine in [json!(["crm"]), json!(["a", "a-b_2"]), many(32), long(64)] {
        assert_eq!(check("n", fine), Ok(()));
    }
    for name in ["", "A", "1a", "-a", "_a", "a.b", "a/b", "a b", "\u{e9}", &"s".repeat(65)] {
        let wrong = Err(IrError::SecretName { task: "t".into(), name: name.into() });
        assert_eq!(check("n", json!([name])), wrong, "{name:?}");
    }
    assert_eq!(
        check("n", json!(["a", "b", "a"])),
        Err(IrError::DuplicateSecret { task: "t".into(), name: "a".into() })
    );
    assert_eq!(check("n", many(33)), Err(IrError::TooManySecrets("t".into())));
    // The namespace is half of where a secret is looked up, a directory's name for one.
    for namespace in ["", ".", "..", "a/b", "../n", "n\n", "\u{e9}", &"n".repeat(251)] {
        assert_eq!(check(namespace, json!(["a"])), Err(IrError::SecretNamespace(namespace.into())), "{namespace:?}");
        assert_eq!(check(namespace, json!([])), Ok(()), "a flow without secrets is as it was");
    }
}

/// Run in release: `cargo test --release -p ostro-core --locked --test features -- --ignored --nocapture`.
#[test]
#[ignore = "a measurement, for a release build"]
#[allow(clippy::disallowed_methods)] // the clock is for the measurement, not for the core
fn a_pass_over_10000_waiting_tasks_is_quick() {
    let pass = |what: &str, packed: bool, limit: u32| {
        let mut bench = Bench::new();
        let tasks = (0..100).map(|n| task(&format!("t{n}"), json!({"limits": [{"name": "x", "weight": 1}]})));
        let image = if packed { format!("code:sha256:{}", "0".repeat(64)) } else { "local".to_owned() };
        bench.send(Input::PutFlow(flow(tasks.collect(), json!({"image": image, "max_active_runs": 100}))));
        bench.limit("x", limit);
        for run in 0..100 {
            trigger(&mut bench, "f", &format!("k{run}"));
        }
        for agent in 0..100 {
            bench.agent(&format!("old{agent}"), 100);
        }
        let ready = || bench.leader.state().ready().values().map(std::collections::BTreeSet::len).sum::<usize>();
        assert_eq!(ready(), 10_000);
        let mut took: Vec<_> = (0..101)
            .map(|_| {
                let start = std::time::Instant::now();
                let out = bench.leader.decide(Input::Tick, T0);
                let took = start.elapsed();
                assert!(out.facts.is_empty());
                took
            })
            .collect();
        took.sort();
        println!("{what}: median {:?}, slowest of 101 {:?}", took[50], took[100]);
        took[50]
    };
    let lacking = pass("10,000 wait for a feature, 100 agents have room", true, 10_000);
    pass("10,000 wait for a full limit, 100 agents have room", false, 0);
    assert!(lacking < std::time::Duration::from_millis(10), "{lacking:?}");
}
