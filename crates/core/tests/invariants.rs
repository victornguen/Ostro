//! One test per invariant that the core alone is responsible for. The simulator checks the rest of them, and these
//! again, under faults.

mod rig;

use ostro_core::model::*;
use ostro_core::{Config, schedule::Schedule};
use proptest::prelude::*;
use rig::*;
use serde_json::json;

#[test]
fn inv4_a_result_counts_once_and_only_from_the_current_attempt() {
    let mut rig = Rig::with(dag(json!([{"id": "a", "retries": 1}]), json!({})), 1);
    let (key, first, worker) = rig.attempt("a", -1);
    rig.send(Event::WorkerGone { worker: worker.clone() });
    rig.worker("other", 1);
    let (_, second, other) = rig.attempt("a", -1);
    assert_ne!(first, second);

    rig.send(Event::Finished { worker: worker.clone(), key, attempt: first, outcome: ok() });
    assert_eq!(rig.output.effects, [Effect::Rejected { worker, attempt: first }]);
    assert!(rig.output.changes.is_empty());

    rig.send(Event::Finished { worker: other.clone(), key, attempt: second, outcome: failed() });
    assert_eq!(rig.output.accepted, Some(key));
    rig.send(Event::Finished { worker: other.clone(), key, attempt: second, outcome: failed() });
    assert_eq!(rig.output.effects[0], Effect::Accepted { worker: other, attempt: second }, "the agent may ask again");
    assert_eq!(rig.output.accepted, None, "but the result is not applied again");
    assert_eq!(rig.tasks[&key].try_number, 2);
}

#[test]
fn inv5_a_scheduled_run_is_created_once_across_failovers() {
    let every = json!({"schedule": Schedule::Every { ms: HOUR, anchor: T0, interval: false }, "catchup": true});
    let mut rig = Rig::new();
    rig.send(Event::PutDag(dag(json!([{"id": "a"}]), every.clone())));
    for hour in 1..=5 {
        rig.wait_until(T0 + hour * HOUR);
        rig.fail_over();
        rig.send(Event::PutDag(dag(json!([{"id": "a"}]), every.clone())));
        rig.send(Event::Tick);
    }
    let mut keys: Vec<_> = rig.runs.values().map(|run| run.run_key.clone()).collect();
    assert_eq!(keys.len(), 6);
    keys.dedup();
    assert_eq!(keys.len(), 6);
    assert_eq!(keys[0], "scheduled__2026-01-01T00:00:00+00:00");
}

#[test]
fn inv7_a_missing_worker_keeps_its_slots_until_it_is_dead_or_its_lease_ends() {
    for confirmed in [true, false] {
        let mut rig = Rig::with(dag(json!([{"id": "a"}, {"id": "b"}]), json!({})), 1);
        assert_eq!(rig.started_tasks(), ["a"]);
        rig.send(Event::WorkerCut { worker: "w".into() });
        rig.worker("other", 10);
        rig.fail_over();
        rig.worker("other", 10);
        let lease = Config::default().lease_ms;
        rig.wait_until(T0 + lease - 1);
        assert_eq!(rig.started_tasks(), ["a"], "the slot is still taken");
        if confirmed {
            rig.send(Event::WorkerGone { worker: "w".into() });
        } else {
            rig.send(Event::Heartbeat { worker: "other".into(), seq: 2 });
            rig.wait_until(T0 + lease);
        }
        assert_eq!(rig.started.len(), 2, "now the slot is free");
    }
}

#[test]
fn inv9_the_lease_outlives_the_agents_own_deadline() {
    let mut rig = Rig::with(dag(json!([{"id": "a"}]), json!({})), 1);
    rig.worker("other", 1);
    rig.now += MINUTE;
    rig.send(Event::Heartbeat { worker: "w".into(), seq: 2 });
    assert_eq!(rig.output.effects, [Effect::Heard { worker: "w".into(), seq: 2 }]);
    for seq in 2..20 {
        rig.send(Event::Heartbeat { worker: "other".into(), seq });
        rig.wait_until(rig.now + MINUTE);
        let silent_for = rig.now - (T0 + MINUTE);
        // The agent stops its tasks 10 minutes after the heartbeat; two more are the safety margin.
        assert_eq!(rig.started.len(), if silent_for < 12 * MINUTE { 1 } else { 2 }, "after {silent_for} ms");
    }
    rig.send(Event::Heartbeat { worker: "w".into(), seq: 2 });
    assert_eq!(rig.output.effects, [Effect::Reconnect { worker: "w".into() }]);
}

#[test]
fn inv10_the_same_events_at_the_same_times_give_the_same_result() {
    let play = || {
        let tasks = json!([{"id": "a", "retries": 2, "retry_delay_ms": 1000}, {"id": "b", "after": ["a"]}]);
        let mut rig = Rig::with(dag(tasks, json!({})), 1);
        rig.finish("a", failed());
        rig.wait_until(T0 + HOUR);
        rig.finish("a", ok());
        (rig.runs, rig.tasks, rig.started)
    };
    let first = play();
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert_eq!(first, play());
}

#[derive(Debug, Clone)]
enum Step {
    Wait(i64),
    Trigger(u8),
    Up {
        worker: u8,
        capacity: u32,
        forget: bool,
    },
    Cut(u8),
    Gone(u8),
    Beat(u8),
    /// Finishes the nth started attempt, which may be over, lost or finished already.
    Finish(prop::sample::Index, Outcome),
    Started(prop::sample::Index),
    Slots(u32),
    Pause(bool),
    FailOver,
}

fn outcome() -> impl Strategy<Value = Outcome> {
    let skip =
        prop::sample::subsequence(vec![("b".to_owned(), -1), ("c".to_owned(), 1), ("nobody".to_owned(), 7)], 0..3);
    prop_oneof![
        4 => (prop::option::of(0u32..4), skip).prop_map(|(length, skip)| Outcome::Success { length, skip }),
        1 => Just(Outcome::Skipped),
        2 => (any::<bool>(), prop::option::of(-5i64..5000)).prop_map(|(retry, delay_ms)| Outcome::Failed { retry, delay_ms }),
        1 => (-5000i64..5000).prop_map(|at| Outcome::Reschedule { at: T0 + at }),
        1 => Just(Outcome::Lost),
    ]
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        3 => (0i64..20 * MINUTE).prop_map(Step::Wait),
        2 => (0u8..5).prop_map(Step::Trigger),
        3 => (0u8..3, 0u32..4, any::<bool>()).prop_map(|(worker, capacity, forget)| Step::Up { worker, capacity, forget }),
        1 => (0u8..3).prop_map(Step::Cut),
        1 => (0u8..3).prop_map(Step::Gone),
        1 => (0u8..3).prop_map(Step::Beat),
        8 => (any::<prop::sample::Index>(), outcome()).prop_map(|(n, outcome)| Step::Finish(n, outcome)),
        2 => any::<prop::sample::Index>().prop_map(Step::Started),
        1 => (0u32..4).prop_map(Step::Slots),
        1 => any::<bool>().prop_map(Step::Pause),
        1 => Just(Step::FailOver),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 512, ..ProptestConfig::default() })]

    #[test]
    fn inv6_rebuilt_state_equals_live_state_after_any_events(steps in prop::collection::vec(step(), 1..60)) {
        let tasks = json!([
            {"id": "a", "retries": 1, "retry_delay_ms": 1000, "setup": true},
            {"id": "b", "after": ["a"], "expand": [{"task": "a"}], "pool_slots": 2, "priority": 2, "setups": ["a"]},
            {"id": "c", "after": ["a", "b"], "expand": [{"literal": 2}], "trigger_rule": "all_done", "retries": 1},
            {"id": "d", "after": ["c"], "trigger_rule": "none_failed_min_one_success"},
            {"id": "z", "after": ["a", "d"], "teardown": true, "trigger_rule": "all_done_setup_success", "scope": ["b", "c", "d"]},
        ]);
        let every = Schedule::Every { ms: 7 * MINUTE, anchor: T0, interval: true };
        let mut rig = Rig::new();
        rig.send(Event::PutPool(PoolRow { name: "p".into(), slots: 3 }));
        rig.send(Event::PutDag(dag(tasks, json!({"schedule": every, "max_active_runs": 2, "max_active_tasks": 3}))));
        let mut most_slots = 3;
        for (seq, step) in (2..).zip(steps) {
            let name = |n: u8| format!("w{n}");
            match step {
                Step::Wait(ms) => rig.wait_until(rig.now + ms),
                Step::Trigger(n) => rig.trigger(&format!("manual{n}")),
                Step::Up { worker, capacity, forget } => {
                    let running = rig.started.iter().map(|s| s.attempt).filter(|_| !forget).collect();
                    rig.send(Event::WorkerUp { worker: name(worker), group: "default".into(), capacity, seq, known: running });
                }
                Step::Cut(n) => rig.send(Event::WorkerCut { worker: name(n) }),
                Step::Gone(n) => rig.send(Event::WorkerGone { worker: name(n) }),
                Step::Beat(n) => rig.send(Event::Heartbeat { worker: name(n), seq }),
                Step::Finish(n, outcome) if !rig.started.is_empty() => {
                    let start = n.get(&rig.started).clone();
                    rig.send(Event::Finished { worker: name(0), key: start.key, attempt: start.attempt, outcome });
                }
                Step::Started(n) if !rig.started.is_empty() => {
                    let start = n.get(&rig.started).clone();
                    rig.send(Event::Started { key: start.key, attempt: start.attempt });
                }
                Step::Finish(..) | Step::Started(_) => {}
                Step::Slots(slots) => {
                    most_slots = most_slots.max(slots);
                    rig.send(Event::PutPool(PoolRow { name: "p".into(), slots }));
                }
                Step::Pause(paused) => rig.send(Event::PauseDag { dag_id: "d".into(), paused }),
                Step::FailOver => rig.fail_over(),
            }
            prop_assert_eq!(rig.core.snapshot(), rig.rebuild(99).snapshot());
            let running = rig.tasks.values().filter(|t| t.state == TaskState::Running);
            let used: u32 = running.map(|t| if t.key.task == 1 { 2 } else { 1 }).sum();
            prop_assert!(used <= most_slots, "invariant 7: {used} slots in use");
            let active = rig.runs.values().filter(|r| r.state == RunState::Running).count();
            prop_assert!(active <= 2, "max_active_runs");
        }
    }
}
