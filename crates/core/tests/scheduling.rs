//! What authors of DAGs rely on. Trigger rules and cron are tested against Airflow in `airflow_oracle.rs`.

mod rig;

use ostro_core::graph::{Dag, GraphError};
use ostro_core::model::TaskState::*;
use ostro_core::model::*;
use ostro_core::schedule::{Planned, Schedule, Slot, TIMES};
use rig::*;
use serde_json::json;

#[test]
fn tasks_follow_their_dependencies_and_leaves_decide_the_run() {
    let tasks = json!([{"id": "a"}, {"id": "b", "after": ["a"]}, {"id": "c", "after": ["a"]},
                       {"id": "d", "after": ["b", "c"], "trigger_rule": "all_done"}]);
    let mut rig = Rig::with(dag(tasks, json!({})), 9);
    assert_eq!(rig.started_tasks(), ["a"]);
    rig.finish("a", ok());
    assert_eq!(rig.started_tasks(), ["a", "b", "c"]);
    rig.finish("b", failed());
    assert_eq!(rig.started.len(), 3);
    rig.finish("c", ok());
    rig.finish("d", ok());
    assert_eq!(rig.run_state(), RunState::Success, "the failure of b was handled by d");
}

#[test]
fn a_failure_reaches_the_leaves() {
    let tasks = json!([{"id": "a"}, {"id": "b", "after": ["a"]}, {"id": "c", "after": ["b"]}]);
    let mut rig = Rig::with(dag(tasks, json!({})), 9);
    rig.finish("a", failed());
    assert_eq!(rig.states(), [(0, -1, Failed), (1, -1, UpstreamFailed), (2, -1, UpstreamFailed)]);
    assert_eq!(rig.run_state(), RunState::Failed);
}

#[test]
fn retries_wait_longer_each_time_up_to_the_maximum() {
    let tasks = json!([{"id": "a", "retries": 3, "retry_delay_ms": 60_000, "retry_backoff": 2.0, "max_retry_delay_ms": 200_000}]);
    let mut rig = Rig::with(dag(tasks, json!({})), 9);
    for (delay, try_number) in [(60_000, 2), (120_000, 3), (200_000, 4)] {
        rig.finish("a", failed());
        rig.wait_until(rig.now + delay - 1);
        let count = rig.started.len();
        rig.send(Event::Heartbeat { worker: "w".into(), seq: 1 + try_number as u64 });
        rig.wait_until(rig.now + 1);
        assert_eq!(rig.started.len(), count + 1);
        assert_eq!(rig.started.last().unwrap().try_number, try_number);
    }
    rig.finish("a", failed());
    assert_eq!(rig.run_state(), RunState::Failed);

    let mut rig = Rig::with(dag(json!([{"id": "a", "retries": 3}]), json!({})), 9);
    rig.finish("a", Outcome::Failed { retry: false, delay_ms: None });
    assert_eq!(rig.run_state(), RunState::Failed, "AirflowFailException forbids retries");
}

#[test]
fn a_rescheduled_sensor_frees_its_slot_and_keeps_its_try() {
    let mut rig = Rig::with(dag(json!([{"id": "a"}, {"id": "b"}]), json!({})), 1);
    let (key, attempt, _) = rig.attempt("a", -1);
    rig.send(Event::Started { key, attempt });
    rig.finish("a", Outcome::Reschedule { at: T0 + MINUTE });
    assert_eq!(rig.started_tasks(), ["a", "b"]);
    rig.finish("b", ok());
    rig.wait_until(T0 + MINUTE);
    let again = rig.started.last().unwrap();
    assert_eq!((again.try_number, again.reschedules, again.try_started_at), (1, 1, Some(T0)));
}

#[test]
fn higher_priority_first_then_the_longest_waiting() {
    let tasks = json!([{"id": "low"}, {"id": "high", "priority": 5}, {"id": "middle", "priority": 2}]);
    let mut rig = Rig::new();
    rig.send(Event::PutPool(PoolRow { name: "p".into(), slots: 1 }));
    rig.send(Event::PutDag(dag(tasks, json!({}))));
    rig.trigger("one");
    rig.now += SECOND;
    rig.trigger("two");
    rig.worker("w", 9);
    for _ in 0..5 {
        let last = rig.started.last().unwrap().clone();
        rig.send(Event::Finished { worker: "w".into(), key: last.key, attempt: last.attempt, outcome: ok() });
    }
    assert_eq!(rig.started_tasks(), ["high", "high", "middle", "middle", "low", "low"]);
    assert!(rig.started[0].key.run < rig.started[1].key.run);
}

#[test]
fn a_large_task_is_not_starved_by_small_ones() {
    let tasks = json!([{"id": "small"}, {"id": "large", "pool_slots": 2, "priority": 2, "after": ["small"]}, {"id": "other", "after": ["small"]}]);
    let mut rig = Rig::with(dag(tasks, json!({})), 2);
    rig.trigger("two");
    rig.finish("small", ok());
    assert_eq!(rig.started_tasks(), ["small", "small"], "large waits for two free slots and nobody overtakes it");
}

#[test]
fn a_mapped_task_runs_once_per_item() {
    let tasks = json!([{"id": "list"}, {"id": "each", "after": ["list"], "expand": [{"task": "list"}]},
                       {"id": "sum", "after": ["each"]}]);
    let list = |length| Outcome::Success { length, skip: vec![] };
    let mut rig = Rig::with(dag(tasks.clone(), json!({})), 9);
    rig.finish("list", list(Some(3)));
    assert_eq!(rig.started_tasks(), ["list", "each", "each", "each"]);
    for map in 0..3 {
        assert_eq!(rig.started.len(), 4, "sum waits for all of them");
        rig.finish_mapped("each", map, ok());
    }
    rig.finish("sum", ok());
    assert_eq!(rig.run_state(), RunState::Success);

    let mut rig = Rig::with(dag(tasks.clone(), json!({})), 9);
    rig.finish("list", list(Some(0)));
    assert_eq!(rig.states(), [(0, -1, Success), (1, -1, Skipped), (2, -1, Skipped)]);

    let mut rig = Rig::with(dag(tasks, json!({})), 9);
    rig.finish("list", list(None));
    assert_eq!(rig.states()[1].2, UpstreamFailed, "what was returned is not a list");
}

#[test]
fn a_branch_skips_what_it_did_not_choose() {
    let tasks = json!([{"id": "branch"}, {"id": "left", "after": ["branch"]}, {"id": "right", "after": ["branch"]},
                       {"id": "end", "after": ["left", "right"], "trigger_rule": "none_failed_min_one_success"}]);
    let mut rig = Rig::with(dag(tasks, json!({})), 9);
    rig.finish("branch", Outcome::Success { length: None, skip: vec![("right".into(), -1)] });
    rig.finish("left", ok());
    rig.finish("end", ok());
    assert_eq!(rig.started_tasks(), ["branch", "left", "end"]);
    assert_eq!(rig.run_state(), RunState::Success);
}

#[test]
fn a_teardown_runs_after_failures_and_does_not_decide_the_run() {
    let tasks = json!([
        {"id": "create", "setup": true},
        {"id": "work", "after": ["create"], "setups": ["create"]},
        {"id": "more", "after": ["work"], "setups": ["create"]},
        {"id": "drop", "after": ["create", "work"], "teardown": true, "trigger_rule": "all_done_setup_success", "scope": ["work", "more"]},
    ]);
    let mut rig = Rig::with(dag(tasks.clone(), json!({})), 9);
    rig.finish("create", ok());
    rig.finish("work", ok());
    assert_eq!(rig.started_tasks(), ["create", "work", "more"], "drop waits for everything that uses the resource");
    rig.finish("more", failed());
    rig.finish("drop", ok());
    assert_eq!(rig.run_state(), RunState::Failed, "a successful teardown does not hide the failure");

    let mut rig = Rig::with(dag(tasks, json!({})), 9);
    rig.finish("create", failed());
    assert_eq!(rig.started_tasks(), ["create"], "nothing was set up, so there is nothing to tear down");
}

#[test]
fn run_and_task_limits_hold() {
    let tasks = json!([{"id": "a"}, {"id": "b"}, {"id": "c"}]);
    let mut rig = Rig::with(dag(tasks, json!({"max_active_runs": 1, "max_active_tasks": 2})), 9);
    rig.trigger("two");
    assert_eq!(rig.started.len(), 2);
    assert_eq!(rig.run_state(), RunState::Queued);
    rig.finish("a", ok());
    assert_eq!(rig.started_tasks(), ["a", "b", "c"]);
    rig.finish("b", ok());
    rig.finish("c", ok());
    assert_eq!(rig.run_state(), RunState::Running, "the next run starts when the first is over");
}

#[test]
fn a_full_pool_does_not_hold_back_the_rest_of_the_run() {
    let tasks = json!([{"id": "a", "priority": 3}, {"id": "b", "priority": 3}, {"id": "c", "priority": 3}, {"id": "free", "pool": "q"}]);
    let mut rig = Rig::new();
    rig.send(Event::PutPool(PoolRow { name: "p".into(), slots: 1 }));
    rig.send(Event::PutPool(PoolRow { name: "q".into(), slots: 1 }));
    rig.worker("w", 9);
    rig.send(Event::PutDag(dag(tasks, json!({"max_active_tasks": 2}))));
    rig.trigger("one");
    assert_eq!(rig.started_tasks(), ["a", "free"]);
}

#[test]
fn a_task_that_keeps_killing_its_worker_is_given_up() {
    let mut rig = Rig::with(dag(json!([{"id": "a"}]), json!({})), 9);
    for n in 0..3 {
        assert_eq!(rig.started.len(), n + 1);
        let (_, _, worker) = rig.attempt("a", -1);
        rig.send(Event::WorkerGone { worker });
        rig.worker(&format!("w{n}"), 1);
    }
    assert_eq!(rig.run_state(), RunState::Failed);
    assert_eq!(rig.started.len(), 3);
}

#[test]
fn catchup_makes_up_for_every_missed_run_and_no_catchup_only_for_the_latest() {
    for (catchup, expected) in [(true, vec![0, 1, 2, 3]), (false, vec![3])] {
        let schedule = Schedule::Every { ms: HOUR, anchor: T0, interval: false };
        let mut rig = Rig::new();
        rig.now = T0 + 3 * HOUR + MINUTE;
        rig.send(Event::PutDag(dag(json!([{"id": "a"}]), json!({"schedule": schedule, "catchup": catchup}))));
        let hours: Vec<_> = rig.runs.values().map(|run| (run.run_after - T0) / HOUR).collect();
        assert_eq!(hours, expected);
        assert_eq!(rig.core.next_wakeup(), Some(T0 + 4 * HOUR));
    }
}

#[test]
fn a_new_version_applies_to_new_runs_only() {
    let mut rig = Rig::with(dag(json!([{"id": "a"}, {"id": "b", "after": ["a"]}]), json!({})), 9);
    rig.send(Event::PutDag(dag(json!([{"id": "x"}]), json!({}))));
    rig.trigger("two");
    rig.finish("a", ok());
    rig.finish("b", ok());
    assert_eq!(rig.started_tasks(), ["a", "x", "b"]);
    let versions: Vec<_> = rig.runs.values().map(|run| &run.version).collect();
    assert_ne!(versions[0], versions[1]);
}

#[test]
fn no_run_starts_while_a_dag_is_paused() {
    let schedule = Schedule::Every { ms: HOUR, anchor: T0, interval: false };
    let mut rig = Rig::new();
    rig.send(Event::PutDag(dag(json!([{"id": "a"}]), json!({"schedule": schedule}))));
    rig.send(Event::PauseDag { dag_id: "d".into(), paused: true });
    let before = rig.runs.len();
    rig.wait_until(T0 + 10 * HOUR);
    assert_eq!(rig.runs.len(), before);
    rig.send(Event::PauseDag { dag_id: "d".into(), paused: false });
    assert_eq!(rig.runs.len(), before + 1, "only the latest missed run");
}

#[test]
fn a_manual_run_cannot_take_the_key_of_a_scheduled_one() {
    let mut rig = Rig::with(dag(json!([{"id": "a"}]), json!({})), 9);
    rig.trigger("scheduled__2026-01-01T01:00:00+00:00");
    assert_eq!(rig.runs.len(), 1);
    assert_eq!(rig.output.created, None);
}

#[test]
fn catching_up_on_years_does_not_block_the_core() {
    let schedule = Schedule::Every { ms: MINUTE, anchor: T0, interval: false };
    let mut rig = Rig::new();
    rig.now = T0 + 3000 * MINUTE;
    rig.send(Event::PutDag(dag(json!([]), json!({"schedule": schedule, "catchup": true}))));
    assert_eq!(rig.runs.len(), 1000);
    rig.wait_until(rig.now);
    assert_eq!(rig.runs.len(), 3001, "the rest follows in the next batches");
}

#[test]
fn slot_numbers_cannot_overflow() {
    let mut rig = Rig::with(dag(json!([{"id": "a"}, {"id": "b", "pool_slots": u32::MAX}]), json!({})), u32::MAX);
    assert_eq!(rig.started_tasks(), ["a"]);
    rig.finish("a", ok());
    assert_eq!(rig.started_tasks(), ["a", "b"]);
}

#[test]
fn a_task_cannot_ask_for_a_time_that_does_not_exist() {
    let mut rig = Rig::with(dag(json!([{"id": "a", "retries": 1}, {"id": "b"}, {"id": "c"}]), json!({})), 9);
    rig.finish("a", Outcome::Failed { retry: true, delay_ms: Some(i64::MAX) });
    rig.finish("b", Outcome::Reschedule { at: i64::MAX });
    rig.finish("c", Outcome::Reschedule { at: i64::MIN });
    let last = rig.now + 11 * 366 * 24 * HOUR;
    let wakes: Vec<_> = rig.tasks.values().filter_map(|task| task.wake_at).collect();
    assert!(wakes.iter().all(|at| (T0..last).contains(at)), "{wakes:?}");
}

fn planned(at: Ms) -> Planned {
    Planned { at, logical: at - HOUR, interval_start: at - HOUR, interval_end: at }
}

#[test]
fn a_custom_timetable_decides_what_its_runs_cover() {
    let runs = vec![planned(T0 + HOUR), planned(T0 + 5 * HOUR)];
    let schedule = Schedule::Dates { runs: runs.clone() };
    assert_eq!(schedule.after(T0 + HOUR), Some(T0 + 5 * HOUR));
    assert_eq!(schedule.after(T0 + 5 * HOUR), None);
    let covers = Slot { logical: T0 + 4 * HOUR, interval_start: T0 + 4 * HOUR, interval_end: T0 + 5 * HOUR };
    assert_eq!(schedule.slot(T0 + 5 * HOUR), covers);
    assert!(Schedule::Dates { runs: runs.into_iter().rev().collect() }.validate().is_err());

    let mut rig = Rig::new();
    rig.now = T0 + 6 * HOUR;
    rig.send(Event::PutDag(dag(json!([{"id": "a"}]), json!({"schedule": schedule, "catchup": true}))));
    let logical: Vec<_> = rig.runs.values().map(|run| run.logical_at).collect();
    assert_eq!(logical, [Some(T0), Some(T0 + 4 * HOUR)], "the first one starts right at the start date");
}

#[test]
fn a_graph_cannot_leave_the_calendar_or_its_bundle() {
    let with = |change: fn(&mut ostro_core::graph::Graph)| {
        let mut graph = dag(json!([{"id": "a"}]), json!({})).graph.clone();
        change(&mut graph);
        Dag::new(graph, "1".into())
    };
    for file in ["", "/etc/passwd", "../d.py", "a/../../d.py"] {
        let mut graph = dag(json!([{"id": "a"}]), json!({})).graph.clone();
        graph.file = file.into();
        assert!(matches!(Dag::new(graph, "1".into()), Err(GraphError::File(_))), "{file}");
    }
    assert!(with(|graph| graph.file = "team/d.py".into()).is_ok());
    assert!(with(|graph| graph.start_ms = Some(i64::MIN)).is_err());
    assert!(with(|graph| graph.end_ms = Some(i64::MAX)).is_err());
    assert!(with(|graph| graph.schedule = Some(Schedule::Every { ms: i64::MAX, anchor: 0, interval: true })).is_err());
    assert!(
        with(|graph| graph.schedule = Some(Schedule::Every { ms: 1000, anchor: i64::MIN, interval: true })).is_err()
    );
    assert!(with(|graph| graph.schedule = Some(Schedule::Dates { runs: vec![planned(i64::MAX)] })).is_err());
    let yearly = Schedule::Cron { expression: "0 0 1 1 *".into(), tz: "UTC".into(), interval: false };
    assert_eq!(yearly.after(*TIMES.end()), None, "dates end before the calendar does");
}
