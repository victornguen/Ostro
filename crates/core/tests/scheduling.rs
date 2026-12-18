//! What authors of DAGs rely on. Trigger rules and cron are tested against Airflow in `airflow_oracle.rs`.

mod rig;

use ostro_core::graph::{Dag, GraphError};
use ostro_core::model::TaskState::*;
use ostro_core::model::*;
use ostro_core::schedule::{Planned, Schedule, Slot, TIMES};
use ostro_core::{Config, Core};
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

#[test]
fn a_graph_of_65536_tasks_is_refused() {
    let mut graph = dag(json!([{"id": "a"}]), json!({})).graph.clone();
    let task = graph.tasks[0].clone();
    graph.tasks = (0..=u16::MAX).map(|n| ostro_core::graph::Task { id: format!("t{n}"), ..task.clone() }).collect();
    assert!(matches!(Dag::new(graph, "1".into()), Err(GraphError::TooLarge)), "task positions are u16");
}

#[test]
fn a_new_schedule_keeps_to_the_start_and_end_dates() {
    let hourly = Schedule::Every { ms: HOUR, anchor: T0, interval: false };
    let half_hourly = Schedule::Every { ms: 30 * MINUTE, anchor: T0, interval: false };
    let later = T0 + 10 * HOUR;
    for (first, second) in [(&hourly, &half_hourly), (&hourly, &hourly)] {
        let mut rig = Rig::new();
        rig.send(Event::PutDag(dag(json!([{"id": "a"}]), json!({"schedule": first}))));
        rig.send(Event::PutDag(dag(json!([{"id": "a"}]), json!({"schedule": second, "start_ms": later}))));
        rig.wait_until(later - 1);
        let created: Vec<_> = rig.runs.values().map(|run| run.run_after).collect();
        assert_eq!(created, [T0], "{second:?}: nothing new before the start date");
        rig.wait_until(later);
        assert_eq!(rig.runs.values().last().unwrap().logical_at, Some(later));
    }
    let mut rig = Rig::new();
    rig.now = T0 + 5 * MINUTE;
    rig.send(Event::PutDag(dag(json!([{"id": "a"}]), json!({"schedule": hourly}))));
    rig.send(Event::PutDag(dag(json!([{"id": "a"}]), json!({"schedule": half_hourly, "end_ms": T0 + 10 * MINUTE}))));
    assert_eq!(rig.dag_row("d").next_run_at, None, "no run is due after the end date");
}

#[test]
fn a_journal_without_the_time_a_state_needs_is_refused() {
    let tasks = json!([{"id": "a", "retries": 1, "retry_delay_ms": 60_000}, {"id": "b"}, {"id": "c"}]);
    let mut rig = Rig::with(dag(tasks, json!({})), 1);
    rig.finish("a", failed());
    for state in [Ready, Sleeping] {
        let mut rows = rig.rows();
        let row = rows.tasks.iter_mut().find(|row| row.state == state).unwrap();
        (row.ready_at, row.wake_at) = (None, None);
        assert!(Core::restore(2, Config::default(), rows, rig.now).is_err(), "a {state:?} row without its time");
    }
}

// The mapped-task answers below were recorded from Airflow 3.4.1 with `dag.test()` and, where a test needs a
// moment that `dag.test()` cannot stop at, with one call of the scheduler's `DagRun.update_state`. A mapped task
// whose trigger rule fires before the length it is mapped over is known fails as upstream_failed
// (`TaskInstance.expand_mapped_task`, "Cannot expand ...; missing upstream values"); it is not checked again.

#[test]
fn always_over_a_tasks_result_is_refused_as_airflow_refuses_it() {
    // Airflow: "Task-generated mapping within a task using 'expand' is not allowed with trigger rule 'always'".
    let mut graph = dag(json!([{"id": "list"}, {"id": "each", "after": ["list"]}]), json!({})).graph.clone();
    graph.tasks[1].trigger_rule = ostro_core::trigger::TriggerRule::Always;
    graph.tasks[1].expand = Some(vec![ostro_core::graph::Length::Task("list".into())]);
    assert!(matches!(Dag::new(graph.clone(), "1".into()), Err(GraphError::Always(_))));
    graph.tasks[1].expand = Some(vec![ostro_core::graph::Length::Literal(2)]);
    assert!(Dag::new(graph, "1".into()).is_ok(), "a literal length is known when the run starts");
}

#[test]
fn one_success_before_the_list_exists_fails_upstream_as_in_airflow() {
    // Airflow, `start >> list`, `other` a root, `each` one_success mapped over `list`: other succeeds first, then
    // each[-1] is upstream_failed whether list then succeeds, fails or is skipped.
    let tasks = json!([{"id": "start"}, {"id": "other"}, {"id": "list", "after": ["start"]},
                       {"id": "each", "after": ["list", "other"], "trigger_rule": "one_success", "expand": [{"task": "list"}]}]);
    for outcome in [Outcome::Success { length: Some(3), skip: vec![] }, failed(), Outcome::Skipped] {
        let mut rig = Rig::with(dag(tasks.clone(), json!({})), 9);
        rig.finish("other", ok());
        rig.finish("start", ok());
        rig.finish("list", outcome);
        assert_eq!(rig.states()[3], (3, -1, UpstreamFailed));
        assert_eq!(rig.run_state(), RunState::Failed);
    }
}

#[test]
fn a_task_mapped_over_a_mapped_task_waits_for_all_of_its_instances() {
    // Airflow, `first` mapped over [1, 2, 3], `second` mapped over first's results:
    //   all succeed                          -> second[0..3] success, run success
    //   first[1] fails, second all_done      -> second[0..2] success, run success
    //   first[1] skipped, second all_done    -> second[0..2] success, run success
    //   first[1] fails, second all_success   -> second[-1] upstream_failed, run failed
    // Not reproduced: when first[1] succeeds but returns None, Airflow pushes no value and makes only second[0..2].
    // The core counts successful instances, because agents do not report whether a mapped instance returned a value.
    let tasks = |rule: &str| {
        json!([{"id": "first", "expand": [{"literal": 3}]},
               {"id": "second", "after": ["first"], "trigger_rule": rule, "expand": [{"task": "first"}]}])
    };
    for (rule, middle, instances, run) in [
        ("all_success", ok(), 3, RunState::Success),
        ("all_done", Outcome::Failed { retry: false, delay_ms: None }, 2, RunState::Success),
        ("all_done", Outcome::Skipped, 2, RunState::Success),
    ] {
        let mut rig = Rig::with(dag(tasks(rule), json!({})), 9);
        for (map, outcome) in [(0, ok()), (1, middle.clone()), (2, ok())] {
            rig.finish_mapped("first", map, outcome);
        }
        for map in 0..instances {
            rig.finish_mapped("second", map, ok());
        }
        let second: Vec<_> = rig.states().into_iter().filter(|(task, ..)| *task == 1).collect();
        assert_eq!(second.len(), instances as usize + 1, "{rule} {middle:?}: {second:?}");
        assert_eq!(rig.run_state(), run, "{rule} {middle:?}");
    }
    let mut rig = Rig::with(dag(tasks("all_success"), json!({})), 9);
    rig.finish_mapped("first", 1, Outcome::Failed { retry: false, delay_ms: None });
    rig.finish_mapped("first", 0, ok());
    rig.finish_mapped("first", 2, ok());
    assert!(rig.states().contains(&(1, -1, UpstreamFailed)));
    assert_eq!(rig.run_state(), RunState::Failed);
}

#[test]
fn one_success_over_a_mapped_task_that_is_not_finished_fails_upstream_as_in_airflow() {
    // Airflow, `first` mapped over [1, 2, 3], `second` one_success mapped over first's results, first[0] success and
    // first[1], first[2] still running: one scheduling decision makes second[-1] upstream_failed.
    // Airflow, the same with `start >> first` and a root `other >> second`: other succeeds while first is not
    // expanded yet, and second[-1] ends upstream_failed although every instance of first succeeds later.
    let tasks = json!([{"id": "first", "expand": [{"literal": 3}]},
                       {"id": "second", "after": ["first"], "trigger_rule": "one_success", "expand": [{"task": "first"}]}]);
    let mut rig = Rig::with(dag(tasks, json!({})), 9);
    rig.finish_mapped("first", 0, ok());
    assert!(rig.states().contains(&(1, -1, UpstreamFailed)), "{:?}", rig.states());
    assert_eq!(rig.started_tasks(), ["first", "first", "first"]);

    let tasks = json!([{"id": "start"}, {"id": "other"},
                       {"id": "first", "after": ["start"], "expand": [{"literal": 3}]},
                       {"id": "second", "after": ["first", "other"], "trigger_rule": "one_success", "expand": [{"task": "first"}]}]);
    let mut rig = Rig::with(dag(tasks, json!({})), 9);
    rig.finish("other", ok());
    assert!(rig.states().contains(&(3, -1, UpstreamFailed)), "{:?}", rig.states());
}

#[test]
fn a_paused_dag_starts_nothing_new_and_lets_running_tasks_finish() {
    // As Airflow 3.4.1's scheduler does: DagRun.get_queued_dag_runs_to_set_running and
    // SchedulerJobRunner._executable_task_instances_to_queued skip paused DAGs.
    let mut rig = Rig::with(dag(json!([{"id": "a"}, {"id": "b", "after": ["a"]}]), json!({})), 9);
    rig.send(Event::PauseDag { dag_id: "d".into(), paused: true });
    rig.finish("a", ok());
    assert!(rig.output.accepted.is_some(), "a task that was running finishes");
    rig.trigger("two");
    assert_eq!(rig.started_tasks(), ["a"], "b of the running run and the new run wait");
    let states: Vec<_> = rig.runs.values().map(|run| run.state).collect();
    assert_eq!(states, [RunState::Running, RunState::Queued]);
    rig.send(Event::PauseDag { dag_id: "d".into(), paused: false });
    assert_eq!(rig.started_tasks(), ["a", "b", "a"]);
}

#[test]
fn a_paused_dag_does_not_hold_up_another_dag_in_the_same_pool() {
    let mut rig = Rig::new();
    rig.send(Event::PutPool(PoolRow { name: "p".into(), slots: 1 }));
    rig.send(Event::PutDag(dag(json!([{"id": "a"}, {"id": "b", "after": ["a"], "priority": 9}]), json!({}))));
    rig.send(Event::PutDag(dag(json!([{"id": "other"}]), json!({"dag_id": "e"}))));
    rig.worker("w", 9);
    rig.trigger("one");
    rig.send(Event::PauseDag { dag_id: "d".into(), paused: true });
    rig.finish("a", ok());
    rig.send(Event::Trigger { dag_id: "e".into(), run_key: "one".into(), logical_at: None, conf: json!({}) });
    assert_eq!(rig.started_tasks(), ["a", "other"]);
}
