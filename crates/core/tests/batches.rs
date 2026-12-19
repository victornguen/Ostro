//! No decision records more facts than one journal batch holds. Work past that bound waits for the next decision,
//! which the leader asks for at once; the bench checks the size of every output.

mod bench;

use bench::*;
use ostro_core::fact::RunEnd;
use ostro_core::ir::{Flow, IrError, MAX_TASKS};
use ostro_core::leader::{ACCEPT_MS, Input, MAX_FACTS};
use ostro_core::schedule::Schedule;
use ostro_core::state::TaskState;
use serde_json::json;

/// `n` tasks that wait for nothing.
fn wide(n: usize, extra: serde_json::Value) -> Flow {
    let tasks = (0..n).map(|i| task(&format!("t{i}"), json!({}))).collect();
    flow(tasks, merge(json!({"max_active_tasks": n}), &extra))
}

fn count(bench: &Bench, run: i64, state: TaskState) -> usize {
    bench.leader.state().run(run).map_or(0, |row| row.tasks.iter().filter(|t| t.state == state).count())
}

#[test]
fn a_flow_has_at_most_max_tasks() {
    let mut ir = wide(1, json!({})).ir().clone();
    let one = ir.tasks[0].clone();
    let tasks = |n: usize| (0..n).map(|i| ostro_core::ir::TaskIr { id: format!("t{i}"), ..one.clone() }).collect();
    ir.tasks = tasks(MAX_TASKS);
    assert!(Flow::new(ir.clone()).is_ok());
    ir.tasks = tasks(MAX_TASKS + 1);
    assert_eq!(Flow::new(ir), Err(IrError::TooLarge));
}

#[test]
fn dispatch_stops_at_a_full_batch_and_goes_on_at_once() {
    let mut bench = Bench::with(wide(MAX_TASKS, json!({})));
    bench.agent("big", 10 * MAX_TASKS as u32);
    let run = bench.trigger("k");
    assert_eq!(bench.out.facts.len(), MAX_FACTS, "the batch is filled");
    assert_eq!(bench.leader.next_wakeup(), Some(bench.now), "the rest is due at once");
    bench.wait_until(bench.now);
    assert_eq!(count(&bench, run, TaskState::Assigned), MAX_TASKS);
}

#[test]
fn due_timers_wait_for_room_in_the_next_batch() {
    // Each due time creates and starts a run with every task ready: three of them do not fit one batch.
    let hourly = Schedule::Every { ms: HOUR, anchor: T0, interval: false };
    let extra = json!({"schedule": hourly, "catch_up": {"all": {"window_ms": 24 * HOUR}}});
    let mut bench = Bench::with(wide(MAX_TASKS, extra));
    bench.send(Input::AgentCut { agent: "w".into() });
    bench.now = T0 + 3 * HOUR + 30 * MINUTE;
    bench.send(Input::Tick);
    assert_eq!(bench.leader.state().runs().len(), 1);
    assert!(bench.leader.next_wakeup().is_some_and(|at| at <= bench.now), "the rest is due at once");
    bench.wait_until(bench.now);
    let runs = bench.leader.state().runs();
    assert_eq!(runs.len(), 3);
    for run in runs.keys() {
        assert_eq!(count(&bench, *run, TaskState::Ready), MAX_TASKS);
    }
}

#[test]
fn an_agent_gone_with_more_than_a_batch_is_lost_over_several() {
    let mut bench = Bench::with(wide(MAX_TASKS, json!({})));
    bench.send(Input::AgentCut { agent: "w".into() });
    let runs = [bench.trigger("one"), bench.trigger("two")];
    bench.agent("big", 2 * MAX_TASKS as u32);
    bench.wait_until(bench.now);
    assert!(runs.iter().all(|&run| count(&bench, run, TaskState::Assigned) == MAX_TASKS));
    bench.send(Input::AgentGone { agent: "big".into() });
    assert!(bench.leader.next_wakeup() == Some(bench.now), "the rest is lost at once");
    bench.wait_until(bench.now);
    assert!(runs.iter().all(|&run| count(&bench, run, TaskState::Ready) == MAX_TASKS));
}

#[test]
fn losses_carried_past_a_takeover_end_at_their_deadlines() {
    let mut bench = Bench::with(wide(MAX_TASKS, json!({})));
    bench.send(Input::AgentCut { agent: "w".into() });
    let runs = [bench.trigger("one"), bench.trigger("two")];
    bench.agent("big", 2 * MAX_TASKS as u32);
    bench.wait_until(bench.now);
    bench.send(Input::AgentGone { agent: "big".into() });
    let lost = bench.facts().len();
    assert!(lost < 2 * MAX_TASKS, "some losses are carried");
    // The new leader knows nothing of the carry: the rest wait for their accept deadlines.
    bench.take_over_by_fold();
    let taken = bench.now;
    bench.wait_until(taken + ACCEPT_MS - 1);
    let assigned: usize = runs.iter().map(|&run| count(&bench, run, TaskState::Assigned)).sum();
    assert_eq!(assigned, 2 * MAX_TASKS - lost);
    bench.wait_until(taken + ACCEPT_MS);
    assert!(runs.iter().all(|&run| count(&bench, run, TaskState::Ready) == MAX_TASKS));
}

#[test]
fn a_cancelled_run_and_the_queued_run_it_lets_start_take_two_batches() {
    for take_over in [false, true] {
        let mut bench = Bench::with(wide(MAX_TASKS, json!({"max_active_runs": 1})));
        bench.send(Input::AgentCut { agent: "w".into() });
        let first = bench.trigger("one");
        let second = bench.trigger("two");
        bench.send(Input::Cancel { run: first });
        assert_eq!(bench.end(first), Some(RunEnd::Cancelled));
        if take_over {
            // The start was left to a leader that is gone: its successor must find it.
            bench.take_over_by_fold();
        }
        bench.wait_until(bench.now);
        assert_eq!(count(&bench, second, TaskState::Ready), MAX_TASKS, "taken over: {take_over}");
    }
}

#[test]
fn a_decision_creates_a_few_hundred_runs_at_most() {
    // The server writes a key row for each run created besides the facts, and the store's batch takes 5,000 rows.
    const KEY_ROWS: usize = 5_000 - MAX_FACTS;
    let hourly = Schedule::Every { ms: HOUR, anchor: T0, interval: false };
    let extra = json!({"schedule": hourly, "catch_up": {"all": {"window_ms": 10_000 * HOUR}}, "max_active_runs": 1});
    let mut bench = Bench::with(flow(vec![task("a", json!({}))], extra));
    bench.send(Input::AgentCut { agent: "w".into() });
    bench.now = T0 + 5_000 * HOUR;
    bench.send(Input::Tick);
    let created = bench.facts().iter().filter(|&&kind| kind == "run_created").count();
    assert!(created > 100 && created <= KEY_ROWS, "{created} runs");
}
