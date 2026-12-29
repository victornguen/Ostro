//! Why a ready task waits, as dispatch itself decides it, and what the leader tells a view besides its state.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod bench;

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

use bench::ops::{Op, apply, ops, prelude, shapes};
use bench::*;
use ostro_core::fact::Fact;
use ostro_core::leader::{ACCEPT_MS, AgentInfo, Input, LEASE_MARGIN_MS};
use ostro_core::model::RunId;
use ostro_core::state::{Block, State, TaskState};
use proptest::prelude::*;
use serde_json::{Value as Json, json};

/// Limits a task takes, by name and weight.
fn uses(limits: &[(&str, u32)]) -> Json {
    json!({"limits": limits.iter().map(|(name, weight)| json!({"name": name, "weight": weight})).collect::<Vec<_>>()})
}

fn set(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

/// `block` of one task, and the reservations after it.
fn block(bench: &Bench, run: RunId, task: u16, reserved: &[&str]) -> (Option<Block>, BTreeSet<String>) {
    let mut reserved = set(reserved);
    let block = bench.leader.state().block(run, task, &mut reserved);
    (block, reserved)
}

fn full(limit: &str, held: u32, capacity: u32, weight: u32) -> Block {
    Block::LimitFull { limit: limit.into(), held, capacity, weight }
}

fn kept(limit: &str) -> Block {
    Block::LimitKept { limit: limit.into() }
}

/// Sends the input and gives the state its dispatch pass started from: dispatch comes last in a decision.
fn before_pass(bench: &mut Bench, act: impl FnOnce(&mut Bench)) -> State {
    let (mut state, from) = (bench.replica.clone(), bench.journal.len());
    act(bench);
    for fact in bench.journal[from..].iter().take_while(|fact| !matches!(fact, Fact::TaskAssigned { .. })) {
        state.fold(fact).unwrap();
    }
    state
}

fn left_ready(state: &State) -> BTreeSet<(RunId, u16)> {
    state.ready().values().flatten().map(|&(_, run, task)| (run, task)).collect()
}

fn blocked(state: &State) -> BTreeSet<(RunId, u16)> {
    state.blocks(|_| Some(true)).into_keys().collect()
}

/// Why dispatch left each task of the pass that began at `state`, the bench's latest: each judged on the state with
/// the assignments dispatch had really made when it came to it.
fn judged(state: &State, bench: &Bench) -> BTreeMap<(RunId, u16), Block> {
    let assigned = bench.journal.iter().rev().take_while(|fact| matches!(fact, Fact::TaskAssigned { .. }));
    let mut assigned: BTreeMap<_, _> = assigned
        .filter_map(|fact| match fact {
            Fact::TaskAssigned { token, .. } => Some(((token.run, token.task), fact)),
            _ => None,
        })
        .collect();
    let (mut now, mut reserved, mut blocks) = (state.clone(), BTreeSet::new(), BTreeMap::new());
    for &(_, run, task) in state.ready().values().flatten() {
        let block = now.block(run, task, &mut reserved);
        match assigned.remove(&(run, task)) {
            Some(fact) => {
                assert_eq!(block, None, "task {task} of run {run} was handed out");
                now.fold(fact).unwrap();
            }
            None => drop(blocks.insert((run, task), block.expect("dispatch had a reason"))),
        }
    }
    blocks
}

#[test]
fn a_full_run_holds_its_ready_tasks_back_before_any_limit_does() {
    let tasks = vec![task("a", json!({})), task("b", uses(&[("nobody", 1)]))];
    let mut bench = Bench::with(flow(tasks, json!({"max_active_tasks": 1})));
    let run = bench.trigger("k");
    assert_eq!(bench.state_of(run, 0), TaskState::Assigned);
    assert_eq!(block(&bench, run, 1, &[]), (Some(Block::RunFull { active: 1, most: 1 }), set(&[])));
}

#[test]
fn a_task_is_held_back_by_the_first_limit_that_lacks_room_and_reserves_all_that_do() {
    let tasks = vec![
        task("holder", uses(&[("x", 2), ("y", 1)])),
        task("missing", uses(&[("x", 2), ("nobody", 1), ("no-one", 1)])),
        task("too_small", uses(&[("x", 4)])),
        task("full", uses(&[("x", 2)])),
        task("both", uses(&[("x", 1), ("y", 1)])),
        task("small_then_full", uses(&[("x", 4), ("y", 1)])),
        task("light", uses(&[("x", 1)])),
        task("free", json!({})),
    ];
    let mut bench = Bench::new();
    bench.send(Input::PutFlow(flow(tasks, json!({}))));
    bench.limit("x", 3);
    bench.limit("y", 1);
    let run = bench.trigger("k");
    // One place, so nothing but the holder is handed out.
    bench.agent("w", 1);
    assert_eq!(bench.state_of(run, 0), TaskState::Assigned);
    let small = Block::LimitTooSmall { limit: "x".into(), capacity: 3, weight: 4 };
    let missing = Block::LimitMissing { limit: "nobody".into() };
    for (task, reserved, expected, after) in [
        (1, &[][..], Some(missing), &[][..]),
        (2, &[], Some(small.clone()), &[]),
        // One that can never fit is not waiting for a task ahead of it.
        (2, &["x"], Some(small.clone()), &["x"]),
        (3, &[], Some(full("x", 2, 3, 2)), &["x"]),
        (3, &["x"], Some(full("x", 2, 3, 2)), &["x"]),
        (4, &[], Some(full("y", 1, 1, 1)), &["y"]),
        (4, &["x"], Some(kept("x")), &["x", "y"]),
        (5, &[], Some(small), &["y"]),
        (6, &[], None, &[]),
        (6, &["y"], None, &["y"]),
        (6, &["x"], Some(kept("x")), &["x"]),
        (7, &["x", "y"], None, &["x", "y"]),
    ] {
        assert_eq!(block(&bench, run, task, reserved), (expected, set(after)), "task {task} after {reserved:?}");
    }
}

#[test]
fn a_heavy_task_keeps_the_limit_from_a_lighter_one_behind_it_unless_it_can_never_fit() {
    for heavy in [2, 3] {
        let tasks = vec![
            task("light0", uses(&[("x", 1)])),
            task("heavy", uses(&[("x", heavy)])),
            task("light1", uses(&[("x", 1)])),
        ];
        let mut bench = Bench::with(flow(tasks, json!({})));
        bench.limit("x", 2);
        let run = bench.trigger("k");
        let blocks = bench.leader.state().blocks(|_| Some(true));
        let expected = match heavy {
            2 => vec![((run, 1), full("x", 1, 2, 2)), ((run, 2), kept("x"))],
            _ => vec![((run, 1), Block::LimitTooSmall { limit: "x".into(), capacity: 2, weight: 3 })],
        };
        assert_eq!(blocks, expected.into_iter().collect(), "heavy {heavy}");
        assert_eq!(blocks.into_keys().collect::<BTreeSet<_>>(), left_ready(bench.leader.state()), "heavy {heavy}");
    }
}

#[test]
fn a_pool_that_is_not_walked_keeps_no_limit_from_another() {
    let named = |id: &str, pool: &str, weight: u32| {
        flow(vec![task("t", uses(&[("x", weight)]))], json!({"id": id, "pool": pool}))
    };
    let mut bench = Bench::new();
    bench.send(Input::PutFlow(named("holder", "o", 1)));
    bench.send(Input::PutFlow(named("heavy", "p", 2)));
    bench.send(Input::PutFlow(named("light", "q", 1)));
    bench.limit("x", 2);
    let up = Input::AgentUp { agent: "o".into(), pool: "o".into(), capacity: 1, attempts: vec![] };
    bench.send(up);
    for id in ["holder", "heavy", "light"] {
        bench.send(Input::Trigger {
            flow: id.into(),
            key: "k".into(),
            params: json!({}),
            existing: None,
            partition: None,
        });
    }
    let state = bench.leader.state();
    let [heavy, light] = left_ready(state).into_iter().collect::<Vec<_>>()[..] else { panic!("two tasks wait") };
    let first = (heavy, full("x", 1, 2, 2));
    for room in [None, Some(false)] {
        assert_eq!(state.blocks(|_| room), [first.clone()].into(), "nothing holds the second back but its pool");
        // Nor does one that is not walked keep a limit from one that is, or the other way round.
        assert_eq!(state.blocks(|pool| if pool == "q" { Some(true) } else { room }), [first.clone()].into());
        assert_eq!(state.blocks(|pool| if pool == "p" { Some(true) } else { room }), [first.clone()].into());
    }
    assert_eq!(state.blocks(|_| Some(true)), [first, (light, kept("x"))].into());
}

#[test]
fn what_a_pass_hands_out_holds_back_the_tasks_behind_it() {
    let tasks = |weight: u32| (0..3).map(|i| task(&format!("t{i}"), uses(&[("x", weight)]))).collect::<Vec<_>>();
    let mut bench = Bench::with(flow(tasks(1), json!({"max_active_tasks": 1})));
    bench.send(Input::AgentUp { agent: "v".into(), pool: "q".into(), capacity: 10, attempts: vec![] });
    bench.send(Input::PutFlow(flow(tasks(2), json!({"id": "g", "pool": "q"}))));
    // Nothing fits until the limit gets its size, so one pass over both pools hands everything out.
    bench.limit("x", 0);
    let f = bench.trigger("k");
    bench.send(Input::Trigger {
        flow: "g".into(),
        key: "k".into(),
        params: json!({}),
        existing: None,
        partition: None,
    });
    let g = f + 1;
    let state = before_pass(&mut bench, |bench| bench.limit("x", 4));
    assert_eq!(left_ready(&state).len(), 6);
    let run_full = Block::RunFull { active: 1, most: 1 };
    let expected =
        [((f, 1), run_full.clone()), ((f, 2), run_full), ((g, 1), full("x", 3, 4, 2)), ((g, 2), full("x", 3, 4, 2))];
    assert_eq!(state.blocks(|_| Some(true)), expected.into());
    assert_eq!(blocked(&state), left_ready(bench.leader.state()));
    // The same once the pass is over: it left nothing that fits.
    assert_eq!(blocked(bench.leader.state()), blocked(&state));
}

#[test]
fn a_task_is_held_back_by_what_was_so_when_the_pass_came_to_it() {
    let tasks = vec![
        task("first", uses(&[("x", 2)])),
        task("heavy", uses(&[("x", 2)])),
        task("light", uses(&[("x", 1)])),
        task("small", uses(&[("x", 4)])),
        task("missing", uses(&[("nobody", 1)])),
        task("last", json!({})),
        task("late", json!({})),
    ];
    let mut bench = Bench::new();
    bench.send(Input::PutFlow(flow(tasks, json!({"max_active_tasks": 2}))));
    bench.limit("x", 3);
    let run = bench.trigger("k");
    let state = before_pass(&mut bench, |bench| bench.agent("w", 10));
    // `last` fills the run, so only the task behind it meets a full one.
    let expected = [
        ((run, 1), full("x", 2, 3, 2)),
        ((run, 2), kept("x")),
        ((run, 3), Block::LimitTooSmall { limit: "x".into(), capacity: 3, weight: 4 }),
        ((run, 4), Block::LimitMissing { limit: "nobody".into() }),
        ((run, 6), Block::RunFull { active: 2, most: 2 }),
    ];
    assert_eq!(state.blocks(|_| Some(true)), expected.clone().into());
    assert_eq!(judged(&state, &bench), expected.into());
}

#[test]
fn what_a_walked_pool_hands_out_is_not_counted_for_one_that_is_not_walked() {
    let mut bench = Bench::new();
    for (id, pool) in [("f", "p"), ("g", "q")] {
        bench.send(Input::PutFlow(flow(vec![task("t", uses(&[("x", 1)]))], json!({"id": id, "pool": pool}))));
    }
    bench.limit("x", 1);
    let f = bench.trigger("k");
    bench.send(Input::Trigger {
        flow: "g".into(),
        key: "k".into(),
        params: json!({}),
        existing: None,
        partition: None,
    });
    let (state, g) = (bench.leader.state(), f + 1);
    assert_eq!(left_ready(state), [(f, 0), (g, 0)].into());
    for room in [None, Some(false)] {
        assert_eq!(state.blocks(|pool| if pool == "p" { Some(true) } else { room }), [].into(), "the limit is free");
    }
    assert_eq!(state.blocks(|_| Some(true)), [((g, 0), full("x", 1, 1, 1))].into());
}

#[test]
fn what_a_pass_would_hold_back_is_what_dispatch_leaves_ready_and_why() {
    fn roomy(bench: &mut Bench) {
        for pool in ["p", "q"] {
            let agent = format!("roomy-{pool}");
            bench.send(Input::AgentUp { agent, pool: pool.into(), capacity: u32::MAX, attempts: vec![] });
        }
    }
    let (held_back, handed_out) = (Cell::new(0), Cell::new(0));
    let config = ProptestConfig::with_cases(400);
    proptest!(config, |(shapes in shapes(), ops in ops(true))| {
        let mut bench = Bench::new();
        prelude(&mut bench, &shapes);
        roomy(&mut bench);
        for op in &ops {
            if matches!(op, Op::TakeOver(_)) {
                apply(&mut bench, &shapes, op);
                roomy(&mut bench);
                continue;
            }
            let state = before_pass(&mut bench, |bench| apply(bench, &shapes, op));
            // Otherwise its pass is still to come.
            if bench.leader.next_wakeup().is_none_or(|at| at > bench.now.max(bench.replica.time())) {
                let left = left_ready(bench.leader.state());
                let blocks = state.blocks(|_| Some(true));
                assert_eq!(blocks, judged(&state, &bench), "after {op:?}");
                assert_eq!(blocks.into_keys().collect::<BTreeSet<_>>(), left, "after {op:?}");
                held_back.set(held_back.get() + left.len());
                handed_out.set(handed_out.get() + left_ready(&state).len() - left.len());
            }
        }
    });
    assert!(held_back.get() > 0 && handed_out.get() > 0, "nothing compared: {held_back:?} held, {handed_out:?} out");
}

#[test]
fn the_leader_tells_its_agents_and_since_when_each_is_connected_or_not() {
    let mut bench = Bench::new();
    let agents = |bench: &Bench| -> Vec<(String, String, u32, bool, i64)> {
        let row = |a: AgentInfo<'_>| (a.name.to_owned(), a.pool.to_owned(), a.capacity, a.connected, a.since - T0);
        bench.leader.agents().map(row).collect()
    };
    let row = |name: &str, capacity, connected, since| (name.to_owned(), "p".to_owned(), capacity, connected, since);
    let mut at = |after: i64, input: Input| {
        bench.now = T0 + after;
        bench.send(input);
        agents(&bench)
    };
    let up = |name: &str, capacity| Input::AgentUp { agent: name.into(), pool: "p".into(), capacity, attempts: vec![] };
    let cut = || Input::AgentCut { agent: "w".into() };
    assert_eq!(at(1, up("w", 4)), [row("w", 4, true, 1)]);
    assert_eq!(at(2, up("v", 2)), [row("v", 2, true, 2), row("w", 4, true, 1)]);
    assert_eq!(at(3, cut()), [row("v", 2, true, 2), row("w", 4, false, 3)]);
    assert_eq!(at(4, cut()), [row("v", 2, true, 2), row("w", 4, false, 3)], "it was cut already");
    assert_eq!(at(5, up("w", 6)), [row("v", 2, true, 2), row("w", 6, true, 5)]);
    assert_eq!(at(6, Input::AgentGone { agent: "w".into() }), [row("v", 2, true, 2)]);
}

#[test]
fn the_leader_tells_when_an_attempt_is_presumed_gone() {
    let mut bench = Bench::with(flow(vec![task("a", json!({}))], json!({})));
    let run = bench.trigger("k");
    assert_eq!(bench.leader.deadlines(), &[((run, 0), T0 + ACCEPT_MS)].into());
    bench.now += SECOND;
    bench.start("a");
    assert_eq!(bench.leader.deadlines(), &[((run, 0), T0 + SECOND + 5 * MINUTE + LEASE_MARGIN_MS)].into());
}

#[test]
fn a_decision_gives_the_rows_of_the_runs_it_finished() {
    let mut bench = Bench::with(flow(vec![task("a", json!({}))], json!({"max_active_runs": 1})));
    let (first, second) = (bench.trigger("k"), bench.trigger("l"));
    bench.start("a");
    assert!(bench.out.ended.is_empty());
    bench.now += SECOND;
    let (agent, token) = bench.token("a");
    let before = bench.leader.state().run(first).unwrap().clone();
    bench.send(Input::Result { agent, token, outcome: ok() });
    let [(run, row)] = &bench.out.ended[..] else { panic!("one run finished: {:?}", bench.out.ended) };
    assert_eq!((*run, &row.key, row.open, row.active), (first, &before.key, 0, 0));
    assert_eq!((row.tasks[0].state, row.tasks[0].outputs.len()), (TaskState::Succeeded, 1));
    assert!(bench.leader.state().run(first).is_none());
    // The run it let start is not among them; a cancelled one is.
    bench.send(Input::AgentGone { agent: "w".into() });
    assert!(bench.out.ended.is_empty());
    bench.send(Input::Cancel { run: second });
    let ended: Vec<_> = bench.out.ended.iter().map(|(run, row)| (*run, row.tasks[0].state)).collect();
    assert_eq!(ended, [(second, TaskState::Cancelled)]);
}
