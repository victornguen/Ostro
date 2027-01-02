//! Random input sequences for the property tests: flows with random shapes, agents that accept, renew, finish
//! and vanish, ticks, cancels, limits that change, and takeovers.
#![allow(clippy::unwrap_used)]

use ostro_core::fact::{Data, FEATURES, Feature, Token, Value};
use ostro_core::leader::{Build, Input, Outcome};
use ostro_core::schedule::Schedule;
use proptest::prelude::*;
use proptest::sample::Index;
use serde_json::json;

use super::{Bench, HOUR, MINUTE, T0, flow, task};

const AGENTS: [(&str, &str); 3] = [("a0", "p"), ("a1", "p"), ("a2", "q")];
const LIMITS: [&str; 2] = ["x", "y"];

#[derive(Debug, Clone)]
pub struct TaskShape {
    /// Bit i: waits for task i, which comes earlier.
    upstream: u8,
    /// Bit i: the wait goes through task i's output rather than order only.
    data: u8,
    rule: u8,
    /// Bit i: takes limit i, with weight 1 or 2.
    limits: u8,
    heavy: bool,
    max_attempts: u32,
    /// Declares a secret, which only an agent with the feature `secrets` gives it.
    secret: bool,
}

#[derive(Debug, Clone)]
pub struct Shape {
    tasks: Vec<TaskShape>,
    pool_q: bool,
    /// Its image is packed code, which only an agent with the feature `code` may run.
    packed: bool,
    scheduled: Option<u8>,
}

#[derive(Debug, Clone)]
pub enum Op {
    Limit(u8, u32),
    Put(u8, u8),
    Deactivate(u8),
    Pause(u8, bool),
    Trigger(u8, u8, f64),
    Cancel(Index),
    Tick(i64),
    /// Which agent, its capacity, which of its attempts it reports, and whether it says the features `code` and `secrets`.
    Up(u8, u32, u16, [bool; 2]),
    Cut(u8),
    Gone(u8),
    Accept(Index),
    AskStart(Index),
    Renew(Index),
    Finish(Index, u8, f64),
    TakeOver(bool),
    Enable(Feature),
}

fn task_shape() -> impl Strategy<Value = TaskShape> {
    (any::<u8>(), any::<u8>(), 0..3u8, 0..4u8, any::<bool>(), 1..4u32, prop::bool::weighted(0.3)).prop_map(
        |(upstream, data, rule, limits, heavy, max_attempts, secret)| TaskShape {
            upstream,
            data,
            rule,
            limits,
            heavy,
            max_attempts,
            secret,
        },
    )
}

pub fn shapes() -> impl Strategy<Value = Vec<Shape>> {
    let shape = (prop::collection::vec(task_shape(), 1..=6), any::<bool>(), any::<bool>(), prop::option::of(0..3u8))
        .prop_map(|(tasks, pool_q, packed, scheduled)| Shape { tasks, pool_q, packed, scheduled });
    prop::collection::vec(shape, 1..=3)
}

pub fn ops(scarce: bool) -> impl Strategy<Value = Vec<Op>> {
    let capacity = if scarce { 0..3u32 } else { 0..6u32 };
    let tick = prop_oneof![0..20_000i64, 0..400_000i64, 0..2 * HOUR];
    let op = prop_oneof![
        2 => (0..2u8, capacity).prop_map(|(limit, capacity)| Op::Limit(limit, capacity)),
        2 => (0..3u8, 0..2u8).prop_map(|(flow, variant)| Op::Put(flow, variant)),
        1 => (0..3u8).prop_map(Op::Deactivate),
        2 => (0..3u8, any::<bool>()).prop_map(|(flow, paused)| Op::Pause(flow, paused)),
        4 => (0..3u8, 0..4u8, number()).prop_map(|(flow, key, x)| Op::Trigger(flow, key, x)),
        1 => any::<Index>().prop_map(Op::Cancel),
        4 => tick.prop_map(Op::Tick),
        2 => (0..3u8, 1..4u32, any::<u16>(), any::<[bool; 2]>()).prop_map(|(agent, n, mask, has)| Op::Up(agent, n, mask, has)),
        1 => (0..3u8).prop_map(Op::Cut),
        1 => (0..3u8).prop_map(Op::Gone),
        5 => any::<Index>().prop_map(Op::Accept),
        1 => any::<Index>().prop_map(Op::AskStart),
        2 => any::<Index>().prop_map(Op::Renew),
        5 => (any::<Index>(), 0..8u8, number()).prop_map(|(token, how, x)| Op::Finish(token, how, x)),
        1 => any::<bool>().prop_map(Op::TakeOver),
        2 => prop::sample::select(&FEATURES[..]).prop_map(Op::Enable),
    ];
    prop::collection::vec(op, 1..80)
}

fn build(shape: &Shape, id: usize, variant: u8) -> ostro_core::ir::Flow {
    let name = |i: usize| format!("t{i}");
    let tasks = shape.tasks.iter().enumerate().map(|(i, t)| {
        let ups = (0..i).filter(|&up| t.upstream >> up & 1 == 1);
        let (data, order): (Vec<usize>, Vec<usize>) = ups.partition(|&up| t.data >> up & 1 == 1);
        let reads =
            data.iter().map(|&up| json!({"name": name(up), "from": {"output": {"task": name(up), "name": "return"}}}));
        let inputs: Vec<_> = reads.chain([json!({"name": "c", "from": {"constant": 3}})]).collect();
        let limits: Vec<_> = (0..2)
            .filter(|l| t.limits >> l & 1 == 1)
            .map(|l| json!({"name": LIMITS[l], "weight": if t.heavy { 2 } else { 1 }}))
            .collect();
        let rule = ["all_success", "all_done", "any_failed"][usize::from(t.rule)];
        let after: Vec<String> = order.into_iter().map(name).collect();
        task(
            &name(i),
            json!({"inputs": inputs, "after": after, "rule": rule, "limits": limits, "lease_ms": MINUTE,
            "secrets": if t.secret { vec!["crm"] } else { vec![] },
            "retry": {"max_attempts": t.max_attempts, "delay_ms": 5000, "backoff": 2.0, "max_delay_ms": 60_000}}),
        )
    });
    let schedule = shape.scheduled.map(|_| Schedule::Every { ms: HOUR, anchor: T0, interval: false });
    let catch_up = [json!("none"), json!("latest"), json!({"all": {"window_ms": 3 * HOUR}})];
    let catch_up = &catch_up[usize::from(shape.scheduled.unwrap_or(0))];
    flow(
        tasks.collect(),
        json!({"id": format!("f{id}"), "version": format!("v{variant}"), "pool": if shape.pool_q { "q" } else { "p" },
            "image": if shape.packed { format!("code:sha256:{}", "0".repeat(64)) } else { "local".to_owned() },
            "schedule": schedule, "catch_up": catch_up, "max_active_runs": u32::from(variant) + 1}),
    )
}

/// What an agent says of itself: with the features that packed code and secrets need, or nothing, as an old one.
pub fn build_of(has: [bool; 2]) -> Build {
    let features = ["code", "secrets"].into_iter().zip(has).filter(|(_, has)| *has);
    let features = features.map(|(feature, _)| feature.to_owned()).collect();
    if has == [false; 2] { Build::default() } else { Build { protocol: 2, features } }
}

/// Flows put, limits set and agents up, so that the random part starts with work going on. What the flows need of the
/// journal is switched on first, in half of the cases that need it: in the others they are refused until it is.
pub fn prelude(bench: &mut Bench, shapes: &[Shape]) {
    let secret = shapes[0].packed && shapes.iter().flat_map(|shape| &shape.tasks).any(|task| task.secret);
    let ops = secret.then_some(Op::Enable(Feature::Secrets)).into_iter();
    let ops = ops.chain((0..shapes.len()).map(|id| Op::Put(id as u8, 0)));
    let ops = ops.chain([Op::Limit(0, 2), Op::Limit(1, 2)]);
    let ops = ops.chain((0..3).map(|agent| Op::Up(agent, 2, 0, [agent != 1, agent != 2])));
    for op in ops.collect::<Vec<_>>() {
        apply(bench, shapes, &op);
    }
}

/// Half the time one of the latest few tokens, which are likely current; otherwise any token ever assigned, which
/// is likely stale.
fn pick(bench: &Bench, index: &Index) -> Option<(String, Token)> {
    let len = bench.assigned.len();
    let at = match index.index(2 * len.max(1)) {
        at if at < len => at,
        at => len.saturating_sub(1 + at % 4),
    };
    bench.assigned.get(at).cloned()
}

pub fn apply(bench: &mut Bench, shapes: &[Shape], op: &Op) {
    let agent = |i: u8| AGENTS[usize::from(i) % AGENTS.len()];
    let input = match op {
        Op::Limit(limit, capacity) => Input::SetLimit { name: LIMITS[usize::from(*limit)].into(), capacity: *capacity },
        Op::Put(id, variant) => {
            let id = usize::from(*id) % shapes.len();
            Input::PutFlow(build(&shapes[id], id, *variant))
        }
        Op::Deactivate(id) => Input::Deactivate { flow: format!("f{id}") },
        Op::Pause(id, paused) => Input::SetPaused { flow: format!("f{id}"), paused: *paused },
        Op::Trigger(id, key, x) => {
            let params = json!({"x": x, "sum": 0.1 + 0.2});
            let partition = (key % 2 == 1).then(|| format!("p{key}"));
            Input::Trigger { flow: format!("f{id}"), key: format!("k{key}"), params, existing: None, partition }
        }
        Op::Cancel(index) => {
            let runs: Vec<_> = bench.leader.state().runs().keys().copied().collect();
            let run = if runs.is_empty() { 12_345 } else { runs[index.index(runs.len())] };
            Input::Cancel { run }
        }
        Op::Tick(ms) => {
            bench.now += ms;
            Input::Tick
        }
        Op::Up(i, capacity, mask, has) => {
            let (name, pool) = agent(*i);
            let attempts = bench.phases(name).into_iter().enumerate().filter(|(n, _)| mask >> (n % 16) & 1 == 1);
            let attempts = attempts.map(|(_, attempt)| attempt).collect();
            Input::AgentUp {
                agent: name.into(),
                pool: pool.into(),
                capacity: *capacity,
                build: build_of(*has),
                attempts,
            }
        }
        Op::Cut(i) => Input::AgentCut { agent: agent(*i).0.into() },
        Op::Gone(i) => Input::AgentGone { agent: agent(*i).0.into() },
        Op::Accept(index) | Op::AskStart(index) | Op::Renew(index) | Op::Finish(index, ..) => {
            let Some((agent, token)) = pick(bench, index) else { return };
            match op {
                Op::Accept(_) => Input::Accepted { agent, token },
                Op::AskStart(_) => Input::AskStart { agent, token },
                Op::Renew(_) => Input::Renew { agent, token, seq: bench.journal.len() as u64 },
                Op::Finish(_, how, x) => Input::Result { agent, token, outcome: outcome(*how, *x) },
                _ => return,
            }
        }
        Op::TakeOver(from_snapshot) => {
            if *from_snapshot {
                bench.take_over_from_snapshot();
            } else {
                bench.take_over_by_fold();
            }
            bench.snapshot();
            return;
        }
        Op::Enable(feature) => Input::EnableFeature { name: feature.name().into() },
    };
    bench.send(input);
}

/// Finite floats of every magnitude: JSON has no NaN or infinity.
fn number() -> impl Strategy<Value = f64> {
    prop_oneof![prop::num::f64::NORMAL, prop::num::f64::SUBNORMAL, -1e3..1e3f64]
}

/// Every success carries a float, so the codec and the snapshot must keep it exact.
fn outcome(how: u8, x: f64) -> Outcome {
    let value = match how {
        0 => return super::fail(true, false, "ValueError: é"),
        1 => return super::fail(false, false, ""),
        6 => return super::fail(true, true, "its agent restarted under it"),
        7 => return super::fail(false, true, ""),
        2 => json!("x".repeat(5000)),
        _ => json!([x, 0.1 + 0.2]),
    };
    Outcome::Success { outputs: vec![Data { name: "return".into(), value: Value::Inline(value) }] }
}

/// Stops the schedules, replaces every agent with one per pool that accepts and finishes everything, and runs
/// until no run is left. Every run must end: nothing may be stuck holding slots or waiting forever.
pub fn drain(bench: &mut Bench) {
    let flows: Vec<String> = bench.leader.state().flows().keys().cloned().collect();
    for flow in flows {
        bench.send(Input::Deactivate { flow });
    }
    for limit in LIMITS {
        bench.send(Input::SetLimit { name: limit.into(), capacity: 100 });
    }
    // Silent, not gone: what they hold must come back through deadlines and leases alone.
    for (name, _) in AGENTS {
        bench.send(Input::AgentCut { agent: name.into() });
    }
    for pool in ["p", "q"] {
        bench.send(Input::AgentUp {
            agent: format!("drain-{pool}"),
            pool: pool.into(),
            capacity: 100,
            build: build_of([true; 2]),
            attempts: vec![],
        });
    }
    let mut pending = Vec::new();
    for _ in 0..10_000 {
        if bench.leader.state().runs().is_empty() {
            return;
        }
        for effect in &bench.out.effects {
            match effect {
                ostro_core::leader::Effect::Assign { agent, token, .. } if agent.starts_with("drain") => {
                    pending.push(Input::Accepted { agent: agent.clone(), token: *token });
                }
                ostro_core::leader::Effect::Start { agent, token } if agent.starts_with("drain") => {
                    pending.push(Input::Result { agent: agent.clone(), token: *token, outcome: outcome(3, 0.1) });
                }
                _ => {}
            }
        }
        let input = pending.pop().unwrap_or_else(|| {
            bench.now = bench.now.max(bench.leader.next_wakeup().unwrap_or(bench.now));
            Input::Tick
        });
        bench.send(input);
    }
    panic!("runs left: {:?}", bench.leader.state().runs());
}
