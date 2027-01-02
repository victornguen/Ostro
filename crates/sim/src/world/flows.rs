//! Random flows, and the outcomes their tasks produce.

use ostro_core::fact::{Data, Ref, Token, Value};
use ostro_core::ir::{CatchUp, FORMAT, Flow, Input, Ir, Kind, LimitUse, Mode, OutputIr, Retry, Rule, Source, TaskIr};
use ostro_core::leader::{INLINE_MAX, Outcome};
use ostro_core::schedule::Schedule;
use serde_json::{Value as Json, json};

use super::{LIMITS, MINUTE, SECOND, START};
use crate::db::Ms;
use crate::rng::Rng;

/// Whether this version of this flow is packed code, in a plan that has any: every other one, so that a pool gets both
/// kinds and a flow goes from one to the other while its runs go on. Not drawn, so the draws stay as they were.
pub fn packed(number: usize, version: usize) -> bool {
    (number + version).is_multiple_of(2)
}

fn image(packed: bool) -> String {
    if packed { "code:sha256:0" } else { "sha256:0" }.to_owned()
}

/// What only an agent with the feature may be given.
pub fn is_packed(image: &str) -> bool {
    image == self::image(true)
}

/// `lease` is every task's lease, or none to draw one per task.
pub fn random(rng: &mut Rng, number: usize, pool: &str, packed: bool, lease: Option<Ms>, longest_retry: Ms) -> Flow {
    // A flow without tasks starts and finishes in one step: the only way to finish a run before its key is
    // committed.
    let count = if rng.chance(10) { 0 } else { rng.range(1, 7) };
    let mut tasks: Vec<TaskIr> = Vec::new();
    for n in 0..count {
        let mut inputs = Vec::new();
        let mut after = Vec::new();
        for earlier in &tasks {
            if !rng.chance(35) {
                continue;
            }
            match earlier.outputs.first().filter(|_| rng.chance(50)) {
                Some(output) => inputs.push(Input {
                    name: format!("in{}", inputs.len()),
                    from: Source::Output { task: earlier.id.clone(), name: output.name.clone() },
                }),
                None => after.push(earlier.id.clone()),
            }
        }
        if rng.chance(20) {
            inputs.push(Input { name: "x".into(), from: Source::Param("x".into()) });
        }
        if rng.chance(10) {
            inputs.push(Input { name: "c".into(), from: Source::Constant(json!(0.1 + 0.2)) });
        }
        let outputs = if rng.chance(80) {
            vec![OutputIr { name: "return".into(), ty: json!({}), inline: rng.chance(85) }]
        } else {
            Vec::new()
        };
        let mut limits = Vec::new();
        for name in LIMITS {
            if rng.chance(35) {
                limits.push(LimitUse { name: name.into(), weight: rng.range(1, 3) as u32 });
            }
        }
        tasks.push(TaskIr {
            id: format!("t{n}"),
            kind: Kind::Python,
            entrypoint: format!("pkg.mod:t{n}"),
            code_hash: "h".into(),
            inputs,
            after,
            rule: match rng.range(0, 9) {
                0..=5 => Rule::AllSuccess,
                6 | 7 => Rule::AllDone,
                _ => Rule::AnyFailed,
            },
            outputs,
            retry: Retry {
                max_attempts: rng.range(1, 3) as u32,
                delay_ms: rng.range(0, longest_retry / SECOND) * SECOND,
                backoff: if rng.chance(30) { 2.0 } else { 1.0 },
                max_delay_ms: longest_retry,
            },
            timeout_ms: None,
            lease_ms: lease.unwrap_or_else(|| rng.range(2, 24) * 5 * SECOND),
            limits,
            resources: json!({}),
            mode: Mode::Warm,
            secrets: Vec::new(),
        });
    }
    let schedule = rng.chance(60).then(|| Schedule::Every {
        ms: rng.range(1, 15) * MINUTE,
        anchor: START - rng.range(0, 30) * MINUTE,
        interval: rng.chance(30),
    });
    let ir = Ir {
        format: FORMAT,
        id: format!("f{number}"),
        namespace: "ns".into(),
        version: "v0".into(),
        image: image(packed),
        pool: pool.into(),
        // Manual triggers give `x`; a scheduled run has it from here.
        params: json!({"x": {"type": {}, "default": 7}}),
        schedule,
        catch_up: catch_up(rng),
        max_active_runs: rng.range(1, 3) as u32,
        max_active_tasks: rng.range(1, 6) as u32,
        tasks,
    };
    Flow::new(ir).expect("generated flows are valid")
}

/// The same tasks under a new version, with another schedule and other bounds.
pub fn next_version(rng: &mut Rng, flow: &Flow, version: usize, packed: bool) -> Flow {
    let mut ir = flow.ir().clone();
    ir.image = image(packed);
    ir.version = format!("v{version}");
    if rng.chance(50) {
        ir.schedule = rng.chance(60).then(|| Schedule::Every {
            ms: rng.range(1, 15) * MINUTE,
            anchor: START,
            interval: rng.chance(30),
        });
        ir.catch_up = catch_up(rng);
    }
    ir.max_active_runs = rng.range(1, 3) as u32;
    ir.max_active_tasks = rng.range(1, 6) as u32;
    Flow::new(ir).expect("only bounds, the schedule and the image changed")
}

fn catch_up(rng: &mut Rng) -> CatchUp {
    match rng.range(0, 2) {
        0 => CatchUp::None,
        1 => CatchUp::Latest,
        _ => CatchUp::All { window_ms: rng.range(1, 60) * MINUTE },
    }
}

/// What user code returns. Each successful attempt's outputs are its own, so the checks can tell whose result
/// the journal accepted.
pub fn outcome(rng: &mut Rng, token: Token, task: &TaskIr) -> Outcome {
    let roll = rng.range(0, 99);
    match roll {
        0..=14 => {
            Outcome::Failure { retry: true, infra: false, reason: format!("ValueError: attempt {}", token.attempt) }
        }
        15..=19 => Outcome::Failure { retry: false, infra: false, reason: String::new() },
        _ => {
            let mut outputs: Vec<Data> = task.outputs.iter().map(|output| own(token, output)).collect();
            match (roll, outputs.first_mut()) {
                // Too large to keep inline: the core must not store it.
                (20..=22, Some(first)) if matches!(first.value, Value::Inline(_)) => {
                    first.value = Value::Inline(Json::String("x".repeat(INLINE_MAX)));
                }
                // Not what the task declared: the core must refuse it.
                (23..=25, Some(first)) if rng.chance(50) => {
                    let flipped = OutputIr { inline: matches!(first.value, Value::Ref(_)), ..task.outputs[0].clone() };
                    first.value = own(token, &flipped).value;
                }
                (23..=25, Some(_)) => drop(outputs.pop()),
                (23..=25, None) => outputs.push(Data { name: "extra".into(), value: Value::Inline(json!(1)) }),
                _ => {}
            }
            Outcome::Success { outputs }
        }
    }
}

/// The value this attempt writes for the output, of the output's declared kind.
fn own(token: Token, output: &OutputIr) -> Data {
    // Full precision, and a subnormal one, so a lossy float encoding would show.
    let fraction = (token.nonce >> 11) as f64 / (1u64 << 53) as f64;
    let value = if output.inline {
        Value::Inline(json!({"attempt": token.attempt, "nonce": token.nonce.to_string(),
            "fraction": fraction, "subnormal": -fraction * 1e-310, "list": [1, 2.5, null]}))
    } else {
        Value::Ref(Ref {
            uri: format!("s3://data/{}/{}/{}", token.run, token.task, token.attempt),
            version_id: format!("{:x}", token.nonce),
            checksum: format!("sha256:{:x}", token.nonce),
            size: token.nonce % 100_000,
            schema: json!({"fields": [{"name": "a", "type": "int64"}]}),
        })
    };
    Data { name: output.name.clone(), value }
}
