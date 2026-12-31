//! Measures runs of Python tasks and of compiled ones through the same local run; it asserts only that they succeed
//! and agree. By hand, with the programs built as they would be deployed:
//!
//! ```sh
//! cargo test --release -p pipeline --test speed -- --ignored --nocapture
//! ```

#![allow(clippy::unwrap_used, clippy::panic)]

mod support;

use std::env;
use std::path::Path;
use std::process::Command;

use serde_json::{Value, json};

const RUNS: usize = 20;
/// Milliseconds between two facts of the core's, by its own clock.
const SPANS: [(&str, &str, &str); 3] = [
    ("run_created..run_finished", "run_created", "run_finished"),
    ("task_assigned..task_succeeded", "task_assigned", "task_succeeded"),
    ("task_running..task_succeeded", "task_running", "task_succeeded"),
];

fn at(facts: &[Value], kind: &str) -> i64 {
    facts.iter().find(|fact| fact["kind"] == kind).unwrap()["at"].as_i64().unwrap()
}

fn median(mut values: Vec<i64>) -> f64 {
    values.sort_unstable();
    let middle = values.len() / 2;
    (values[middle - 1] + values[middle]) as f64 / 2.0
}

#[test]
#[ignore = "a measurement, run by hand"]
fn how_long_a_run_takes() {
    let tools = support::tools().unwrap();
    let flows = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/flows");
    let compiled = support::compiled(env!("CARGO_BIN_EXE_speed"), &[]);
    let python = support::Scratch::new();
    let done = Command::new(&tools.python)
        .args(["-m", "ostro", "compile", "--image", "local", "--pool", "default", "--out"])
        .arg(&python.0)
        .arg("speed_flow")
        .env("PYTHONPATH", env::join_paths([tools.repository.join("python"), flows.clone()]).unwrap())
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .output()
        .unwrap();
    assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));

    let module = Some((flows.as_path(), "speed_flow"));
    let cases = [
        ("Python, does nothing", &python, "nothing_in_python", module),
        ("compiled, does nothing", &compiled, "nothing", None),
        ("Python, sum of squares to 20,000,000", &python, "squares_in_python", module),
        ("compiled, sum of squares to 20,000,000", &compiled, "squares", None),
    ];
    let load = |when: &str| {
        let said = Command::new("uptime").output().unwrap().stdout;
        println!("uptime {when}: {}", String::from_utf8_lossy(&said).trim());
    };
    load("before");
    let mut measured = vec![vec![Vec::new(); SPANS.len()]; cases.len()];
    let mut sums = Vec::new();
    // Turn by turn, so that a change in the machine's load falls on all of them. The first turn is not counted.
    for turn in 0..=RUNS {
        for (case, (_, directory, flow, module)) in cases.iter().enumerate() {
            let facts = support::run(&tools, &directory.0, flow, &json!({}), *module).facts;
            assert_eq!(facts.last().unwrap()["end"], "succeeded", "{facts:#?}");
            let done = facts.iter().find(|fact| fact["kind"] == "task_succeeded").unwrap();
            sums.extend(done["outputs"][0]["value"]["inline"].as_i64());
            if turn > 0 {
                for (span, (_, from, to)) in SPANS.iter().enumerate() {
                    measured[case][span].push(at(&facts, to) - at(&facts, from));
                }
            }
        }
    }
    load("after");
    assert!(sums.windows(2).all(|pair| pair[0] == pair[1]), "Python and Rust disagree: {sums:?}");
    for ((name, ..), spans) in cases.iter().zip(measured) {
        println!("{name}");
        for ((span, ..), values) in SPANS.iter().zip(spans) {
            println!("  {span}: median {} ms of {RUNS}: {values:?}", median(values.clone()));
        }
    }
}
