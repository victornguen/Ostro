//! Runs on this machine, end to end: the example flow, and one of Python tasks and the example's tasks together.

#![allow(clippy::unwrap_used, clippy::panic)]

mod support;

use std::env;
use std::fs;
use std::path::Path;
use std::process::Command;

use serde_json::{Value, json};

fn of_kind<'a>(facts: &'a [Value], kind: &'a str) -> impl Iterator<Item = &'a Value> {
    facts.iter().filter(move |fact| fact["kind"] == kind)
}

#[test]
fn the_example_flow_runs_to_success_after_a_retry() {
    let Some(tools) = support::tools() else { return };
    let compiled = support::compiled(env!("CARGO_BIN_EXE_pipeline"), &[]);
    let description: Value = serde_json::from_slice(&fs::read(compiled.0.join("orders_rust.json")).unwrap()).unwrap();

    let params = json!({"day": "2026-03-05", "count": 10});
    let support::Ran { facts, logs } = support::run(&tools, &compiled.0, "orders_rust", &params, None);

    assert_eq!(facts.last().unwrap()["end"], "succeeded", "{facts:#?}");
    let output = |task: &str| -> &Value {
        let done = of_kind(&facts, "task_succeeded").find(|fact| support::task_of(&description, fact) == task);
        &done.unwrap_or_else(|| panic!("`{task}` did not succeed"))["outputs"][0]["value"]
    };
    // The rows went through storage, their number inline, and the last task put two inputs together.
    assert!(output("extract")["ref"]["size"].as_u64().unwrap() > 0);
    assert_eq!(output("count")["inline"], 10);
    assert_eq!(output("report")["inline"], "2026-03-05: 10 orders, 13.75");

    let failed: Vec<&Value> = of_kind(&facts, "task_failed").collect();
    assert_eq!(failed.len(), 1, "{failed:#?}");
    assert_eq!(support::task_of(&description, failed[0]), "revenue");
    assert!(failed[0]["retry_at"].is_i64());
    // The run records how a command ended; why, the program says, and that is in the attempt's log.
    assert_eq!(failed[0]["reason"], "the command exited with status 1");
    let said = "the price service is not up yet\nthe command exited with status 1\n";
    assert_eq!(logs.iter().filter(|(_, log)| log.ends_with(said)).count(), 1, "{logs:#?}");
    let attempts: Vec<u64> = of_kind(&facts, "task_assigned")
        .filter(|fact| support::task_of(&description, fact) == "revenue")
        .map(|fact| fact["token"]["attempt"].as_u64().unwrap())
        .collect();
    assert_eq!(attempts, [1, 2]);
    eprintln!("the example flow ran to success with {} facts, `revenue` at its second attempt", facts.len());
}

#[test]
fn python_reads_what_rust_wrote_and_rust_what_python_wrote() {
    let Some(tools) = support::tools() else { return };
    let flows = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/flows");
    let python_path = env::join_paths([tools.repository.join("python"), flows]).unwrap();
    let mut command = Command::new(&tools.python);
    for (name, _) in env::vars_os() {
        if name.to_string_lossy().starts_with("OSTRO_") {
            command.env_remove(name);
        }
    }
    // By its absolute path, as `--program` writes one and a worker may list it.
    let program = env!("CARGO_BIN_EXE_pipeline");
    let done = command
        .args(["-m", "ostro", "run", "mixed_flow:mixed", "--json"])
        .env("PYTHONPATH", python_path)
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .env("OSTRO_BIN", tools.server.parent().unwrap())
        .env("OSTRO_COMMANDS", program)
        .env("PIPELINE", program)
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&done.stderr);
    assert!(done.status.success(), "{said}");

    let facts: Vec<Value> = String::from_utf8(done.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["fact"].take())
        .collect();
    let inline: Vec<&Value> =
        of_kind(&facts, "task_succeeded").map(|fact| &fact["outputs"][0]["value"]["inline"]).collect();
    // Rust added up the rows Python wrote; Python read the rows Rust wrote and was given what Rust made of them.
    assert!(inline.contains(&&json!(6.5)), "{inline:?}\n{said}");
    assert!(inline.contains(&&json!("3 orders of 2026-01-01 in Oslo, Zürich, 1.5")), "{inline:?}\n{said}");
    eprintln!("a flow of Python and Rust tasks ran to success with {} facts", facts.len());
}
