//! The example program as a worker and its operator see it: the two commands, and the contract of command tasks.

#![allow(clippy::unwrap_used, clippy::panic)]

mod support;

use std::fs;
use std::os::unix::ffi::OsStrExt as _;
use std::process::{Command, Output};

use serde_json::{Value, json};

const PROGRAM: &str = env!("CARGO_BIN_EXE_pipeline");

/// An attempt of `task` as the agent starts one, on the rows `orders`.
fn attempt(task: &str, number: u32, contract: Option<&str>, orders: &str) -> (support::Scratch, Output) {
    let directory = support::Scratch::new();
    let (inside, out) = (directory.0.join("in"), directory.0.join("out"));
    fs::create_dir(&inside).unwrap();
    fs::create_dir(&out).unwrap();
    let columns = json!({"id": {"kind": "int"}, "day": {"kind": "date"}, "city": {"kind": "str"},
        "amount": {"kind": "float"}});
    let reference = json!({"uri": "local://orders", "version_id": "1", "checksum": "etag:1", "size": orders.len(),
        "schema": {"codec": "jsonl", "type": {"kind": "table", "columns": columns}}});
    fs::write(inside.join("orders.ref.json"), reference.to_string()).unwrap();
    fs::write(inside.join("orders"), orders).unwrap();
    let mut command = Command::new(PROGRAM);
    command
        .args(["ostro", "task", task])
        .env_remove("OSTRO_CONTRACT")
        .env("OSTRO_IN", &inside)
        .env("OSTRO_OUT", &out)
        .env("OSTRO_ATTEMPT", number.to_string())
        .env("OSTRO_IDEMPOTENCY_KEY", "key");
    if let Some(contract) = contract {
        command.env("OSTRO_CONTRACT", contract);
    }
    let done = command.output().unwrap();
    (directory, done)
}

const ORDERS: &str = "{\"id\":1,\"day\":\"2026-01-01\",\"city\":\"Oslo\",\"amount\":0.25}\n";

fn last_line(output: &[u8]) -> String {
    String::from_utf8_lossy(output).lines().last().unwrap_or_default().to_owned()
}

#[test]
fn a_task_reads_in_writes_out_and_exits_with_zero() {
    let (directory, done) = attempt("revenue", 2, Some("1"), ORDERS);
    assert!(done.status.success(), "{done:?}");
    let manifest = fs::read_to_string(directory.0.join("out/manifest.json")).unwrap();
    assert_eq!(manifest, r#"{"outputs":{"return":{"value":0.25}}}"#);
}

#[test]
fn a_failure_is_the_last_line_and_a_status_that_is_not_zero() {
    let (directory, done) = attempt("revenue", 1, Some("1"), ORDERS);
    assert_eq!(done.status.code(), Some(1));
    assert_eq!(last_line(&done.stderr), "the price service is not up yet");
    assert!(!directory.0.join("out/manifest.json").exists());

    let (_directory, done) = attempt("count", 1, Some("1"), "not JSON\n");
    assert_eq!(done.status.code(), Some(1));
    assert!(last_line(&done.stderr).starts_with("input `orders`, row 0:"), "{done:?}");

    let (_directory, done) = attempt("nothing_like_it", 1, Some("1"), ORDERS);
    assert_eq!(last_line(&done.stderr), "this program has no task named `nothing_like_it`");
}

#[test]
fn a_contract_that_the_program_does_not_speak_is_refused() {
    for (contract, said) in [(Some("2"), "OSTRO_CONTRACT=2"), (None, "OSTRO_CONTRACT is not set")] {
        let (directory, done) = attempt("revenue", 2, contract, ORDERS);
        assert_eq!(done.status.code(), Some(1), "{done:?}");
        assert!(last_line(&done.stderr).contains(said), "{done:?}");
        assert_eq!(fs::read_dir(directory.0.join("out")).unwrap().count(), 0);
    }
}

#[test]
fn compile_writes_each_flow_and_the_limits_and_names_the_program_it_is_told_to() {
    let command = |directory: &support::Scratch| {
        let text = fs::read(directory.0.join("orders_rust.json")).unwrap();
        let description: Value = serde_json::from_slice(&text).unwrap();
        (description["tasks"][0]["entrypoint"].as_str().unwrap().to_owned(), description["pool"].clone())
    };
    let plain = support::compiled(PROGRAM, &[]);
    assert_eq!(command(&plain), (r#"{"command": ["pipeline", "ostro", "task", "extract"]}"#.into(), json!("default")));
    let limits = fs::read_to_string(plain.0.join("limits.json")).unwrap();
    assert_eq!(limits, "{\n  \"reports\": 2\n}\n");
    let told = support::compiled(PROGRAM, &["--program", "/opt/jobs/pipeline", "--pool", "big"]);
    let entrypoint = r#"{"command": ["/opt/jobs/pipeline", "ostro", "task", "extract"]}"#;
    assert_eq!(command(&told), (entrypoint.into(), json!("big")));

    // As argparse and Go's flag package take them too.
    let joined = support::compiled(PROGRAM, &["--program=/opt/jobs/pipeline", "--pool=big"]);
    assert_eq!(command(&joined), command(&told));
    let done = Command::new(PROGRAM).arg("ostro").arg(std::ffi::OsStr::from_bytes(b"\xff")).output().unwrap();
    assert_eq!(done.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&done.stderr).starts_with("an argument is not UTF-8"), "{done:?}");

    let twice = support::compiled(PROGRAM, &[]);
    assert_eq!(
        fs::read(plain.0.join("orders_rust.json")).unwrap(),
        fs::read(twice.0.join("orders_rust.json")).unwrap()
    );

    for wrong in [&["ostro"][..], &["ostro", "compile"], &["ostro", "compile", "--out"], &["run"]] {
        let done = Command::new(PROGRAM).args(wrong).output().unwrap();
        assert_eq!(done.status.code(), Some(2), "{wrong:?}");
        assert!(String::from_utf8_lossy(&done.stderr).starts_with("usage:"));
    }
}

#[test]
fn the_server_accepts_the_example_flow() {
    let Some(tools) = support::tools() else { return };
    let compiled = support::compiled(PROGRAM, &[]);
    let checked =
        Command::new(tools.server).arg("check-flow").arg(compiled.0.join("orders_rust.json")).output().unwrap();
    assert!(checked.status.success(), "{}", String::from_utf8_lossy(&checked.stderr));
    eprintln!("check-flow accepted the example flow");
}
