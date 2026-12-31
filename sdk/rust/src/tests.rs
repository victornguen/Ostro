//! What a task reads and writes under the contract, byte for byte, and the rules of types as Python has them.

#![allow(clippy::unwrap_used, clippy::panic)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::describe::mismatch;
use crate::{Context, Date, DateTime, Decimal, Program, Ref, Result, Table, Task, context, task};

/// `in/` and `out/` of one attempt, removed with this.
struct Attempt(PathBuf);

impl Attempt {
    fn new(name: &str, inputs: &[(&str, &str)]) -> Self {
        // Tests run side by side, and two of them may give an attempt the same name.
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let directory = std::env::temp_dir().join(format!("ostro-unit-{}-{number}-{name}", std::process::id()));
        fs::create_dir(&directory).unwrap();
        fs::create_dir(directory.join("in")).unwrap();
        fs::create_dir(directory.join("out")).unwrap();
        for (file, content) in inputs {
            fs::write(directory.join("in").join(file), content).unwrap();
        }
        Self(directory)
    }

    fn run<O>(&self, task: &Task<O>) -> std::result::Result<(), String> {
        task.def.run(&self.0.join("in"), &self.0.join("out"))
    }

    fn out(&self, file: &str) -> String {
        fs::read_to_string(self.0.join("out").join(file)).unwrap()
    }

    fn manifest(&self) -> String {
        self.out("manifest.json")
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn fixture(name: &str) -> String {
    fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures").join(name)).unwrap()
}

fn reference(codec: &str, ty: &Value) -> String {
    json!({"uri": "local://x", "version_id": "1", "checksum": "etag:1", "size": 1, "schema": {"codec": codec,
        "type": ty}})
    .to_string()
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Line {
    sku: String,
    qty: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Color {
    Red,
    DarkBlue,
}

#[derive(Serialize, Deserialize)]
struct Order {
    order_id: i64,
    day: Date,
    at: DateTime,
    amount: Decimal,
    rate: f64,
    paid: bool,
    note: Option<String>,
    color: Color,
    lines: Vec<Line>,
    extra: BTreeMap<String, i64>,
}

/// The rows of `tests/python/record.py`.
fn orders() -> Vec<Order> {
    vec![
        Order {
            order_id: 1,
            day: "2026-01-02".into(),
            at: "2026-01-02T03:04:05+00:00".into(),
            amount: "9.50".into(),
            rate: 0.25,
            paid: true,
            note: None,
            color: Color::Red,
            lines: vec![Line { sku: "a-1".into(), qty: 2 }],
            extra: BTreeMap::from([("b".into(), 2)]),
        },
        Order {
            order_id: -7,
            day: "1999-12-31".into(),
            at: "2026-07-08T09:10:11.120000+00:00".into(),
            amount: "-0.001".into(),
            rate: 3.0,
            paid: false,
            note: Some("Zürich \"quoted\"\n\ttab".into()),
            color: Color::DarkBlue,
            lines: vec![],
            extra: BTreeMap::new(),
        },
    ]
}

#[derive(Deserialize)]
struct All {
    n: i64,
    line: Line,
    maybe: Option<i64>,
    ratio: f64,
    whole: Ref<Vec<i64>>,
    rows: Ref<Table<Line>>,
}

#[test]
fn each_kind_of_input_is_read() {
    // A writer may have more columns than are read.
    let columns = json!({"sku": {"kind": "str"}, "qty": {"kind": "int"}, "more": {"kind": "bool"}});
    let attempt = Attempt::new(
        "inputs",
        &[
            ("n.json", "3"),
            ("line.json", &json!({"sku": "a", "qty": 1, "more": true}).to_string()),
            ("maybe.json", "null"),
            ("ratio.json", "2"),
            ("whole", "[1,2]"),
            ("whole.ref.json", &reference("json", &json!({"kind": "list", "item": {"kind": "int"}}))),
            ("rows", "{\"sku\":\"b\",\"qty\":2,\"more\":true}\n{\"sku\":\"c\",\"qty\":3,\"more\":false}\n"),
            ("rows.ref.json", &reference("jsonl", &json!({"kind": "table", "columns": columns}))),
        ],
    );
    let read = task("read", |input: All| -> Result<String> {
        let rows: Vec<Line> = input.rows.into_iter().collect::<std::result::Result<_, _>>()?;
        let skus: Vec<&str> = rows.iter().map(|row| row.sku.as_str()).collect();
        Ok(format!("{} {:?} {:?} {} {:?} {skus:?}", input.n, input.line, input.maybe, input.ratio, input.whole.0))
    });
    attempt.run(&read).unwrap();
    let said = r#"3 Line { sku: \"a\", qty: 1 } None 2 [1, 2] [\"b\", \"c\"]"#;
    assert_eq!(attempt.manifest(), format!(r#"{{"outputs":{{"return":{{"value":"{said}"}}}}}}"#));
}

#[derive(Deserialize)]
struct One {
    x: i64,
}

#[test]
fn an_input_that_is_not_what_is_declared_fails_the_attempt_by_name() {
    let one = task("one", |input: One| -> Result<i64> { Ok(input.x) });
    let int = reference("json", &json!({"kind": "int"}));
    let odd = reference("parquet", &json!({"kind": "int"}));
    for (name, files, why) in [
        ("absent", vec![], "input `x`: it is not in $OSTRO_IN"),
        ("kind", vec![("x.json", "\"3\"")], "input `x`: expected int, got str"),
        ("null", vec![("x.json", "null")], "input `x`: expected int, got null"),
        ("by-ref", vec![("x.ref.json", int.as_str()), ("x", "3")], "input `x` is passed by reference"),
    ] {
        let failed = Attempt::new(name, &files).run(&one).unwrap_err();
        assert!(failed.starts_with(why), "{failed}");
    }
    #[derive(Deserialize)]
    struct Stored {
        x: Ref<i64>,
    }
    let stored = task("stored", |input: Stored| -> Result<i64> { Ok(input.x.0) });
    let word = reference("json", &json!({"kind": "str"}));
    for (name, files, why) in [
        ("inline", vec![("x.json", "3")], "input `x` is declared Ref<..> but came inline"),
        // Under `all_done` and `any_failed`, the input of a task that gave nothing.
        ("gave-nothing", vec![("x.json", "null")], "input `x` is empty: the task before it gave nothing"),
        ("codec", vec![("x.ref.json", odd.as_str())], "input `x` is stored as `parquet`, a codec"),
        ("type", vec![("x.ref.json", word.as_str())], "input `x` was stored as a type its field does not accept"),
    ] {
        let failed = Attempt::new(name, &files).run(&stored).unwrap_err();
        assert!(failed.starts_with(why), "{failed}");
    }
}

#[test]
fn an_inline_output_is_the_manifest_and_nothing_else() {
    let attempt = Attempt::new("inline", &[]);
    let line = task("line", |(): ()| -> Result<Line> { Ok(Line { sku: "ü".into(), qty: -1 }) });
    attempt.run(&line).unwrap();
    assert_eq!(attempt.manifest(), r#"{"outputs":{"return":{"value":{"sku":"ü","qty":-1}}}}"#);
    assert_eq!(fs::read_dir(attempt.0.join("out")).unwrap().count(), 1);

    let nothing = Attempt::new("nothing", &[]);
    nothing.run(&task("nothing", |(): ()| -> Result<()> { Ok(()) })).unwrap();
    assert_eq!(fs::read_dir(nothing.0.join("out")).unwrap().count(), 0);
}

#[test]
fn a_value_by_reference_is_a_file_with_the_schema_python_writes() {
    let attempt = Attempt::new("whole", &[]);
    let whole = task("whole", |(): ()| -> Result<Ref<Vec<i64>>> { Ok(Ref(vec![1, -2])) });
    attempt.run(&whole).unwrap();
    assert_eq!(attempt.out("return"), "[1,-2]");
    let schema = r#"{"codec":"json","type":{"item":{"kind":"int"},"kind":"list"}}"#;
    let manifest = format!(r#"{{"outputs":{{"return":{{"file":"return","schema":{schema}}}}}}}"#);
    assert_eq!(attempt.manifest(), manifest);
    let recorded: Value = serde_json::from_str(&fixture("schemas.json")).unwrap();
    assert_eq!(serde_json::from_str::<Value>(schema).unwrap(), recorded["value"]);
}

#[test]
fn rows_are_the_bytes_and_the_schema_that_python_writes() {
    let attempt = Attempt::new("rows", &[]);
    let rows = task("rows", |(): ()| -> Result<Ref<Table<Order>>> { Ok(Ref(Table::new(orders()))) });
    attempt.run(&rows).unwrap();
    assert_eq!(attempt.out("return"), fixture("orders.jsonl"));
    let manifest: Value = serde_json::from_str(&attempt.manifest()).unwrap();
    let recorded: Value = serde_json::from_str(&fixture("schemas.json")).unwrap();
    assert_eq!(manifest["outputs"]["return"], json!({"file": "return", "schema": recorded["table"]}));
}

#[test]
fn what_json_or_the_core_cannot_hold_is_refused() {
    let nan = task("nan", |(): ()| -> Result<f64> { Ok(f64::NAN) });
    let failed = Attempt::new("nan", &[]).run(&nan).unwrap_err();
    assert_eq!(failed, "the return value: NaN is not a number that JSON holds");

    let huge = task("huge", |(): ()| -> Result<u64> { Ok(u64::MAX) });
    let failed = Attempt::new("huge", &[]).run(&huge).unwrap_err();
    assert_eq!(failed, "the return value: the integer 18446744073709551615 is outside the 64-bit signed range");

    // 4,096 bytes of JSON are the most: the quotes are two of them.
    let long = |size: usize| task("long", move |(): ()| -> Result<String> { Ok("x".repeat(size)) });
    Attempt::new("longest", &[]).run(&long(4094)).unwrap();
    let failed = Attempt::new("too-long", &[]).run(&long(4095)).unwrap_err();
    assert!(failed.contains("4097 bytes of JSON") && failed.contains("Ref<..>"), "{failed}");

    #[derive(Serialize, Deserialize)]
    struct Ratio {
        ratio: f64,
    }
    let rows = task("rows", |(): ()| -> Result<Ref<Table<Ratio>>> {
        Ok(Ref(Table::new([Ratio { ratio: 1.0 }, Ratio { ratio: f64::INFINITY }])))
    });
    let failed = Attempt::new("row", &[]).run(&rows).unwrap_err();
    assert_eq!(failed, "the return value: row 1: inf is not a number that JSON holds");

    // Also where `null` would be taken: an Option, any JSON, and inside them.
    #[derive(Clone, Serialize, Deserialize)]
    struct Maybe {
        x: Option<f64>,
    }
    fn refused<T: Serialize + serde::de::DeserializeOwned + Clone + Send + Sync + 'static>(name: &str, value: T) {
        let inline = value.clone();
        let inline = task("inline", move |(): ()| -> Result<T> { Ok(inline.clone()) });
        let stored = task("stored", move |(): ()| -> Result<Ref<T>> { Ok(Ref(value.clone())) });
        for failed in
            [Attempt::new(name, &[]).run(&inline).unwrap_err(), Attempt::new(name, &[]).run(&stored).unwrap_err()]
        {
            assert!(failed.starts_with("the return value: "), "{failed}");
        }
    }
    refused("option", Maybe { x: Some(f64::NAN) });
    refused("map", BTreeMap::from([("a".to_owned(), f64::INFINITY)]));
    refused("list", vec![Some(f32::NEG_INFINITY)]);
    // A 128-bit integer has no type, also as a map's value: the compile step says so before there is any value.
    let wide = task("wide", |(): ()| -> Result<BTreeMap<String, u128>> { Ok(BTreeMap::new()) });
    let failed = Attempt::new("wide", &[]).run(&wide).unwrap_err();
    assert_eq!(failed, "its output: 128-bit integers have no type here: use i64");
    assert_eq!(
        crate::lossless::to_string(&[u128::MAX]).unwrap_err(),
        "the integer 340282366920938463463374607431768211455 is outside the 64-bit signed range"
    );
    assert_eq!(
        crate::lossless::to_string(&Some(i128::MIN)).unwrap_err(),
        "the integer -170141183460469231731687303715884105728 is outside the 64-bit signed range"
    );
    let rows =
        task("rows", |(): ()| -> Result<Ref<Table<Maybe>>> { Ok(Ref(Table::new([Maybe { x: Some(f64::NAN) }]))) });
    let failed = Attempt::new("option-row", &[]).run(&rows).unwrap_err();
    assert_eq!(failed, "the return value: row 0: NaN is not a number that JSON holds");
}

#[test]
fn an_integer_that_the_core_cannot_hold_is_refused_wherever_it_is_given() {
    #[derive(Deserialize)]
    #[allow(dead_code)]
    struct Any {
        x: Value,
    }
    let any = task("any", |_: Any| -> Result<()> { Ok(()) });
    let failed = Attempt::new("any-wide", &[("x.json", r#"{"a":[18446744073709551615]}"#)]).run(&any).unwrap_err();
    assert_eq!(failed, "input `x`: the integer 18446744073709551615 is outside the 64-bit signed range");
}

#[test]
fn a_date_and_a_time_are_written_as_python_reads_them() {
    #[derive(Deserialize)]
    #[allow(dead_code)]
    struct When {
        day: Date,
        at: DateTime,
    }
    let when = task("when", |_: When| -> Result<()> { Ok(()) });
    let runs = |day: &str, at: &str| when.test(json!({"day": day, "at": at})).map_err(|why| why.to_string());
    for (day, at) in [
        ("2026-12-31", "2026-12-31T06:00:00+00:00"),
        ("2024-02-29", "2026-12-31T23:59:59.000001-03:30"),
        ("0001-01-01", "2026-12-31T00:00:00"),
    ] {
        runs(day, at).unwrap();
    }
    for day in ["banana", "", "2026-02-29", "2026-13-01", "2026-04-31", "2026-1-01", "0000-01-01", "2026-01-01 "] {
        let failed = runs(day, "2026-12-31T00:00:00").unwrap_err();
        assert!(failed.starts_with("input `day`: expected a date as 2026-12-31, got '"), "{day}: {failed}");
    }
    for at in [
        "2026-12-31",
        "2026-12-31 06:00:00",
        "2026-12-31T06:00:00Z",
        "2026-12-31T24:00:00",
        "2026-12-31T06:60:00",
        "2026-12-31T06:00:00.000000",
        "2026-12-31T06:00:00.12",
        "2026-12-31T06:00:00+24:00",
        "2026-12-31T06:00:00+0000",
        "2026-12-31T06:00:0é",
    ] {
        let failed = runs("2026-12-31", at).unwrap_err();
        assert!(failed.starts_with("input `at`: expected a datetime as "), "{at}: {failed}");
    }
}

#[test]
fn the_attempt_is_read_from_its_variables_and_none_may_be_missing() {
    let set = [("OSTRO_ATTEMPT", "2"), ("OSTRO_IDEMPOTENCY_KEY", "k"), ("OSTRO_PARTITION", "2026-12-31T06:00:00Z")];
    let read = |without: &str, attempt_is: &str| {
        crate::run::attempt(|name| {
            let (_, value) = set.iter().find(|(set, _)| *set == name && name != without)?;
            Some(if name == "OSTRO_ATTEMPT" { attempt_is.to_owned() } else { (*value).to_owned() })
        })
    };
    let whole = Context { attempt: 2, idempotency_key: "k".into(), partition: Some("2026-12-31T06:00:00Z".into()) };
    assert_eq!(read("", "2"), Ok(whole));
    assert_eq!(read("OSTRO_PARTITION", "2").unwrap().partition, None);
    assert_eq!(read("OSTRO_ATTEMPT", "2").unwrap_err(), "OSTRO_ATTEMPT is not set");
    assert_eq!(read("OSTRO_IDEMPOTENCY_KEY", "2").unwrap_err(), "OSTRO_IDEMPOTENCY_KEY is not set");
    assert_eq!(read("", "two").unwrap_err(), "OSTRO_ATTEMPT is not a number");
}

#[test]
fn a_task_beside_the_flows_has_its_own_name_and_types() {
    let number = task("number", |(): ()| -> Result<i64> { Ok(1) });
    let other = task("number", |(): ()| -> Result<i64> { Ok(2) });
    let pair = task("pair", |(): ()| -> Result<(i64, i64)> { Ok((1, 2)) });
    let mut flow = crate::Flow::new("examples", "f");
    flow.call(&number);
    let flows = [flow];
    // The same task in a flow and beside it is one task.
    crate::compile::compile_program(&flows, std::slice::from_ref(&number.def), "p", "default").unwrap();
    let beside = [other.def.clone(), pair.def.clone()];
    let said = crate::compile::compile_program(&flows, &beside, "p", "default").unwrap_err().to_string();
    assert!(said.contains("two tasks are named `number`"), "{said}");
    assert!(said.contains("task `pair`: its output: tuples"), "{said}");
}

#[test]
fn a_row_that_cannot_be_read_fails_the_task_that_passed_over_it() {
    #[derive(Deserialize)]
    struct Rows {
        rows: Ref<Table<Line>>,
    }
    let columns = json!({"sku": {"kind": "str"}, "qty": {"kind": "int"}});
    let attempt = Attempt::new(
        "bad-row",
        &[
            ("rows", "{\"sku\":\"a\",\"qty\":1}\n{\"sku\":\"b\",\"qty\":\"two\"}\n"),
            ("rows.ref.json", &reference("jsonl", &json!({"kind": "table", "columns": columns}))),
        ],
    );
    let counted = task("counted", |input: Rows| -> Result<i64> {
        Ok(i64::try_from(input.rows.into_iter().filter_map(std::result::Result::ok).count())?)
    });
    let failed = attempt.run(&counted).unwrap_err();
    assert_eq!(failed, "input `rows`, row 1: field `qty`: expected int, got str");
}

#[test]
fn rows_made_of_rows_are_written_as_they_are_read() {
    #[derive(Deserialize)]
    struct Rows {
        rows: Ref<Table<Line>>,
    }
    let columns = json!({"sku": {"kind": "str"}, "qty": {"kind": "int"}});
    let attempt = Attempt::new(
        "made-of",
        &[
            ("rows", "{\"sku\":\"a\",\"qty\":1}\n"),
            ("rows.ref.json", &reference("jsonl", &json!({"kind": "table", "columns": columns}))),
        ],
    );
    let doubled = task("doubled", |input: Rows| -> Result<Ref<Table<Line>>> {
        let rows = input.rows.into_iter().map(|row| row.map(|row| Line { qty: row.qty * 2, ..row }));
        Ok(Ref(Table::try_new(rows)))
    });
    attempt.run(&doubled).unwrap();
    assert_eq!(attempt.out("return"), "{\"sku\":\"a\",\"qty\":2}\n");
}

#[test]
fn a_failure_and_a_panic_are_reasons() {
    let failing = task("failing", |(): ()| -> Result<()> { Err("the source is empty".into()) });
    let attempt = Attempt::new("failing", &[]);
    assert_eq!(attempt.run(&failing).unwrap_err(), "the source is empty");
    assert!(!attempt.0.join("out/manifest.json").exists());

    let panics = task("panics", |(): ()| -> Result<()> {
        let none: Option<()> = None;
        let Some(()) = none else { panic!("no such thing") };
        Ok(())
    });
    assert_eq!(Attempt::new("panics", &[]).run(&panics).unwrap_err(), "the task panicked: no such thing");
}

#[test]
fn types_fit_as_the_python_compiler_says() {
    let recorded: Value = serde_json::from_str(&fixture("mismatch.json")).unwrap();
    let cases = recorded.as_object().unwrap();
    assert_eq!(cases.len(), 8);
    for (name, case) in cases {
        let why = mismatch(&case["reader"], &case["writer"]);
        // Where two fields are wrong, Python names the first one declared. Here fields are kept in the order of the
        // alphabet, as the description is written, so the other one is named.
        let expected = if name == "wider record" { Some("field `qty` is missing") } else { case["why"].as_str() };
        assert_eq!(why.as_deref(), expected, "{name}");
    }
}

#[test]
fn the_helper_runs_a_task_by_itself_in_an_attempt_of_your_choosing() {
    #[derive(Deserialize)]
    struct Rows {
        rows: Ref<Table<Line>>,
    }
    let second_try = task("second_try", |input: Rows| -> Result<Ref<Table<Line>>> {
        let running = context().ok_or("no context")?;
        if running.attempt < 2 {
            return Err("not yet".into());
        }
        Ok(Ref(Table::try_new(input.rows)))
    });
    let rows = json!({"rows": [{"sku": "a", "qty": 1}]});
    assert_eq!(second_try.test(&rows).unwrap_err().to_string(), "not yet");
    let context = Context { attempt: 2, idempotency_key: "k".into(), partition: None };
    let made: Vec<Line> = second_try.test_with(&context, &rows).unwrap().into_iter().map(Result::unwrap).collect();
    assert_eq!(made, [Line { sku: "a".into(), qty: 1 }]);
    assert!(second_try.test(json!({})).unwrap_err().to_string().contains("input `rows` is not given"));
    assert!(second_try.test(json!({"rows": [], "n": 1})).unwrap_err().to_string().contains("has no input `n`"));
}

/// Names the task of an attempt that the test below is to run.
const ATTEMPT_OF: &str = "SDK_TEST_ATTEMPT_OF";

/// What `ostro task` prints and how it exits is seen only from outside, so the next test starts this one in a process
/// of its own for each attempt. In an ordinary run of the tests it does nothing.
#[test]
fn an_attempt_in_a_process_of_its_own() {
    let Ok(name) = std::env::var(ATTEMPT_OF) else { return };
    let partial = task("partial", |(): ()| -> Result<()> {
        print!("progress 50%");
        Err("why".into())
    });
    let lines = task("lines", |(): ()| -> Result<()> { Err("first\nsecond".into()) });
    let partition =
        task("partition", |(): ()| -> Result<Option<String>> { Ok(context().and_then(|running| running.partition)) });
    // None of them is called by a flow, as in a program whose flows are declared in Python.
    let program = Program::new().task(&partial).task(&lines).task(&partition);
    std::process::exit(i32::from(!crate::attempted(&program, &name)));
}

#[test]
fn ostro_task_behaves_as_a_worker_expects() {
    // Runs one of the tasks above with the variables of an attempt, but for `without`. Returns the exit status,
    // everything the process printed, and the manifest.
    let started = |name: &str, without: &str| {
        let directory = Attempt::new("process", &[]);
        // One file for both streams, as the attempt's log is.
        let log = fs::File::create(directory.0.join("log")).unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["tests::an_attempt_in_a_process_of_its_own", "--exact", "--quiet", "--nocapture"])
            .env(ATTEMPT_OF, name)
            .env("OSTRO_CONTRACT", "1")
            .env("OSTRO_IN", directory.0.join("in"))
            .env("OSTRO_OUT", directory.0.join("out"))
            .env("OSTRO_ATTEMPT", "1")
            .env("OSTRO_IDEMPOTENCY_KEY", "key")
            .env("OSTRO_PARTITION", "2026-12-31T06:00:00Z")
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .env_remove(without);
        let status = command.status().unwrap().code();
        let manifest = fs::read_to_string(directory.0.join("out/manifest.json")).unwrap_or_default();
        (status, directory.out("../log"), manifest)
    };

    // The reason is a line of its own, also after output that did not end one.
    let (status, said, _) = started("partial", "");
    assert_eq!(status, Some(1), "{said}");
    assert!(said.ends_with("progress 50%\nwhy\n"), "{said:?}");
    let (status, said, _) = started("lines", "");
    assert_eq!((status, said.lines().last()), (Some(1), Some("first second")), "{said}");

    let (status, said, manifest) = started("partition", "");
    let value = r#"{"outputs":{"return":{"value":"2026-12-31T06:00:00Z"}}}"#;
    assert_eq!((status, manifest.as_str()), (Some(0), value), "{said}");
    let (status, said, manifest) = started("partition", "OSTRO_PARTITION");
    assert_eq!((status, manifest.as_str()), (Some(0), r#"{"outputs":{"return":{"value":null}}}"#), "{said}");

    // A task is never left to think that it is outside an attempt.
    for variable in ["OSTRO_ATTEMPT", "OSTRO_IDEMPOTENCY_KEY", "OSTRO_IN"] {
        let (status, said, _) = started("partition", variable);
        assert_eq!(status, Some(1), "{said}");
        assert_eq!(said.lines().last(), Some(format!("{variable} is not set").as_str()));
    }
}

#[test]
fn a_float_is_written_as_python_writes_it() {
    let written: Vec<String> = serde_json::from_str(&fixture("floats.json")).unwrap();
    assert!(written.len() > 400);
    for python in &written {
        assert_eq!(&crate::compile::float(python.parse().unwrap()), python);
    }
}

#[test]
fn a_date_a_datetime_and_a_decimal_are_what_python_takes_read_and_written() {
    let recorded: BTreeMap<String, BTreeMap<String, bool>> = serde_json::from_str(&fixture("forms.json")).unwrap();
    fn both<T: Serialize + serde::de::DeserializeOwned + for<'a> From<&'a str>>(kind: &str, text: &str, takes: bool) {
        assert_eq!(serde_json::to_string(&T::from(text)).is_ok(), takes, "writing {kind} {text:?}");
        assert_eq!(serde_json::from_value::<T>(json!(text)).is_ok(), takes, "reading {kind} {text:?}");
        assert_eq!(crate::describe::fits(&json!({"kind": kind}), &json!(text)).is_none(), takes, "{kind} {text:?}");
    }
    for (kind, texts) in &recorded {
        for (text, &takes) in texts {
            match kind.as_str() {
                "date" => both::<Date>(kind, text, takes),
                "datetime" => both::<DateTime>(kind, text, takes),
                "decimal" => both::<Decimal>(kind, text, takes),
                other => panic!("unknown kind {other}"),
            }
        }
    }
    let decimals = &recorded["decimal"];
    assert!(["9.50", "1E+3", "NaN"].iter().all(|text| decimals[*text]));
    assert!(["9,50", "1e3", "007"].iter().all(|text| !decimals[*text]));
}

/// The three places where the form of a text was not looked at.
#[test]
fn a_text_of_the_wrong_form_is_refused_wherever_it_sits() {
    #[derive(Clone, Serialize, Deserialize)]
    struct Dated {
        d: Date,
    }
    let bad = "expected a date as 2026-12-31, got 'banana'";
    let price = task("price", |(): ()| -> Result<Decimal> { Ok(Decimal::from("9,50")) });
    let failed = Attempt::new("price", &[]).run(&price).unwrap_err();
    assert_eq!(failed, "the return value: expected a decimal as 9.50, got '9,50'");

    // A value of a map, written and read.
    let days = || BTreeMap::from([("a".to_owned(), Date::from("banana"))]);
    let written = task("written", move |(): ()| -> Result<BTreeMap<String, Date>> { Ok(days()) });
    assert_eq!(Attempt::new("written", &[]).run(&written).unwrap_err(), format!("the return value: {bad}"));
    #[derive(Deserialize)]
    #[allow(dead_code)]
    struct Days {
        x: BTreeMap<String, Date>,
    }
    let read = task("read", |_: Days| -> Result<()> { Ok(()) });
    let failed = Attempt::new("read", &[("x.json", r#"{"a":"banana"}"#)]).run(&read).unwrap_err();
    assert_eq!(failed, format!("input `x`: key `a`: {bad}"));

    // A table's row, written and read.
    let rows = task("rows", |(): ()| -> Result<Ref<Table<Dated>>> {
        Ok(Ref(Table::new([Dated { d: Date::from("banana") }])))
    });
    assert_eq!(Attempt::new("row", &[]).run(&rows).unwrap_err(), format!("the return value: row 0: {bad}"));
    #[derive(Deserialize)]
    struct In {
        rows: Ref<Table<Dated>>,
    }
    let walk = task("walk", |input: In| -> Result<()> {
        for row in input.rows {
            row?;
        }
        Ok(())
    });
    let columns = json!({"d": {"kind": "date"}});
    let reference = reference("jsonl", &json!({"kind": "table", "columns": columns}));
    let failing = |name: &str, rows: &str| {
        Attempt::new(name, &[("rows", rows), ("rows.ref.json", &reference)]).run(&walk).unwrap_err()
    };
    let failed = failing("bad-row", "{\"d\":\"banana\"}\n");
    assert_eq!(failed, format!("input `rows`, row 0: field `d`: {bad}"));
    // Without the column that the reader of one line would give.
    assert_eq!(failing("short-row", "{\"d\":\"2026-12-31\"}\n{}\n"), "input `rows`, row 1: field `d` is missing");
}

#[test]
fn a_value_in_a_map_is_read_as_its_declared_type_says() {
    #[derive(Deserialize)]
    #[allow(dead_code)]
    struct Item {
        a: i64,
    }
    #[derive(Deserialize)]
    #[allow(dead_code)]
    struct Items {
        x: BTreeMap<String, Item>,
    }
    let read = task("read", |_: Items| -> Result<()> { Ok(()) });
    let failed = |json: &str| Attempt::new("map", &[("x.json", json)]).run(&read).unwrap_err();
    assert_eq!(failed(r#"{"k":{}}"#), "input `x`: key `k`: field `a` is missing");
    assert_eq!(failed(r#"{"k":{"a":1.5}}"#), "input `x`: key `k`: field `a`: expected int, got float");
    assert_eq!(failed("[1]"), "input `x`: expected a mapping, got list");
    assert_eq!(failed(r#"{"k":[]}"#), "input `x`: key `k`: expected record(a: int), got list");
}
