//! The compile step: what it writes is byte for byte what the Python compiler writes for the same flows
//! (`tests/python/record.py` records it), and what it refuses.

#![allow(clippy::unwrap_used, clippy::panic)]

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, UNIX_EPOCH};

use ostro::{
    CatchUp, Date, DateTime, Decimal, Flow, Limit, Ref, Result, Retry, Rule, Table, Task, compile, cron, daily, every,
    every_from, task,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
struct Line {
    sku: String,
    qty: i64,
}

#[derive(Clone, Serialize, Deserialize)]
struct Sale {
    order_id: i64,
    day: Date,
    at: DateTime,
    amount: Decimal,
    rate: f64,
    paid: bool,
    note: Option<String>,
    lines: Vec<Line>,
    extra: BTreeMap<String, i64>,
}

fn sale() -> Sale {
    Sale {
        order_id: 1,
        day: Date::from("2026-01-02"),
        at: DateTime::from("2026-01-02T03:04:05+00:00"),
        amount: Decimal::from("9.50"),
        rate: 1.0,
        paid: true,
        note: None,
        lines: vec![Line { sku: "a-1".into(), qty: 2 }],
        extra: BTreeMap::from([("b".into(), 2)]),
    }
}

#[derive(Deserialize)]
struct Extract {
    #[allow(dead_code)]
    day: Date,
    #[allow(dead_code)]
    n: i64,
}

#[derive(Deserialize)]
struct Orders {
    #[allow(dead_code)]
    orders: Ref<Table<Sale>>,
}

#[derive(Deserialize)]
#[allow(dead_code)]
struct Report {
    count: i64,
    ids: Ref<Vec<i64>>,
    tag: Option<String>,
    order: Sale,
    ratio: f64,
    eps: f64,
}

const DATABASE: Limit = Limit { name: "database", capacity: 4 };

/// The flows of `tests/python/record.py`, in Rust.
fn golden() -> Vec<Flow> {
    let extract = task("extract", |_: Extract| -> Result<Ref<Table<Sale>>> { Ok(Ref(Table::new([]))) })
        .retry(Retry {
            max_attempts: 3,
            delay: Duration::from_secs(10),
            backoff: 2.0,
            max_delay: Duration::from_secs(600),
        })
        .timeout(Duration::from_secs(120))
        .lease(Duration::from_secs(60))
        .limit(DATABASE, 2);
    let count = task("count", |_: Orders| -> Result<i64> { Ok(0) }).limit(DATABASE, 1);
    let ids = task("ids", |_: Orders| -> Result<Ref<Vec<i64>>> { Ok(Ref(Vec::new())) });
    let report = task("report", |_: Report| -> Result<()> { Ok(()) }).rule(Rule::AllDone);
    let ping = task("ping", |(): ()| -> Result<()> { Ok(()) });

    let mut golden = Flow::new("examples", "golden")
        .schedule(cron("30 6 * * mon-fri", "Europe/Berlin"))
        .catch_up(CatchUp::All(Duration::from_secs(86_400)))
        .max_active_runs(1)
        .max_active_tasks(4);
    let day = golden.param_or("day", Date::from("2026-01-02"));
    let n = golden.param_or("n", 10_i64);
    let rows = golden.call(extract.with("day", day).with("n", n));
    let total = golden.call(count.with("orders", rows));
    let listed = golden.call(ids.with("orders", rows));
    let done = golden.call(
        report
            .with("count", total)
            .with("ids", listed)
            .constant("tag", "Zürich \u{7f} 😀")
            .constant("order", sale())
            .with("ratio", n)
            .constant("eps", 1e-5),
    );
    let first = golden.call(&ping);
    golden.call(ping.named("ping_last"));
    golden.call(&ping);
    golden.after(first, &[done, total, total]);

    let anchor = UNIX_EPOCH + Duration::from_secs(1_767_225_600);
    let mut tick =
        Flow::new("examples", "tick").schedule(every_from(Duration::from_secs(300), anchor)).catch_up(CatchUp::Latest);
    tick.call(&ping);
    vec![golden, tick]
}

fn fixture(name: &str) -> String {
    std::fs::read_to_string(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures").join(name)).unwrap()
}

#[test]
fn the_description_is_byte_for_byte_the_python_compilers() {
    let directory = std::env::temp_dir().join(format!("ostro-golden-{}", std::process::id()));
    compile(&golden(), "pipeline", "default").unwrap().write(&directory).unwrap();
    let written = ["golden.json", "tick.json", "limits.json"]
        .map(|name| (name, std::fs::read_to_string(directory.join(name)).unwrap()));
    std::fs::remove_dir_all(&directory).unwrap();
    for (name, written) in written {
        assert_eq!(written, fixture(name), "{name}");
    }
}

#[test]
fn a_command_is_written_and_hashed_as_python_writes_it() {
    let nothing = task("x", |(): ()| -> Result<()> { Ok(()) });
    let mut flow = Flow::new("examples", "escaped");
    flow.call(&nothing);
    // What `record.py` records: a letter above ASCII, DEL, a quote, a backslash and one above the first 65,536.
    let compiled = compile(&[flow], "/opt/jobs/prög\u{7f}\"\\😀", "default").unwrap();
    let task = &compiled.flows["escaped"]["tasks"][0];
    let recorded: serde_json::Value = serde_json::from_str(&fixture("escaped.json")).unwrap();
    assert_eq!(task["entrypoint"], recorded["entrypoint"]);
    assert_eq!(task["code_hash"], recorded["code_hash"]);
}

/// The problems of one flow that `wire` makes.
fn problems(wire: impl FnOnce(&mut Flow)) -> String {
    let mut flow = Flow::new("examples", "f");
    wire(&mut flow);
    compile(&[flow], "program", "default").unwrap_err().to_string()
}

#[derive(Deserialize)]
struct Number {
    #[allow(dead_code)]
    n: i64,
}

fn number() -> Task<i64> {
    task("number", |input: Number| -> Result<i64> { Ok(input.n) })
}

fn text() -> Task<String> {
    task("text", |(): ()| -> Result<String> { Ok("x".into()) })
}

#[track_caller]
fn says(problems: &str, parts: &[&str]) {
    for part in parts {
        assert!(problems.contains(part), "`{part}` is not in: {problems}");
    }
}

#[test]
fn a_type_that_does_not_fit_an_input_is_refused_by_task_and_input() {
    let said = problems(|flow| {
        let word = flow.call(&text());
        flow.call(number().with("n", word));
    });
    says(&said, &["task `number` (compile.rs:", "input `n`: expects int but task `text` gives str"]);
    assert_eq!(said.lines().count(), 1, "{said}");
}

#[test]
fn a_cycle_is_refused_by_its_tasks() {
    let said = problems(|flow| {
        let first = flow.call(number().constant("n", 1));
        let second = flow.call(number().with("n", first));
        flow.after(first, &[second]);
    });
    says(
        &said,
        &["tasks wait for each other in a cycle: `number` waits for `number_2` (after), `number_2` waits for \
                   `number` (input `n`)"],
    );
}

#[test]
fn inputs_that_are_missing_unknown_or_given_twice_are_named() {
    says(
        &problems(|flow| {
            flow.call(&number());
        }),
        &["input `n`: it is not given"],
    );
    says(
        &problems(|flow| {
            flow.call(number().constant("m", 1));
        }),
        &["input `m`: `number` has no such input"],
    );
    let twice = problems(|flow| {
        flow.call(number().constant("n", 1).constant("n", 2));
    });
    says(&twice, &["input `n`: it is given twice"]);
}

#[test]
fn a_constant_and_a_parameter_are_checked_against_the_input() {
    let said = problems(|flow| {
        flow.call(number().constant("n", "one"));
    });
    says(&said, &["input `n`: the constant \"one\" does not fit int: expected int, got str"]);
    let said = problems(|flow| {
        flow.call(number().constant("n", u64::MAX));
    });
    says(&said, &["the integer 18446744073709551615 is outside the 64-bit signed range"]);
    let said = problems(|flow| {
        flow.call(number().constant("n", "é".repeat(40)).named("long"));
    });
    // Sixty bytes of the constant at most, cut between two characters.
    says(&said, &[&format!("the constant \"{}... does not fit int", "é".repeat(28))]);
    let said = problems(|flow| {
        let name = flow.param::<String>("name");
        flow.call(number().with("n", name));
    });
    says(&said, &["input `n`: expects int but flow parameter `name` gives str"]);
    let said = problems(|flow| {
        flow.call(number().constant("n", u64::MAX));
    });
    says(&said, &["input `n`"]);
}

#[test]
fn a_reference_and_an_inline_value_do_not_convert() {
    #[derive(Deserialize)]
    #[allow(dead_code)]
    struct Stored {
        n: Ref<i64>,
    }
    let stored = task("stored", |_: Stored| -> Result<()> { Ok(()) });
    let said = problems(|flow| {
        let n = flow.call(number().constant("n", 1));
        flow.call(stored.with("n", n));
    });
    says(&said, &["input `n`: expects Ref<int> but task `number` gives int; a Ref and an inline value"]);
    let said = problems(|flow| {
        flow.call(stored.constant("n", 1));
    });
    says(&said, &["input `n`: expects Ref<int>, which only a task's output can give"]);
}

#[test]
fn types_that_have_no_description_are_refused_with_the_task_and_the_field() {
    #[derive(Serialize, Deserialize)]
    #[allow(dead_code)]
    enum Holds {
        One(i64),
    }
    #[derive(Serialize, Deserialize)]
    #[allow(dead_code)]
    enum Later {
        Plain,
        Held(i64),
    }
    #[derive(Serialize, Deserialize)]
    struct Again {
        inner: Option<Box<Again>>,
    }
    #[derive(Serialize, Deserialize)]
    struct Flat {
        #[serde(flatten)]
        line: Line,
    }
    #[derive(Serialize, Deserialize)]
    struct Aliased {
        #[serde(alias = "old")]
        n: i64,
    }
    #[derive(Deserialize)]
    #[allow(dead_code)]
    struct In<T> {
        x: T,
    }
    fn why<T: serde::de::DeserializeOwned + 'static>() -> String {
        let t = task("t", |_: In<T>| -> Result<()> { Ok(()) });
        problems(|flow| {
            flow.call(t.constant("x", ()));
        })
    }
    says(&why::<Holds>(), &["task `t` (compile.rs:", "), input `x`: only an enum whose variants hold nothing"]);
    says(&why::<(i64, i64)>(), &["input `x`: tuples and fixed arrays"]);
    says(&why::<Later>(), &["input `x`: only an enum whose variants hold nothing"]);
    says(&why::<Vec<Option<Later>>>(), &["input `x`: only an enum whose variants hold nothing"]);
    says(&why::<HashMap<String, (i64, i64)>>(), &["input `x`: tuples and fixed arrays"]);
    says(&why::<HashMap<String, Later>>(), &["input `x`: only an enum whose variants hold nothing"]);
    let outermost = "Ref is allowed only outermost: a task's input or output, not a part of one";
    says(&why::<HashMap<String, Ref<i64>>>(), &[&format!("input `x`: {outermost}")]);
    let by_reference = "a table travels only by reference: declare it Ref<Table<..>>";
    says(&why::<HashMap<String, Table<Line>>>(), &[&format!("input `x`: {by_reference}")]);
    says(&why::<BTreeMap<i64, String>>(), &["input `x`: JSON keys are strings, so a map's keys must be strings"]);
    says(&why::<Again>(), &["input `x`: ", "nested too deeply"]);
    says(&why::<Flat>(), &["input `x`: missing field `sku`"]);
    says(&why::<Aliased>(), &["input `x`: `n` has a `#[serde(alias)]`"]);
    // One that reads the placeholder is typed by what it asked for; a value it will not take fails the attempt.
    says(&why::<std::num::NonZeroU32>(), &["input `x`: the constant null does not fit int"]);
    says(&why::<Table<Line>>(), &["input `x`: a table travels only by reference"]);
    says(&why::<Vec<Ref<i64>>>(), &["input `x`: Ref is allowed only outermost"]);
    says(&why::<Ref<Table<i64>>>(), &["input `x`: a table's rows are a struct"]);
    let refused = "input `x`: cannot be described: it refused a made-up value, such as an empty text \
                   (invalid IP address syntax): use String, or Date, DateTime or Decimal";
    says(&why::<std::net::IpAddr>(), &[refused]);

    // A struct that is only a flattened map is any JSON, whatever the map holds.
    #[derive(Serialize, Deserialize)]
    #[allow(dead_code)]
    struct Counts {
        #[serde(flatten)]
        each: BTreeMap<String, i64>,
    }
    let counts = task("t", |_: In<Counts>| -> Result<()> { Ok(()) });
    let mut flow = Flow::new("examples", "f");
    flow.call(counts.constant("x", ()));
    compile(&[flow], "program", "default").unwrap();
}

#[test]
fn names_counts_and_durations_are_bounded() {
    let said = problems(|flow| {
        flow.call(number().constant("n", 1).named("a b"));
        flow.call(number().constant("n", 1).named("same"));
        flow.call(number().constant("n", 1).named("same"));
        let slow = number().timeout(Duration::ZERO).retry(Retry { max_attempts: 0, backoff: 0.5, ..Retry::default() });
        flow.call(slow.constant("n", 1).named("slow"));
    });
    says(&said, &["task `a b`", "the id must be", "task `same`", "used by more than one task"]);
    let range = "max_attempts must be a whole number from 1 to 4294967295, not 0";
    says(&said, &[range, "backoff must be", "timeout must be between 1 ms"]);
    let thrice = problems(|flow| {
        for _ in 0..3 {
            flow.call(number().constant("n", 1).named("same"));
        }
    });
    assert_eq!(thrice.matches("used by more than one task").count(), 1, "{thrice}");
    let flows = [Flow::new("a", "f"), Flow::new("a", "f"), Flow::new("a", "f")];
    let said = compile(&flows, "program", "default").unwrap_err().to_string();
    assert_eq!(said.matches("two flows have this id").count(), 1, "{said}");
    let namespace = compile(&[Flow::new("two words", "f")], "program", "default").unwrap_err().to_string();
    says(&namespace, &["flow `f`: the namespace must be"]);
}

#[test]
fn a_limit_has_one_capacity_that_a_task_can_fit_in() {
    let said = problems(|flow| {
        flow.call(number().limit(DATABASE, 5).constant("n", 1));
        flow.call(number().limit(Limit { name: "database", capacity: 9 }, 1).constant("n", 1));
    });
    says(&said, &["needs 5 of limit `database`, whose capacity is 4", "declared with capacities 4 and 9"]);
    for name in ["", "a\0b", "x".repeat(251).leak()] {
        let said = problems(|flow| {
            flow.call(number().limit(Limit { name, capacity: 1 }, 1).constant("n", 1));
        });
        says(&said, &["a limit's name has 1 to 250 bytes and no zero character"]);
    }
}

#[test]
fn a_schedule_needs_defaults_and_a_cron_that_the_core_reads() {
    let mut flow = Flow::new("examples", "f").schedule(daily("25:00", "UTC"));
    flow.param::<i64>("n");
    let said = compile(&[flow], "program", "default").unwrap_err().to_string();
    says(&said, &["parameter `n`: a scheduled flow gets no parameters", "write the time as HH:MM"]);
    for (expression, ok) in [("*/15 22-2 l 1,jan-mar 5#3,sun", true), ("@daily", false), ("60 * * * *", false)] {
        let flow = Flow::new("examples", "f").schedule(cron(expression, "UTC"));
        assert_eq!(compile(&[flow], "program", "default").is_ok(), ok, "{expression}");
    }
    // As the Python compiler does, by the machine's own time zones, where it has them.
    if std::path::Path::new("/usr/share/zoneinfo").is_dir() {
        for tz in ["Mars/Olympus", "", "../zoneinfo/UTC"] {
            let flow = Flow::new("examples", "f").schedule(daily("03:30", tz));
            says(&compile(&[flow], "program", "default").unwrap_err().to_string(), &["unknown time zone"]);
        }
    }
    for at in ["+3:00", "3:00", "03:+1", "0300"] {
        let flow = Flow::new("examples", "f").schedule(daily(at, "UTC"));
        says(&compile(&[flow], "program", "default").unwrap_err().to_string(), &["write the time as HH:MM"]);
    }
    let flow = Flow::new("examples", "f").schedule(daily("03:30", "UTC"));
    let compiled = compile(&[flow], "program", "default").unwrap();
    assert_eq!(compiled.flows["f"]["schedule"]["expression"], "30 3 * * *");
    let flow = Flow::new("examples", "f").schedule(every(Duration::from_millis(5)));
    says(&compile(&[flow], "program", "default").unwrap_err().to_string(), &["between one second and ten years"]);
}

#[test]
fn a_handle_of_another_flow_and_after_a_parameter_are_refused() {
    let mut other = Flow::new("examples", "other");
    let theirs = other.call(number().constant("n", 1));
    says(
        &problems(|flow| {
            flow.call(number().with("n", theirs));
        }),
        &["input `n`: gets a handle of another flow"],
    );
    let said = problems(|flow| {
        let n = flow.param::<i64>("n");
        let task = flow.call(number().with("n", n));
        flow.after(task, &[n]);
    });
    says(&said, &["after() got a flow parameter", "compile.rs:"]);
}

#[test]
fn one_name_is_one_function_and_one_flow() {
    let said = problems(|flow| {
        flow.call(number().constant("n", 1));
        flow.call(number().constant("n", 1));
    });
    says(&said, &["two tasks are named `number`"]);
    let twice = [Flow::new("a", "f"), Flow::new("b", "f"), Flow::new("a", "limits")];
    let said = compile(&twice, "./relative", "default").unwrap_err().to_string();
    says(&said, &["two flows have this id", "the id is taken", "neither a name nor an absolute path"]);
    // Their files would be one on a disk that does not tell case.
    let alike = [Flow::new("a", "Same"), Flow::new("a", "same"), Flow::new("a", "Limits")];
    let said = compile(&alike, "program", "default").unwrap_err().to_string();
    says(&said, &["flow `same`: two flows have this id, or ids that differ only in case", "flow `Limits`: the id is"]);
}

/// The server's own check, when a copy or a build of it is there.
#[test]
fn the_server_accepts_the_description() {
    let repository = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    // As Python's local run finds it: in `OSTRO_BIN`, or else the repository's debug build.
    let bin = std::env::var_os("OSTRO_BIN").map_or_else(|| repository.join("target/debug"), PathBuf::from);
    let server = bin.join("ostro-server");
    if !server.is_file() {
        let why = format!("no file {} ($OSTRO_BIN names another directory)", server.display());
        assert!(std::env::var("CI").as_deref() != Ok("true"), "{why}");
        eprintln!("skipped: {why}");
        return;
    }
    let directory = std::env::temp_dir().join(format!("ostro-check-flow-{}", std::process::id()));
    let compiled = compile(&golden(), "pipeline", "default").unwrap();
    compiled.write(&directory).unwrap();
    let files: Vec<PathBuf> = compiled.flows.keys().map(|id| directory.join(format!("{id}.json"))).collect();
    let checked = Command::new(server).arg("check-flow").args(&files).output().unwrap();
    std::fs::remove_dir_all(&directory).unwrap();
    assert!(checked.status.success(), "{}", String::from_utf8_lossy(&checked.stderr));
    eprintln!("check-flow accepted {} flows", files.len());
}

/// A struct of ten of `T`: three of them inside each other make a type whose description is long.
#[derive(Serialize, Deserialize)]
struct Ten<T> {
    a: T,
    b: T,
    c: T,
    d: T,
    e: T,
    f: T,
    g: T,
    h: T,
    i: T,
    j: T,
}

#[test]
fn a_schema_longer_than_the_core_keeps_is_refused() {
    let fits = task("fits", |(): ()| -> Result<Ref<Ten<Ten<i64>>>> { Err("not run".into()) });
    let mut flow = Flow::new("examples", "f");
    flow.call(&fits);
    compile(&[flow], "program", "default").unwrap();
    let long = task("long", |(): ()| -> Result<Ref<Ten<Ten<Ten<i64>>>>> { Err("not run".into()) });
    let said = problems(|flow| {
        flow.call(&long);
    });
    says(&said, &["task `long`", "its output: the schema is ", " bytes of JSON, more than 16384"]);
}

#[test]
fn a_number_that_json_would_lose_is_refused_in_the_flow() {
    let maybe = task("maybe", |_: Maybe| -> Result<()> { Ok(()) });
    let said = problems(|flow| {
        flow.call(maybe.constant("x", f64::NAN));
        flow.param_or("y", Some(f64::INFINITY));
    });
    says(&said, &["input `x`: a constant must be JSON: NaN is not a number that JSON holds"]);
    says(&said, &["parameter `y`: a constant must be JSON: inf is not a number that JSON holds"]);
}

#[derive(Deserialize)]
struct Maybe {
    #[allow(dead_code)]
    x: Option<f64>,
}

#[test]
fn a_constant_of_the_wrong_form_or_type_is_refused_in_the_flow() {
    #[derive(Deserialize)]
    #[allow(dead_code)]
    struct Typed {
        day: Date,
        price: Decimal,
        counts: HashMap<String, i64>,
        extra: serde_json::Value,
    }
    let typed = task("typed", |_: Typed| -> Result<()> { Ok(()) });
    let said = problems(|flow| {
        let call = typed.constant("day", "banana").constant("price", Decimal::from("9,50"));
        flow.call(call.constant("counts", [1]).constant("extra", [1]));
        flow.param_or("at", DateTime::from("2026-12-31T06:00:00Z"));
    });
    let day = "input `day`: the constant \"banana\" does not fit date: expected a date as 2026-12-31, got 'banana'";
    let counts = "input `counts`: the constant [1] does not fit json: expected a mapping, got list";
    let price = "input `price`: a constant must be JSON: expected a decimal as 9.50, got '9,50'";
    says(&said, &[day, counts, price]);
    says(&said, &["parameter `at`: a constant must be JSON: expected a datetime as "]);
    // Any JSON takes a list.
    assert!(!said.contains("input `extra`"), "{said}");
}
