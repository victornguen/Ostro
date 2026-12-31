//! Compiles flows to the description the core runs, the same that the Python compiler writes for command tasks. The
//! core trusts it, so everything it would refuse, and every edge whose types do not fit, is found here and told
//! together.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write as _};
use std::fs;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use serde::Serialize as _;
use serde_json::ser::{CompactFormatter, Formatter, PrettyFormatter, Serializer};
use serde_json::{Map, Number, Value, json};
use sha2::{Digest as _, Sha256};

use crate::describe::{Port, fits, mismatch, render, written};
use crate::flow::{Arg, Due, Flow, Node, Source};
use crate::run::OUTPUT;
use crate::task::{Def, Signature};
use crate::{CatchUp, Retry, Schedule};

/// The number of the description's format.
const FORMAT: u32 = 2;
/// What the description names as the image: none, as the program is in the worker's own.
const IMAGE: &str = "none";
const MOST_TASKS: usize = 4_000;
/// Ten years: the longest duration the core accepts, in ms.
const LONGEST: u128 = 10 * 366 * 24 * 3_600_000;
/// The file of the limits' capacities, whose name no flow may have.
const LIMITS: &str = "limits";

/// Flows as the core reads them.
#[derive(Debug)]
pub struct Compiled {
    /// The description of each flow, by its id.
    pub flows: BTreeMap<String, Value>,
    /// The capacity of each limit the flows use; a description has no place for them.
    pub limits: BTreeMap<String, u32>,
}

/// Everything that is wrong with the flows, a line each.
#[derive(Debug)]
pub struct CompileError {
    pub problems: Vec<String>,
}

impl fmt::Display for CompileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.problems.join("\n"))
    }
}

impl std::error::Error for CompileError {}

/// Compiles `flows`, whose tasks `program` runs on the workers of `pool`. `program` is written as the operator of a
/// worker lists it in `OSTRO_COMMANDS`: a name or an absolute path. The same input gives the same bytes.
pub fn compile(flows: &[Flow], program: &str, pool: &str) -> Result<Compiled, CompileError> {
    compile_program(flows, &[], program, pool)
}

/// As `compile`, for a program that also runs the tasks `beside`, which no flow of it calls: their names and types are
/// held to the same rules.
pub(crate) fn compile_program(
    flows: &[Flow],
    beside: &[Def],
    program: &str,
    pool: &str,
) -> Result<Compiled, CompileError> {
    let mut problems = Vec::new();
    let relative = program.contains('/') && !program.starts_with('/');
    if program.is_empty() || relative || program.chars().any(char::is_whitespace) {
        problems.push(format!(
            "the program `{program}` is neither a name nor an absolute path without spaces, so no worker can list it \
             in OSTRO_COMMANDS"
        ));
    }
    if pool.is_empty() || pool.len() > 250 || pool.contains('\0') {
        problems.push("the pool must have 1 to 250 bytes and no zero character".into());
    }
    if flows.is_empty() {
        problems.push("there is no flow to compile".into());
    }
    let mut compiled = Compiled { flows: BTreeMap::new(), limits: BTreeMap::new() };
    // A flow's file has its id, and some disks do not tell two names apart by case.
    let (mut ids, mut told) = (BTreeSet::new(), BTreeSet::new());
    for flow in flows {
        let ir = Compilation { flow, problems: &mut problems, limits: &mut compiled.limits }.flow(program, pool);
        if flow.id.eq_ignore_ascii_case(LIMITS) {
            problems.push(format!("flow `{}`: the id is taken by the file of limit capacities", flow.id));
        }
        let id = flow.id.to_ascii_lowercase();
        if !ids.insert(id.clone()) && told.insert(id) {
            problems.push(format!("flow `{}`: two flows have this id, or ids that differ only in case", flow.id));
        }
        compiled.flows.insert(flow.id.clone(), ir);
    }
    for task in beside {
        if let Err(why) = &task.signature {
            let joint = if why.starts_with("input `") { "," } else { ":" };
            problems.push(format!("task `{}`{joint} {why}", task.name));
        }
    }
    // A worker asks the program for a task by its name, so one name is one function.
    let mut tasks = BTreeMap::new();
    for task in flows.iter().flat_map(|flow| &flow.nodes).map(|node| &node.task).chain(beside) {
        let body = tasks.entry(&task.name).or_insert_with(|| &task.body);
        if !Arc::ptr_eq(body, &task.body) {
            problems.push(format!(
                "two tasks are named `{}`: a program runs a task by its name, so each needs its own",
                task.name
            ));
            *body = &task.body;
        }
    }
    if problems.is_empty() { Ok(compiled) } else { Err(CompileError { problems }) }
}

impl Compiled {
    /// Writes `DIR/<flow id>.json` for every flow and `DIR/limits.json`, as `python -m ostro compile` does.
    pub fn write(&self, directory: &Path) -> io::Result<()> {
        fs::create_dir_all(directory)?;
        let file = |name: &str, value: &Value| {
            let text = dumps(value, PrettyFormatter::new())?;
            fs::write(directory.join(format!("{name}.json")), format!("{text}\n"))
        };
        for (id, ir) in &self.flows {
            file(id, ir)?;
        }
        file(LIMITS, &json!(self.limits))
    }
}

struct Compilation<'a> {
    flow: &'a Flow,
    problems: &'a mut Vec<String>,
    limits: &'a mut BTreeMap<String, u32>,
}

/// What a message is about, in a flow.
#[derive(Clone, Copy)]
enum About<'a> {
    Flow,
    Param(&'a str),
    Task(&'a Node),
    Input(&'a Node, &'a str),
}

impl Compilation<'_> {
    fn problem(&mut self, about: About<'_>, message: impl fmt::Display) {
        let mut place = format!("flow `{}`", self.flow.id);
        let _ = match about {
            About::Flow => Ok(()),
            About::Param(name) => write!(place, ", parameter `{name}`"),
            About::Task(node) => write!(place, ", task `{}` ({})", node.id, line(node)),
            About::Input(node, name) => write!(place, ", task `{}` ({}), input `{name}`", node.id, line(node)),
        };
        self.problems.push(format!("{place}: {message}"));
    }

    fn flow(mut self, program: &str, pool: &str) -> Value {
        let flow = self.flow;
        for (what, text) in [("id", &flow.id), ("namespace", &flow.namespace)] {
            if bad_id(text) {
                self.problem(
                    About::Flow,
                    format!("the {what} must be 1 to 250 letters, digits, `_`, `.` or `-`, not {text:?}"),
                );
            }
        }
        let params = self.params();
        let (mut ids, mut told) = (BTreeSet::new(), BTreeSet::new());
        for node in &flow.nodes {
            if bad_id(&node.id) {
                self.problem(About::Task(node), "the id must be 1 to 250 letters, digits, `_`, `.` or `-`");
            } else if !ids.insert(&node.id) && told.insert(&node.id) {
                self.problem(About::Task(node), "the id is used by more than one task; give each its own with named()");
            }
        }
        let tasks: Vec<Value> = flow.nodes.iter().map(|node| self.task(node, program)).collect();
        for &(at, why) in &flow.problems {
            self.problem(About::Flow, format!("{why} ({}:{})", file_name(at.file()), at.line()));
        }
        if let Some(cycle) = cycle(flow) {
            self.problem(About::Flow, format!("tasks wait for each other in a cycle: {cycle}"));
        }
        if tasks.len() > MOST_TASKS {
            self.problem(About::Flow, format!("more than {MOST_TASKS} tasks"));
        }
        let catch_up = match flow.catch_up {
            CatchUp::None => json!("none"),
            CatchUp::Latest => json!("latest"),
            CatchUp::All(window) => {
                json!({"all": {"window_ms": self.duration(About::Flow, "the catch_up window", window, 1)}})
            }
        };
        self.count(About::Flow, "max_active_runs", flow.max_active_runs);
        self.count(About::Flow, "max_active_tasks", flow.max_active_tasks);
        let mut ir = json!({
            "format": FORMAT,
            "id": flow.id,
            "namespace": flow.namespace,
            "version": "",
            "image": IMAGE,
            "pool": pool,
            "params": params,
            "schedule": flow.schedule.as_ref().map(|schedule| self.schedule(schedule)),
            "catch_up": catch_up,
            "max_active_runs": flow.max_active_runs,
            "max_active_tasks": flow.max_active_tasks,
            "tasks": tasks,
        });
        // Writing a `Value` into memory cannot fail.
        ir["version"] = sha256(&dumps(&ir, CompactFormatter).unwrap_or_default()).into();
        ir
    }

    fn params(&mut self) -> Value {
        let mut params = Map::new();
        for param in &self.flow.params {
            let name = param.name.as_str();
            let about = About::Param(name);
            if !identifier(name) {
                self.problem(about, "a name is letters, digits and `_`, and does not start with a digit");
            }
            let port = match &param.port {
                Ok(port) if port.inline => port,
                Ok(_) => {
                    self.problem(about, "flow parameters are passed inline, Ref is not allowed");
                    continue;
                }
                Err(why) => {
                    self.problem(about, why);
                    continue;
                }
            };
            let mut entry = json!({"type": written(&port.ty)});
            match &param.default {
                Some(default) => entry["default"] = self.constant(about, default, Some(port)),
                None if self.flow.schedule.is_some() => {
                    self.problem(about, "a scheduled flow gets no parameters, so this one needs a default");
                }
                None => {}
            }
            if params.insert(name.to_owned(), entry).is_some() {
                self.problem(about, "two parameters have this name");
            }
        }
        Value::Object(params)
    }

    fn task(&mut self, node: &Node, program: &str) -> Value {
        let about = About::Task(node);
        let task = &node.task;
        let signature = match &task.signature {
            Ok(signature) => Some(signature),
            Err(why) => {
                match why.strip_prefix("input `").and_then(|rest| rest.split_once("`: ")) {
                    Some((input, why)) => self.problem(About::Input(node, input), why),
                    None => self.problem(about, why),
                }
                None
            }
        };
        let inputs = signature.map_or_else(Vec::new, |signature| self.inputs(node, signature));
        let outputs: Vec<Value> = signature
            .and_then(|signature| signature.output.as_ref())
            .map(|port| json!({"name": OUTPUT, "type": written(&port.ty), "inline": port.inline}))
            .into_iter()
            .collect();
        let after: BTreeSet<&str> = node.after.iter().map(|&other| self.flow.nodes[other].id.as_str()).collect();
        let Retry { max_attempts, delay, backoff, max_delay } = task.retry;
        self.count(about, "max_attempts", max_attempts);
        if !(backoff.is_finite() && backoff >= 1.0) {
            self.problem(about, format!("retry backoff must be a finite number of 1 or more, not {backoff}"));
        }
        let retry = json!({
            "max_attempts": max_attempts,
            "delay_ms": self.duration(about, "retry delay", delay, 0),
            "backoff": backoff,
            "max_delay_ms": self.duration(about, "retry max_delay", max_delay, 0),
        });
        let timeout = task.timeout.map(|timeout| self.duration(about, "timeout", timeout, 1));
        let command = [program, "ostro", "task", &task.name].map(|word| ascii(&json!(word).to_string())).join(", ");
        json!({
            "id": node.id,
            "kind": "container",
            // Both as the Python compiler writes a command in the pool's image, byte for byte.
            "entrypoint": format!(r#"{{"command": [{command}]}}"#),
            "code_hash": sha256(&format!(r#"{{"command": [{command}], "image": null}}"#)),
            "inputs": inputs,
            "after": after,
            "rule": task.rule.word(),
            "outputs": outputs,
            "retry": retry,
            "timeout_ms": timeout,
            "lease_ms": self.duration(about, "lease", task.lease, 1),
            "limits": self.task_limits(node),
            "resources": {},
            "mode": "warm",
        })
    }

    /// The task's inputs, after checking the edge each makes.
    fn inputs(&mut self, node: &Node, signature: &Signature) -> Vec<Value> {
        let declared = signature.inputs.as_deref().unwrap_or_default();
        for (name, _) in &node.args {
            if !declared.iter().any(|(declared, _)| declared == name) {
                self.problem(About::Input(node, name), format!("`{}` has no such input", node.task.name));
            }
        }
        let mut inputs = Vec::new();
        for (name, reader) in declared {
            let about = About::Input(node, name);
            if !identifier(name) {
                self.problem(about, "a name is letters, digits and `_`, and does not start with a digit");
            }
            let mut given = node.args.iter().filter(|(given, _)| given == name);
            let Some((_, arg)) = given.next() else {
                self.problem(about, "it is not given: bind it with with() or constant()");
                continue;
            };
            if given.next().is_some() {
                self.problem(about, "it is given twice");
            }
            let from = match arg {
                Arg::Constant(value) => json!({"constant": self.constant(about, value, Some(reader))}),
                Arg::Handle(handle) if handle.flow != self.flow.serial => {
                    self.problem(about, "gets a handle of another flow; handles cannot be shared between flows");
                    continue;
                }
                Arg::Handle(handle) => match handle.source {
                    Source::Param(number) => {
                        let param = &self.flow.params[number];
                        if let Ok(writer) = &param.port {
                            self.edge(about, reader, writer, &format!("flow parameter `{}`", param.name));
                        }
                        json!({"param": param.name})
                    }
                    Source::Task(number) => {
                        let upstream = &self.flow.nodes[number];
                        // Types that are unknown have a problem of their own: one report per mistake.
                        if let Ok(signature) = &upstream.task.signature {
                            let origin = format!("task `{}`", upstream.id);
                            match &signature.output {
                                Some(writer) => self.edge(about, reader, writer, &origin),
                                None => self.problem(about, format!("{origin} returns nothing")),
                            }
                        }
                        json!({"output": {"task": upstream.id, "name": OUTPUT}})
                    }
                },
            };
            inputs.push(json!({"name": name, "from": from}));
        }
        inputs
    }

    fn edge(&mut self, about: About<'_>, reader: &Port, writer: &Port, origin: &str) {
        let problem = format!("expects {reader} but {origin} gives {writer}");
        if reader.inline != writer.inline {
            self.problem(about, format!("{problem}; a Ref and an inline value do not convert into each other"));
        } else if let Some(why) = mismatch(&reader.ty, &writer.ty) {
            // The detail names the field that differs; for two plain types it would only repeat them.
            let plain = format!("expected {}, got {}", render(&reader.ty), render(&writer.ty));
            self.problem(about, if why == plain { problem } else { format!("{problem}: {why}") });
        }
    }

    /// A value written in the flow, checked against the type it is for.
    fn constant(&mut self, about: About<'_>, value: &Result<Value, String>, port: Option<&Port>) -> Value {
        let value = match value {
            Ok(value) => value,
            Err(why) => {
                self.problem(about, format!("a constant must be JSON: {why}"));
                return Value::Null;
            }
        };
        if let Some(port) = port {
            if !port.inline {
                self.problem(about, format!("expects {port}, which only a task's output can give"));
            } else if let Some(why) = fits(&port.ty, value) {
                self.problem(about, format!("the constant {} does not fit {port}: {why}", short(value)));
            }
        }
        value.clone()
    }

    fn task_limits(&mut self, node: &Node) -> Vec<Value> {
        let about = About::Task(node);
        let mut names = BTreeSet::new();
        let mut uses = Vec::new();
        for &(limit, weight) in &node.task.limits {
            if limit.name.is_empty() || limit.name.len() > 250 || limit.name.contains('\0') {
                let name = limit.name;
                self.problem(about, format!("a limit's name has 1 to 250 bytes and no zero character, not {name:?}"));
            }
            if !names.insert(limit.name) {
                self.problem(about, format!("limit `{}` is named twice", limit.name));
            }
            let capacity = *self.limits.entry(limit.name.to_owned()).or_insert(limit.capacity);
            if capacity != limit.capacity {
                self.problem(
                    about,
                    format!("limit `{}` is declared with capacities {capacity} and {}", limit.name, limit.capacity),
                );
            }
            self.count(about, &format!("the weight of limit `{}`", limit.name), weight);
            self.count(about, &format!("the capacity of limit `{}`", limit.name), limit.capacity);
            if weight > limit.capacity {
                self.problem(
                    about,
                    format!(
                        "needs {weight} of limit `{}`, whose capacity is {}, so it never runs",
                        limit.name, limit.capacity
                    ),
                );
            }
            uses.push(json!({"name": limit.name, "weight": weight}));
        }
        uses
    }

    fn schedule(&mut self, schedule: &Schedule) -> Value {
        match &schedule.0 {
            Due::Cron { expression, tz } => {
                if let Some(why) = cron_problem(expression) {
                    self.problem(About::Flow, format!("cron `{expression}`: {why}"));
                }
                if !known_time_zone(tz) {
                    self.problem(About::Flow, format!("unknown time zone `{tz}`"));
                }
                json!({"kind": "cron", "expression": expression, "tz": tz, "interval": false})
            }
            Due::Every { interval, anchor } => {
                if !(1000..=LONGEST).contains(&interval.as_millis()) {
                    self.problem(About::Flow, "an interval must be between one second and ten years");
                }
                let ms = |duration: Duration| i64::try_from(duration.as_millis()).unwrap_or(i64::MAX);
                let anchor = match anchor.duration_since(SystemTime::UNIX_EPOCH) {
                    Ok(since) => ms(since),
                    Err(before) => -ms(before.duration()),
                };
                // The years 1 to 9998.
                if !(-62_135_596_800_000..=253_370_764_799_999).contains(&anchor) {
                    self.problem(About::Flow, "the anchor of every() is out of range");
                }
                json!({"kind": "every", "ms": ms(*interval), "anchor": anchor, "interval": false})
            }
            Due::Unreadable(why) => {
                self.problem(About::Flow, why);
                Value::Null
            }
        }
    }

    fn count(&mut self, about: About<'_>, what: &str, count: u32) {
        if count == 0 {
            let most = u32::MAX;
            self.problem(about, format!("{what} must be a whole number from 1 to {most}, not {count}"));
        }
    }

    fn duration(&mut self, about: About<'_>, what: &str, duration: Duration, least: u128) -> i64 {
        let ms = duration.as_millis();
        if !(least..=LONGEST).contains(&ms) {
            self.problem(about, format!("{what} must be between {least} ms and ten years, not {duration:?}"));
        }
        i64::try_from(ms).unwrap_or(i64::MAX)
    }
}

/// `main.rs:12`, where the task is called.
fn line(node: &Node) -> String {
    format!("{}:{}", file_name(node.at.file()), node.at.line())
}

fn file_name(path: &str) -> &str {
    path.rsplit(['/', '\\']).next().unwrap_or(path)
}

fn bad_id(text: &str) -> bool {
    let plain = text.chars().all(|c| c.is_ascii_alphanumeric() || "_.-".contains(c));
    !(1..=250).contains(&text.len()) || !plain || text == "." || text == ".."
}

/// Whether the runner takes `name` for the file of an input.
fn identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_alphabetic() || c == '_') && chars.all(|c| c.is_alphanumeric() || c == '_')
}

/// Some tasks of a cycle, each waiting for the next, if there is one.
fn cycle(flow: &Flow) -> Option<String> {
    // Which tasks each waits for, and how: by its inputs in the order of their names, then by `after`.
    let waits: Vec<Vec<(usize, String)>> = flow
        .nodes
        .iter()
        .map(|node| {
            let mut data: Vec<(&String, usize)> = node
                .args
                .iter()
                .filter_map(|(name, arg)| match arg {
                    Arg::Handle(handle) if handle.flow == flow.serial => match handle.source {
                        Source::Task(other) => Some((name, other)),
                        Source::Param(_) => None,
                    },
                    _ => None,
                })
                .collect();
            data.sort_unstable();
            let data = data.into_iter().map(|(name, other)| (other, format!("input `{name}`")));
            data.chain(node.after.iter().map(|&other| (other, "after".to_owned()))).collect()
        })
        .collect();
    // Takes away, again and again, the tasks that wait for nothing left. What stays is on a cycle or behind one.
    let mut left: BTreeSet<usize> = (0..waits.len()).collect();
    loop {
        let free: Vec<usize> =
            left.iter().copied().filter(|&node| !waits[node].iter().any(|(other, _)| left.contains(other))).collect();
        if free.is_empty() {
            break;
        }
        for node in free {
            left.remove(&node);
        }
    }
    // Each task left waits for one left: following them comes back to one already seen.
    let (mut path, mut steps) = (vec![*left.first()?], Vec::new());
    loop {
        let last = *path.last()?;
        let (next, how) = waits[last].iter().find(|(other, _)| left.contains(other))?;
        steps.push(format!("`{}` waits for `{}` ({how})", flow.nodes[last].id, flow.nodes[*next].id));
        if let Some(start) = path.iter().position(|node| node == next) {
            return Some(steps[start..].join(", "));
        }
        path.push(*next);
    }
}

/// A constant as a message shows it: sixty bytes of it at most.
fn short(value: &Value) -> String {
    let text = value.to_string();
    if text.len() <= 60 {
        return text;
    }
    let cut = (0..=57).rev().find(|&at| text.is_char_boundary(at)).unwrap_or_default();
    format!("{}...", &text[..cut])
}

/// By the machine's own time zones, as the Python compiler has it. Where there are none, the server's check is left
/// to tell: it has the database that the runs go by.
fn known_time_zone(tz: &str) -> bool {
    let zones = Path::new("/usr/share/zoneinfo");
    let name = !tz.is_empty() && !tz.starts_with('/') && !tz.split('/').any(|part| part == "..");
    name && (!zones.is_dir() || zones.join(tz).is_file())
}

/// What is wrong with a cron expression, by the grammar the core reads, or `None`.
fn cron_problem(expression: &str) -> Option<String> {
    const MONTHS: [&str; 12] = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
    const WEEKDAYS: [&str; 7] = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];
    let lower = expression.to_lowercase();
    let &[minutes, hours, days, months, weekdays] = lower.split_whitespace().collect::<Vec<_>>().as_slice() else {
        return Some("expected five fields".into());
    };
    let number = |text: &str, low: usize, high: usize, names: &[&str]| {
        let named = names.iter().position(|name| *name == text).map(|at| low + at);
        let digits = !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
        let value = named.or_else(|| digits.then(|| text.parse().ok()).flatten());
        match value {
            Some(value) if (low..=high).contains(&value) => Ok(()),
            _ => Err(format!("`{text}` is not understood")),
        }
    };
    // `*`, `5`, `1-5`, `22-2`, `*/15`, `10-30/5`, `5/10` and lists of them.
    let part = |part: &str, low: usize, high: usize, names: &[&str]| {
        let (values, step) = part.split_once('/').map_or((part, None), |(values, step)| (values, Some(step)));
        step.map_or(Ok(()), |step| number(step, 1, 127, &[]))?;
        if values == "*" {
            return Ok(());
        }
        let (start, end) = values.split_once('-').map_or((values, None), |(start, end)| (start, Some(end)));
        number(start, low, high, names)?;
        end.map_or(Ok(()), |end| number(end, low, high, names))
    };
    let field = |text: &str, low, high, names: &[&str]| text.split(',').try_for_each(|p| part(p, low, high, names));
    let checked = field(minutes, 0, 59, &[])
        .and_then(|()| field(hours, 0, 23, &[]))
        // `L`: the month's last day.
        .and_then(|()| days.split(',').filter(|day| *day != "l").try_for_each(|day| part(day, 1, 31, &[])))
        .and_then(|()| field(months, 1, 12, &MONTHS))
        .and_then(|()| {
            weekdays.split(',').try_for_each(|day| match day.split_once('#') {
                // `5#3`: the third Friday.
                Some((day, which)) => number(day, 0, 7, &WEEKDAYS).and_then(|()| number(which, 1, 5, &[])),
                None => part(day, 0, 7, &WEEKDAYS),
            })
        });
    checked.err()
}

/// `value` as Python's `json.dumps` writes it, laid out as `layout` says.
fn dumps(value: &Value, layout: impl Formatter) -> serde_json::Result<String> {
    let mut text = Vec::new();
    value.serialize(&mut Serializer::with_formatter(&mut text, Python(layout)))?;
    Ok(ascii(&String::from_utf8_lossy(&text)))
}

/// A layout of `serde_json`'s, with floats written as Python writes them.
struct Python<F>(F);

macro_rules! laid_out {
    ($($method:ident($($argument:ident: $type:ty)?)),*) => {$(
        fn $method<W: ?Sized + io::Write>(&mut self, writer: &mut W $(, $argument: $type)?) -> io::Result<()> {
            self.0.$method(writer $(, $argument)?)
        }
    )*};
}

impl<F: Formatter> Formatter for Python<F> {
    laid_out!(begin_array(), end_array(), begin_array_value(first: bool), end_array_value(), begin_object());
    laid_out!(end_object(), begin_object_key(first: bool), begin_object_value(), end_object_value());

    fn write_f64<W: ?Sized + io::Write>(&mut self, writer: &mut W, number: f64) -> io::Result<()> {
        writer.write_all(float(number).as_bytes())
    }
}

/// A float as Python's `repr` writes it. The digits are `serde_json`'s, which breaks a tie between two shortest forms as
/// Python does; the form differs for small numbers only, scientific below 1e-4 and with two digits of exponent at least.
pub(crate) fn float(number: f64) -> String {
    let written = Number::from_f64(number).map(|number| number.to_string()).unwrap_or_default();
    if let Some((digits, exponent)) = written.split_once("e-") {
        return format!("{digits}e-{exponent:0>2}");
    }
    let unsigned = written.trim_start_matches('-');
    match unsigned.strip_prefix("0.0000").and_then(|digits| digits.split_at_checked(1)) {
        Some((first, rest)) => {
            let sign = if number < 0.0 { "-" } else { "" };
            let point = if rest.is_empty() { "" } else { "." };
            format!("{sign}{first}{point}{rest}e-05")
        }
        None => written,
    }
}

/// JSON text all in ASCII, as Python's `json.dumps` writes it: the hashes are of that text. What is above `~` is only
/// ever inside a string, and `serde_json` has escaped the rest as Python does.
fn ascii(json: &str) -> String {
    let mut out = String::with_capacity(json.len());
    for c in json.chars() {
        if c <= '~' {
            out.push(c);
            continue;
        }
        for unit in c.encode_utf16(&mut [0; 2]) {
            let _ = write!(out, "\\u{unit:04x}");
        }
    }
    out
}

fn sha256(text: &str) -> String {
    Sha256::digest(text.as_bytes()).iter().map(|byte| format!("{byte:02x}")).collect()
}
