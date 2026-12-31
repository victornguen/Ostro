//! Flows and their tasks in Rust.
//!
//! A project builds one program that is both the compiler of its flows (`PROGRAM ostro compile --out DIR`) and the
//! tasks themselves (`PROGRAM ostro task NAME`, which a worker starts). Its `main` hands the flows to [`main`].

mod compile;
mod describe;
mod flow;
mod lossless;
mod run;
mod task;
#[cfg(test)]
mod tests;
mod types;

use std::fmt;
use std::io::Write as _;
use std::path::PathBuf;
use std::process::ExitCode;

use task::Def;

pub use compile::{CompileError, Compiled, compile};
pub use flow::{Call, CatchUp, Flow, Handle, Schedule, cron, daily, every, every_from};
pub use run::{Context, Output, context};
pub use task::{Limit, Retry, Rule, Task, task};
pub use types::{Date, DateTime, Decimal, Ref, Table};

/// What went wrong, in words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error(pub(crate) String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

/// What a task's function may return, so that `?` takes any error.
pub type Result<T, E = Box<dyn std::error::Error + Send + Sync>> = std::result::Result<T, E>;

const USAGE: &str = "usage:
  PROGRAM ostro compile --out DIR [--program NAME_OR_PATH] [--pool POOL]
      writes DIR/<flow id>.json for every flow, and DIR/limits.json. --program is how a worker is to start this
      program, as its operator lists it in OSTRO_COMMANDS: its file name unless said. --pool is `default` unless said.
  PROGRAM ostro task NAME
      runs one task; this is what a worker starts";

/// Runs `PROGRAM ostro compile` or `PROGRAM ostro task` for `flows`. Call it from `main`; a program with a command
/// line of its own calls it when its first argument is `ostro`. A program with tasks that none of its flows calls, such
/// as those only flows declared in Python call, is a [`Program`].
pub fn main(flows: Vec<Flow>) -> ExitCode {
    flows.into_iter().fold(Program::new(), Program::flow).main()
}

/// What a program has: its flows, and the tasks beside them that a worker may ask it for.
///
/// ```no_run
/// # let flow = ostro::Flow::new("examples", "orders");
/// let score = ostro::task("score", |(): ()| -> ostro::Result<i64> { Ok(1) });
/// ostro::Program::new().flow(flow).task(&score).main();
/// ```
#[derive(Default)]
pub struct Program {
    flows: Vec<Flow>,
    tasks: Vec<Def>,
}

impl Program {
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn flow(mut self, flow: Flow) -> Self {
        self.flows.push(flow);
        self
    }

    /// A task that `ostro task` runs though no flow here calls it.
    #[must_use]
    pub fn task<O>(mut self, task: &Task<O>) -> Self {
        self.tasks.push(task.def.clone());
        self
    }

    /// Runs `ostro compile` or `ostro task`, as the process's arguments say.
    pub fn main(self) -> ExitCode {
        let arguments: Result<Vec<String>, _> =
            std::env::args_os().skip(1).map(std::ffi::OsString::into_string).collect();
        let arguments = match arguments {
            Ok(arguments) => arguments,
            Err(argument) => {
                eprintln!("an argument is not UTF-8: {argument:?}\n{USAGE}");
                return ExitCode::from(2);
            }
        };
        let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
        match arguments.as_slice() {
            ["ostro", "compile", options @ ..] => compile_command(&self, options),
            ["ostro", "task", name] => task_command(&self, name),
            _ => {
                eprintln!("{USAGE}");
                ExitCode::from(2)
            }
        }
    }
}

fn compile_command(has: &Program, mut options: &[&str]) -> ExitCode {
    let (mut out, mut program, mut pool) = (None, None, "default".to_owned());
    while let [first, rest @ ..] = options {
        // `--out DIR` or `--out=DIR`.
        let (option, value, rest) = match (first.split_once('='), rest) {
            (Some((option, value)), rest) => (option, value, rest),
            (None, [value, rest @ ..]) => (*first, *value, rest),
            (None, []) => break,
        };
        match option {
            "--out" => out = Some(PathBuf::from(value)),
            "--program" => program = Some(value.to_owned()),
            "--pool" => value.clone_into(&mut pool),
            _ => break,
        }
        options = rest;
    }
    let (Some(out), []) = (out, options) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let program = program.or_else(|| Some(std::env::current_exe().ok()?.file_name()?.to_str()?.to_owned()));
    let Some(program) = program else {
        eprintln!("this program's file name cannot be told: give --program");
        return ExitCode::FAILURE;
    };
    match compile::compile_program(&has.flows, &has.tasks, &program, &pool) {
        Ok(compiled) => match compiled.write(&out) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("cannot write to {}: {error}", out.display());
                ExitCode::FAILURE
            }
        },
        // Nothing is written: a set of flows is published whole or not at all.
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn task_command(program: &Program, name: &str) -> ExitCode {
    if attempted(program, name) { ExitCode::SUCCESS } else { ExitCode::FAILURE }
}

/// Runs one attempt of the task `name`. If it fails, prints why and says so.
fn attempted(program: &Program, name: &str) -> bool {
    let done = run::refused_contract().map_or_else(|| run_task(program, name), Err);
    let Err(reason) = done else { return true };
    // The worker takes the last line of the output for people who read the log: one line, after all the task printed.
    let _ = std::io::stdout().flush();
    // What the task printed may not have ended its line.
    eprintln!("\n{}", reason.lines().collect::<Vec<_>>().join(" "));
    false
}

fn run_task(program: &Program, name: &str) -> Result<(), String> {
    let called = program.flows.iter().flat_map(|flow| &flow.nodes).map(|node| &node.task);
    let task = called.chain(&program.tasks).find(|task| task.name == name);
    let task = task.ok_or_else(|| format!("this program has no task named `{name}`"))?;
    let directory =
        |variable: &str| std::env::var_os(variable).map(PathBuf::from).ok_or_else(|| format!("{variable} is not set"));
    let (inside, out) = (directory("OSTRO_IN")?, directory("OSTRO_OUT")?);
    run::attempt(run::variable)?;
    task.run(&inside, &out)
}
