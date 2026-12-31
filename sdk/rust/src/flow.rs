//! A flow: its parameters, the calls of tasks that wire them together, and when it runs.

use std::panic::Location;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::Task;
use crate::describe::{Port, describe, port};
use crate::lossless;
use crate::task::Def;

/// A task's output or a flow's parameter, to bind another task's input to. It is good only in the flow that made it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Handle {
    pub(crate) flow: u64,
    pub(crate) source: Source,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    Param(usize),
    Task(usize),
}

#[derive(Clone)]
pub(crate) enum Arg {
    Handle(Handle),
    /// The value, or why it is not JSON.
    Constant(Result<Value, String>),
}

/// One use of a task with what its inputs are bound to, for [`Flow::call`].
#[derive(Clone)]
pub struct Call {
    pub(crate) task: Def,
    pub(crate) id: Option<String>,
    pub(crate) args: Vec<(String, Arg)>,
}

impl<O> From<&Task<O>> for Call {
    fn from(task: &Task<O>) -> Self {
        Self { task: task.def.clone(), id: None, args: Vec::new() }
    }
}

impl Call {
    #[must_use]
    pub fn with(mut self, input: &str, from: Handle) -> Self {
        self.args.push((input.to_owned(), Arg::Handle(from)));
        self
    }

    #[must_use]
    pub fn constant(mut self, input: &str, value: impl Serialize) -> Self {
        let value = lossless::to_value(&value);
        self.args.push((input.to_owned(), Arg::Constant(value)));
        self
    }

    #[must_use]
    pub fn named(mut self, id: &str) -> Self {
        self.id = Some(id.to_owned());
        self
    }
}

/// When a flow runs by itself.
#[derive(Debug, Clone)]
pub struct Schedule(pub(crate) Due);

#[derive(Debug, Clone)]
pub(crate) enum Due {
    Cron { expression: String, tz: String },
    Every { interval: Duration, anchor: SystemTime },
    Unreadable(String),
}

/// Five-field cron in the time zone `tz`, such as `cron("30 6 * * mon-fri", "Europe/Berlin")`.
pub fn cron(expression: &str, tz: &str) -> Schedule {
    Schedule(Due::Cron { expression: expression.to_owned(), tz: tz.to_owned() })
}

/// Every day at `at`, written `HH:MM`, in the time zone `tz`.
pub fn daily(at: &str, tz: &str) -> Schedule {
    let number = |text: &str, most: u8| {
        // `parse` alone takes a sign.
        let digits = text.len() == 2 && text.bytes().all(|byte| byte.is_ascii_digit());
        text.parse::<u8>().ok().filter(|number| digits && *number <= most)
    };
    match at.split_once(':').and_then(|(hour, minute)| number(hour, 23).zip(number(minute, 59))) {
        Some((hour, minute)) => cron(&format!("{minute} {hour} * * *"), tz),
        None => Schedule(Due::Unreadable(format!("daily({at:?}): write the time as HH:MM, such as \"03:00\""))),
    }
}

/// Every `interval`, counted from 1970-01-01 00:00 UTC, so that runs fall on whole hours and days.
pub fn every(interval: Duration) -> Schedule {
    every_from(interval, SystemTime::UNIX_EPOCH)
}

/// Every `interval`, counted from `anchor`: it sets the phase, not a start date.
pub fn every_from(interval: Duration, anchor: SystemTime) -> Schedule {
    Schedule(Due::Every { interval, anchor })
}

/// What happens to due times that passed while nothing handled them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CatchUp {
    /// A run is started only when exactly one has passed.
    #[default]
    None,
    /// One run, for the latest.
    Latest,
    /// One run for each inside this window before now.
    All(Duration),
}

pub(crate) struct Param {
    pub(crate) name: String,
    pub(crate) port: Result<Port, String>,
    pub(crate) default: Option<Result<Value, String>>,
}

pub(crate) struct Node {
    pub(crate) id: String,
    pub(crate) task: Def,
    pub(crate) args: Vec<(String, Arg)>,
    pub(crate) after: Vec<usize>,
    /// Where the call is in the source.
    pub(crate) at: &'static Location<'static>,
}

/// A graph of tasks with its parameters. Built by calls in the order written; checked and written out by the compile
/// step.
pub struct Flow {
    pub(crate) serial: u64,
    pub(crate) namespace: String,
    pub(crate) id: String,
    pub(crate) params: Vec<Param>,
    pub(crate) nodes: Vec<Node>,
    /// What was wrong with a call of `after`, told with every other problem.
    pub(crate) problems: Vec<(&'static Location<'static>, &'static str)>,
    pub(crate) schedule: Option<Schedule>,
    pub(crate) catch_up: CatchUp,
    pub(crate) max_active_runs: u32,
    pub(crate) max_active_tasks: u32,
}

impl Flow {
    pub fn new(namespace: &str, id: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self {
            serial: NEXT.fetch_add(1, Ordering::Relaxed),
            namespace: namespace.to_owned(),
            id: id.to_owned(),
            params: Vec::new(),
            nodes: Vec::new(),
            problems: Vec::new(),
            schedule: None,
            catch_up: CatchUp::None,
            max_active_runs: 16,
            max_active_tasks: 16,
        }
    }

    #[must_use]
    pub fn schedule(mut self, schedule: Schedule) -> Self {
        self.schedule = Some(schedule);
        self
    }

    #[must_use]
    pub fn catch_up(mut self, catch_up: CatchUp) -> Self {
        self.catch_up = catch_up;
        self
    }

    /// Runs of this flow that run at once; 16 unless said.
    #[must_use]
    pub fn max_active_runs(mut self, most: u32) -> Self {
        self.max_active_runs = most;
        self
    }

    /// Tasks of one run that may hold a place on a worker at once; 16 unless said.
    #[must_use]
    pub fn max_active_tasks(mut self, most: u32) -> Self {
        self.max_active_tasks = most;
        self
    }

    /// A parameter of type `T` that every run must be given.
    pub fn param<T: DeserializeOwned>(&mut self, name: &str) -> Handle {
        self.add_param::<T>(name, None)
    }

    /// A parameter with the value of a run that is not given one.
    pub fn param_or<T: Serialize + DeserializeOwned>(&mut self, name: &str, default: T) -> Handle {
        let default = lossless::to_value(&default);
        self.add_param::<T>(name, Some(default))
    }

    fn add_param<T: DeserializeOwned>(&mut self, name: &str, default: Option<Result<Value, String>>) -> Handle {
        let port = describe::<T>().and_then(port);
        self.params.push(Param { name: name.to_owned(), port, default });
        Handle { flow: self.serial, source: Source::Param(self.params.len() - 1) }
    }

    /// Adds a task to the graph and gives the handle of its output.
    #[track_caller]
    pub fn call(&mut self, call: impl Into<Call>) -> Handle {
        let Call { task, id, args } = call.into();
        let id = id.unwrap_or_else(|| {
            let taken = |id: &str| self.nodes.iter().any(|node| node.id == id);
            let mut id = task.name.clone();
            let mut number = 1;
            while taken(&id) {
                number += 1;
                id = format!("{}_{number}", task.name);
            }
            id
        });
        self.nodes.push(Node { id, task, args, after: Vec::new(), at: Location::caller() });
        Handle { flow: self.serial, source: Source::Task(self.nodes.len() - 1) }
    }

    /// Makes `downstream`'s task wait for those of `upstream` without passing data.
    #[track_caller]
    pub fn after(&mut self, downstream: Handle, upstream: &[Handle]) {
        let at = Location::caller();
        let serial = self.serial;
        let node = |handle: &Handle| match handle.source {
            _ if handle.flow != serial => Err("after() got a handle of another flow; handles cannot be shared"),
            Source::Param(_) => Err("after() got a flow parameter; it orders tasks only"),
            Source::Task(node) => Ok(node),
        };
        match (node(&downstream), upstream.iter().map(node).collect::<Result<Vec<_>, _>>()) {
            (Ok(downstream), Ok(upstream)) => self.nodes[downstream].after.extend(upstream),
            (Err(why), _) | (_, Err(why)) => self.problems.push((at, why)),
        }
    }
}
