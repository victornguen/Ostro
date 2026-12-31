//! A task: a named function, what it takes and gives, and the options of the Python SDK's `@task`.

use std::fmt;
use std::fs;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::describe::{Port, describe, describe_inputs, port, written};
use crate::lossless;
use crate::run::{Context, Output, caught, inputs, tested};
use crate::types::{Spoiled, watched};
use crate::{Call, Error, Handle};

/// Attempts that may fail in the task's own code, the first included, and the waits between them.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Retry {
    pub max_attempts: u32,
    pub delay: Duration,
    /// Each delay is the one before times this; 1 or more.
    pub backoff: f64,
    pub max_delay: Duration,
}

impl Default for Retry {
    /// One attempt: no retry.
    fn default() -> Self {
        Self { max_attempts: 1, delay: Duration::from_secs(60), backoff: 1.0, max_delay: Duration::from_secs(3600) }
    }
}

/// A named capacity shared by every task that uses it, across flows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limit {
    pub name: &'static str,
    pub capacity: u32,
}

/// When a task is ready, by how the tasks before it ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Rule {
    #[default]
    AllSuccess,
    /// The input made of what a task that did not succeed would have given is then empty: take it as an `Option`. An
    /// input by reference cannot be one, so a task that takes `Ref<..>` of a task that failed fails too.
    AllDone,
    AnyFailed,
}

impl Rule {
    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::AllSuccess => "all_success",
            Self::AllDone => "all_done",
            Self::AnyFailed => "any_failed",
        }
    }
}

/// What a task takes and gives.
#[derive(Debug, Clone)]
pub struct Signature {
    /// In the order declared. `None` for a function that takes `()`.
    pub(crate) inputs: Option<Vec<(&'static str, Port)>>,
    pub(crate) output: Option<Port>,
}

/// The longest schema of a value by reference that the core keeps.
const LONGEST_SCHEMA: usize = 16_384;

type Body = dyn Fn(&Signature, &Path, &Path) -> Result<(), String> + Send + Sync;

#[derive(Clone)]
pub(crate) struct Def {
    pub(crate) name: String,
    /// Why the types cannot be described, if they cannot: told by the compile step, with every other problem.
    pub(crate) signature: Result<Signature, String>,
    pub(crate) body: Arc<Body>,
    pub(crate) retry: Retry,
    pub(crate) timeout: Option<Duration>,
    pub(crate) lease: Duration,
    pub(crate) rule: Rule,
    pub(crate) limits: Vec<(Limit, u32)>,
}

impl Def {
    /// Reads the inputs in `inside`, calls the function and writes its output under `out`. The error is the reason the
    /// attempt fails.
    pub(crate) fn run(&self, inside: &Path, out: &Path) -> Result<(), String> {
        let signature = self.signature.as_ref().map_err(Clone::clone)?;
        caught(|| (self.body)(signature, inside, out))
    }
}

/// A named function that a flow can call. `O` is what it returns.
pub struct Task<O> {
    pub(crate) def: Def,
    output: PhantomData<fn() -> O>,
}

fn signature<I: DeserializeOwned, O: Output>() -> Result<Signature, String> {
    let inputs = describe_inputs::<I>().map_err(|why| match why.strip_prefix("field ") {
        // A field of the struct a task takes is an input of it.
        Some(rest) => format!("input {rest}"),
        None => format!("its inputs: {why}"),
    })?;
    let inputs = inputs.map(|inputs| {
        inputs
            .into_iter()
            .map(|(name, ty)| match port(ty) {
                Ok(port) => Ok((name, port)),
                Err(why) => Err(format!("input `{name}`: {why}")),
            })
            .collect::<Result<Vec<_>, String>>()
    });
    let output = describe::<O>().map_err(|why| format!("its output: {why}"))?;
    let output =
        if output["kind"] == "none" { None } else { Some(port(output).map_err(|why| format!("its output: {why}"))?) };
    // The core keeps the schema of a value by reference, and no more than this of it.
    if let Some(port) = output.as_ref().filter(|port| !port.inline) {
        let codec = if port.ty["kind"] == "table" { "jsonl" } else { "json" };
        let size = json!({"codec": codec, "type": written(&port.ty)}).to_string().len();
        if size > LONGEST_SCHEMA {
            return Err(format!("its output: the schema is {size} bytes of JSON, more than {LONGEST_SCHEMA}"));
        }
    }
    Ok(Signature { inputs: inputs.transpose()?, output })
}

/// Makes a function a task named `name`. It takes one struct, whose fields are the task's inputs, or `()`; it returns
/// an [`Output`] or an error, which fails the attempt and is retried as the task's [`Retry`] says.
pub fn task<I, O, E>(name: &str, function: impl Fn(I) -> Result<O, E> + Send + Sync + 'static) -> Task<O>
where
    I: DeserializeOwned + 'static,
    O: Output,
    E: fmt::Display + 'static,
{
    let body = move |signature: &Signature, inside: &Path, out: &Path| {
        let given = inputs(signature, inside)?;
        let spoiled = Spoiled::default();
        let input: I =
            watched(&spoiled, || serde_json::from_value(given)).map_err(|error| format!("inputs: {error}"))?;
        let done = function(input).map_err(|error| format!("{error:#}"));
        let written = done.and_then(|value| value.write(signature.output.as_ref(), out));
        // A row that could not be read fails the task, whatever its function made of that.
        spoiled.get().map_or(written, |why| Err(why.clone()))
    };
    Task {
        def: Def {
            name: name.to_owned(),
            signature: signature::<I, O>(),
            body: Arc::new(body),
            retry: Retry::default(),
            timeout: None,
            lease: Duration::from_secs(300),
            rule: Rule::default(),
            limits: Vec::new(),
        },
        output: PhantomData,
    }
}

impl<O> Task<O> {
    #[must_use]
    pub fn retry(mut self, retry: Retry) -> Self {
        self.def.retry = retry;
        self
    }

    /// An attempt that runs longer is ended, and `retry` applies.
    #[must_use]
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.def.timeout = Some(timeout);
        self
    }

    /// How long an attempt goes on when no renewal of it is answered. Five minutes unless said.
    #[must_use]
    pub fn lease(mut self, lease: Duration) -> Self {
        self.def.lease = lease;
        self
    }

    #[must_use]
    pub fn rule(mut self, rule: Rule) -> Self {
        self.def.rule = rule;
        self
    }

    /// Holds `weight` of `limit` while it has a place on a worker.
    #[must_use]
    pub fn limit(mut self, limit: Limit, weight: u32) -> Self {
        self.def.limits.push((limit, weight));
        self
    }

    /// A call of this task in a flow, with its input `input` bound to a task's output or a flow's parameter.
    pub fn with(&self, input: &str, from: Handle) -> Call {
        Call::from(self).with(input, from)
    }

    /// As `with`, for a value written in the flow.
    pub fn constant(&self, input: &str, value: impl Serialize) -> Call {
        Call::from(self).constant(input, value)
    }

    /// A call under the id `id`. Without it the uses of a task in a flow are `name`, `name_2`, and so on in order.
    pub fn named(&self, id: &str) -> Call {
        Call::from(self).named(id)
    }
}

impl<O: Output> Task<O> {
    /// Runs the task's function by itself, as a worker would: its inputs written to a temporary directory and read
    /// back, its output written and read back. `inputs` has a field for each input, as JSON would, a table as a list of
    /// its rows. No server is asked.
    pub fn test(&self, inputs: impl Serialize) -> Result<O, Error> {
        let context = Context { attempt: 1, idempotency_key: "test".into(), partition: None };
        self.test_with(&context, inputs)
    }

    /// As `test`, in an attempt of your choosing.
    pub fn test_with(&self, context: &Context, inputs: impl Serialize) -> Result<O, Error> {
        let signature = self.def.signature.as_ref().map_err(|why| Error(why.clone()))?;
        let given = lossless::to_value(&inputs).map_err(|why| Error(format!("the inputs: {why}")))?;
        let scratch = Scratch::new().map_err(|error| Error(format!("cannot make a directory: {error}")))?;
        let (inside, out) = (scratch.0.join("in"), scratch.0.join("out"));
        let failed = |error: std::io::Error| Error(format!("cannot write the inputs: {error}"));
        fs::create_dir(&inside).and_then(|()| fs::create_dir(&out)).map_err(failed)?;
        let declared = signature.inputs.as_deref().unwrap_or_default();
        for name in given.as_object().into_iter().flatten().map(|(name, _)| name) {
            if !declared.iter().any(|(declared, _)| declared == name) {
                return Err(Error(format!("`{}` has no input `{name}`", self.def.name)));
            }
        }
        for (name, port) in declared {
            let value = given.get(name).ok_or_else(|| Error(format!("input `{name}` is not given")))?;
            write_input(&inside, name, port, value).map_err(failed)?;
        }
        tested(context.clone(), || self.def.run(&inside, &out)).map_err(Error)?;
        O::read(&out).map_err(Error)
    }
}

/// An input as a worker gives it.
fn write_input(inside: &Path, name: &str, port: &Port, value: &Value) -> std::io::Result<()> {
    if port.inline {
        return fs::write(inside.join(format!("{name}.json")), value.to_string());
    }
    let (codec, bytes) = match value.as_array().filter(|_| port.ty["kind"] == "table") {
        Some(rows) => ("jsonl", rows.iter().map(|row| format!("{row}\n")).collect()),
        None => ("json", value.to_string()),
    };
    let reference = json!({"uri": format!("test:{name}"), "version_id": "", "checksum": "", "size": bytes.len(),
        "schema": {"codec": codec, "type": written(&port.ty)}});
    fs::write(inside.join(format!("{name}.ref.json")), reference.to_string())?;
    fs::write(inside.join(name), bytes)
}

/// A temporary directory of the test helper's, removed with this.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> std::io::Result<Self> {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        loop {
            let number = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!("ostro-test-{}-{number}", std::process::id()));
            // Never one that is there already: it is removed afterwards.
            match fs::create_dir(&path) {
                Ok(()) => return Ok(Self(path)),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
