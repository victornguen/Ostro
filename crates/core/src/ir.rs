//! A flow version as the compiler publishes it. The core reads nothing else about user code.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use crate::schedule::Schedule;

pub const FORMAT: u32 = 2;
/// Creating or cancelling a run records about one fact per task, and that must fit one journal batch
/// (`leader::MAX_FACTS`).
pub const MAX_TASKS: usize = 4_000;
/// Ten years: the longest duration the IR may give. Sums of times and durations then stay far from overflow.
pub const LONGEST_MS: i64 = 10 * 366 * 24 * 3_600_000;
/// The feature of an agent that runs a flow from its packed code, which it fetches by the flow's image.
pub const CODE: &str = "code";
/// The feature of an agent that reads the secrets a task declares and gives them to its attempts.
pub const SECRETS: &str = "secrets";
/// Every list of features that [`Flow::needs`] answers.
pub const NEEDS: [&[&str]; 4] = [&[], &[CODE], &[SECRETS], &[CODE, SECRETS]];
/// Secrets one task may declare.
pub const MOST_SECRETS: usize = 32;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ir {
    pub format: u32,
    pub id: String,
    pub namespace: String,
    /// Content hash, computed by the compiler.
    pub version: String,
    pub image: String,
    /// Agents of this pool run the flow's tasks.
    pub pool: String,
    /// Parameter schema, as the compiler writes it: see [`Ir::declared`], the only reader in the core.
    pub params: Json,
    pub schedule: Option<Schedule>,
    pub catch_up: CatchUp,
    pub max_active_runs: u32,
    pub max_active_tasks: u32,
    pub tasks: Vec<TaskIr>,
}

impl Ir {
    /// The parameters the flow declares, each with its default if it has one: `{name: {"type": ..., "default":
    /// value}}`, as the compiler writes it. An entry that is not an object whose `type` is an object declares
    /// nothing, and neither does a schema that is not an object. No form is an error here: the core took any
    /// schema before it read one, and a flow in an older journal must still fold.
    pub fn declared(&self) -> impl Iterator<Item = (&String, Option<&Json>)> {
        let entries = self.params.as_object().into_iter().flatten();
        entries.filter_map(|(name, entry)| {
            let entry = entry.as_object().filter(|entry| entry.get("type").is_some_and(Json::is_object))?;
            Some((name, entry.get("default")))
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskIr {
    pub id: String,
    pub kind: Kind,
    pub entrypoint: String,
    pub code_hash: String,
    pub inputs: Vec<Input>,
    /// Order-only dependencies.
    pub after: Vec<String>,
    #[serde(default)]
    pub rule: Rule,
    pub outputs: Vec<OutputIr>,
    pub retry: Retry,
    pub timeout_ms: Option<i64>,
    pub lease_ms: i64,
    pub limits: Vec<LimitUse>,
    pub resources: Json,
    pub mode: Mode,
    /// Names of secrets in the flow's namespace, which the agent gives to the task. Left out while there is none, so a
    /// flow without them has the bytes it had before they were there. Registered only once
    /// [`Feature::Secrets`](crate::fact::Feature::Secrets) is enabled: an older binary refuses a journal with the field.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secrets: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Input {
    pub name: String,
    pub from: Source,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Source {
    Param(String),
    /// Makes the task depend on `task`.
    Output {
        task: String,
        name: String,
    },
    Constant(Json),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputIr {
    pub name: String,
    #[serde(rename = "type")]
    pub ty: Json,
    pub inline: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Retry {
    /// Attempts that may fail in user code, the first included.
    pub max_attempts: u32,
    pub delay_ms: i64,
    pub backoff: f64,
    pub max_delay_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LimitUse {
    pub name: String,
    pub weight: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Python,
    Container,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rule {
    #[default]
    AllSuccess,
    AllDone,
    AnyFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Warm,
    Pod,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum CatchUp {
    /// Due times missed while the core was down are dropped.
    None,
    /// Only the most recent missed due time gets a run.
    Latest,
    /// Every missed due time within the window before now gets a run.
    All { window_ms: i64 },
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum IrError {
    #[error("IR format {0} is not supported")]
    Format(u32),
    #[error("task id `{0}` appears twice")]
    Duplicate(String),
    #[error("task `{task}` names limit `{limit}` twice")]
    DuplicateLimit { task: String, limit: String },
    #[error("task `{task}` refers to unknown task `{other}`")]
    Unknown { task: String, other: String },
    #[error("task `{task}` reads output `{output}`, which its task does not declare")]
    UnknownOutput { task: String, output: String },
    #[error("tasks depend on each other in a cycle through `{0}`")]
    Cycle(String),
    #[error("`{0}` must be positive")]
    NotPositive(&'static str),
    #[error("`{0}` must be between {1} ms and ten years")]
    OutOfRange(&'static str, i64),
    #[error("`backoff` must be a finite number")]
    Backoff,
    #[error("more than {MAX_TASKS} tasks")]
    TooLarge,
    #[error("task `{task}` declares output `{output}` twice")]
    DuplicateOutput { task: String, output: String },
    #[error(
        "task `{task}` has an output by reference, so its {what} cannot be {name:?}: that is no storage key segment"
    )]
    Unstorable { task: String, what: &'static str, name: String },
    #[error("{0}")]
    Schedule(String),
    #[error(
        "task `{task}` declares the secret {name:?}: a name is 1 to 64 of a-z, 0-9, `_` and `-`, and starts with a letter"
    )]
    SecretName { task: String, name: String },
    #[error("task `{task}` declares secret `{name}` twice")]
    DuplicateSecret { task: String, name: String },
    #[error("task `{0}` declares more than {MOST_SECRETS} secrets")]
    TooManySecrets(String),
    #[error("a task declares secrets, so the namespace must be 1 to 250 letters, digits, `_`, `.` or `-`, not {0:?}")]
    SecretNamespace(String),
}

/// A validated flow version. Cheap to clone: versions are shared by every run pinned to them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Ir", into = "Ir")]
pub struct Flow(Arc<Resolved>);

#[derive(Debug, PartialEq)]
struct Resolved {
    ir: Ir,
    upstream: Vec<Vec<u16>>,
    downstream: Vec<Vec<u16>>,
    roots: Vec<u16>,
    index: BTreeMap<String, u16>,
}

impl Flow {
    pub fn new(ir: Ir) -> Result<Self, IrError> {
        if ir.format != FORMAT {
            return Err(IrError::Format(ir.format));
        }
        if ir.max_active_runs == 0 {
            return Err(IrError::NotPositive("max_active_runs"));
        }
        if ir.max_active_tasks == 0 {
            return Err(IrError::NotPositive("max_active_tasks"));
        }
        if let Some(schedule) = &ir.schedule {
            schedule.validate().map_err(IrError::Schedule)?;
        }
        if let CatchUp::All { window_ms } = ir.catch_up {
            within("window_ms", window_ms, 1)?;
        }
        if ir.tasks.len() > MAX_TASKS {
            return Err(IrError::TooLarge);
        }
        let mut index = BTreeMap::new();
        for (position, task) in (0u16..).zip(&ir.tasks) {
            if index.insert(task.id.as_str(), position).is_some() {
                return Err(IrError::Duplicate(task.id.clone()));
            }
            if task.retry.max_attempts == 0 {
                return Err(IrError::NotPositive("max_attempts"));
            }
            within("lease_ms", task.lease_ms, 1)?;
            if let Some(timeout) = task.timeout_ms {
                within("timeout_ms", timeout, 1)?;
            }
            within("delay_ms", task.retry.delay_ms, 0)?;
            within("max_delay_ms", task.retry.max_delay_ms, 0)?;
            let mut names = BTreeSet::new();
            for limit in &task.limits {
                if limit.weight == 0 {
                    return Err(IrError::NotPositive("weight"));
                }
                if !names.insert(&limit.name) {
                    return Err(IrError::DuplicateLimit { task: task.id.clone(), limit: limit.name.clone() });
                }
            }
            // A NaN would be written to JSON as null and could not be read back.
            if !task.retry.backoff.is_finite() {
                return Err(IrError::Backoff);
            }
            check_secrets(&ir.namespace, task)?;
        }
        let mut upstream = Vec::with_capacity(ir.tasks.len());
        for task in &ir.tasks {
            let find = |other: &String| {
                index
                    .get(other.as_str())
                    .copied()
                    .ok_or_else(|| IrError::Unknown { task: task.id.clone(), other: other.clone() })
            };
            let mut up = BTreeSet::new();
            for other in &task.after {
                up.insert(find(other)?);
            }
            for input in &task.inputs {
                if let Source::Output { task: other, name } = &input.from {
                    let position = find(other)?;
                    if !ir.tasks[usize::from(position)].outputs.iter().any(|output| &output.name == name) {
                        return Err(IrError::UnknownOutput {
                            task: task.id.clone(),
                            output: format!("{other}.{name}"),
                        });
                    }
                    up.insert(position);
                }
            }
            upstream.push(up.into_iter().collect::<Vec<u16>>());
        }
        let mut downstream = vec![Vec::new(); ir.tasks.len()];
        for (position, up) in (0u16..).zip(&upstream) {
            for &from in up {
                downstream[usize::from(from)].push(position);
            }
        }
        let roots = (0u16..).zip(&upstream).filter(|(_, up)| up.is_empty()).map(|(position, _)| position).collect();
        check_cycles(&ir, &downstream, &upstream)?;
        let index = index.into_iter().map(|(id, position)| (id.to_owned(), position)).collect();
        Ok(Self(Arc::new(Resolved { ir, upstream, downstream, roots, index })))
    }

    /// What a version must meet to be put, beyond what `new` checks: the agent reads each output name once, and
    /// stores an output by reference under a key with one segment per name. Not checked when a version is read back
    /// from the journal, so that one put before these checks still folds.
    pub fn check_outputs(&self) -> Result<(), IrError> {
        let ir = &self.0.ir;
        for task in &ir.tasks {
            let mut names = BTreeSet::new();
            for output in &task.outputs {
                if !names.insert(&output.name) {
                    return Err(IrError::DuplicateOutput { task: task.id.clone(), output: output.name.clone() });
                }
            }
            if task.outputs.iter().all(|output| output.inline) {
                continue;
            }
            let outputs = task.outputs.iter().map(|output| ("output", &output.name));
            for (what, name) in
                [("namespace", &ir.namespace), ("flow id", &ir.id), ("id", &task.id)].into_iter().chain(outputs)
            {
                if name.is_empty() || name == "." || name == ".." {
                    return Err(IrError::Unstorable { task: task.id.clone(), what, name: name.clone() });
                }
            }
        }
        Ok(())
    }

    pub fn ir(&self) -> &Ir {
        &self.0.ir
    }

    pub fn id(&self) -> &str {
        &self.0.ir.id
    }

    pub fn version(&self) -> &str {
        &self.0.ir.version
    }

    pub fn tasks(&self) -> &[TaskIr] {
        &self.0.ir.tasks
    }

    pub fn task(&self, position: u16) -> Option<&TaskIr> {
        self.0.ir.tasks.get(usize::from(position))
    }

    pub fn position(&self, task_id: &str) -> Option<u16> {
        self.0.index.get(task_id).copied()
    }

    /// The features an agent must have, all of them, to be given this task: one of [`NEEDS`]. An agent without `code`
    /// would run whatever its own host has under the entrypoint's name, and one without `secrets` would run the task as
    /// if it had declared none, and neither would say so. An image that says `code:` counts even if no digest follows:
    /// nothing else can run it.
    pub fn needs(&self, position: u16) -> &'static [&'static str] {
        let secrets = self.task(position).is_some_and(|task| !task.secrets.is_empty());
        match (self.ir().image.starts_with("code:"), secrets) {
            (false, false) => &[],
            (true, false) => &[CODE],
            (false, true) => &[SECRETS],
            (true, true) => &[CODE, SECRETS],
        }
    }

    /// Tasks this one waits for, through data or order.
    pub fn upstream(&self, position: u16) -> &[u16] {
        self.0.upstream.get(usize::from(position)).map_or(&[], Vec::as_slice)
    }

    pub fn downstream(&self, position: u16) -> &[u16] {
        self.0.downstream.get(usize::from(position)).map_or(&[], Vec::as_slice)
    }

    /// Tasks that wait for nothing.
    pub fn roots(&self) -> &[u16] {
        &self.0.roots
    }
}

impl TryFrom<Ir> for Flow {
    type Error = IrError;

    fn try_from(ir: Ir) -> Result<Self, IrError> {
        Self::new(ir)
    }
}

impl From<Flow> for Ir {
    fn from(flow: Flow) -> Self {
        flow.0.ir.clone()
    }
}

fn within(name: &'static str, value: i64, least: i64) -> Result<(), IrError> {
    if (least..=LONGEST_MS).contains(&value) { Ok(()) } else { Err(IrError::OutOfRange(name, least)) }
}

/// Both halves of where an agent looks a secret up become a file's name or a part of a variable's.
fn check_secrets(namespace: &str, task: &TaskIr) -> Result<(), IrError> {
    if task.secrets.is_empty() {
        return Ok(());
    }
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-');
    if matches!(namespace, "" | "." | "..") || namespace.len() > 250 || !namespace.chars().all(plain) {
        return Err(IrError::SecretNamespace(namespace.to_owned()));
    }
    if task.secrets.len() > MOST_SECRETS {
        return Err(IrError::TooManySecrets(task.id.clone()));
    }
    let mut names = BTreeSet::new();
    for name in &task.secrets {
        let (task, name) = (task.id.clone(), name.clone());
        let plain = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '_' | '-');
        if !name.starts_with(|c: char| c.is_ascii_lowercase()) || name.len() > 64 || !name.chars().all(plain) {
            return Err(IrError::SecretName { task, name });
        }
        if !names.insert(name.clone()) {
            return Err(IrError::DuplicateSecret { task, name });
        }
    }
    Ok(())
}

fn check_cycles(ir: &Ir, downstream: &[Vec<u16>], upstream: &[Vec<u16>]) -> Result<(), IrError> {
    let mut waiting: Vec<usize> = upstream.iter().map(Vec::len).collect();
    let mut free: Vec<usize> = (0..waiting.len()).filter(|&p| waiting[p] == 0).collect();
    while let Some(position) = free.pop() {
        for &to in &downstream[position] {
            waiting[usize::from(to)] -= 1;
            if waiting[usize::from(to)] == 0 {
                free.push(usize::from(to));
            }
        }
    }
    match waiting.iter().position(|&left| left > 0) {
        Some(position) => Err(IrError::Cycle(ir.tasks[position].id.clone())),
        None => Ok(()),
    }
}
