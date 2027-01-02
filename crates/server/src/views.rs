//! The console's pages, built from a node's state, from what it remembers beyond it, and from what the leader said of
//! its agents. Pure: the same source gives the same page on every node. The contract is `console.proto`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, OnceLock};

use ostro_core::fact::{Data, FEATURES, RunEnd};
use ostro_core::ir::{self, Flow, NEEDS, TaskIr};
use ostro_core::leader::{self, Given, Leader};
use ostro_core::model::{Ms, RunId};
use ostro_core::schedule::Schedule;
use ostro_core::state::{Block, FlowEntry, Room, Run, RunState, State, Task, TaskState};
use ostro_proto::console::{self, Rank, Remark, SpanKind, datum, input_spec, remark::Why, schedule};
use ostro_proto::v2 as proto;
use serde_json::Value as Json;

use crate::standby::{Attempt, Recent};
use crate::wire::state_name;

pub const MOST_RUNS: usize = 500;
pub const MOST_FLOWS: usize = 2_000;
pub const MOST_HOLDERS: usize = 50;
/// Per run, the latest kept.
pub const MOST_SPANS: usize = 200;
/// Per run in a list of runs, the latest kept.
///
/// Spans are most of an overview, because each repeats the names of its task and its agent, and a task's id has no
/// length limit of its own. The measurement at the end of this file gives, for 700 rows: 990,700 bytes with 17 to 20
/// spans a row and names of about 25 bytes; 1,304,600 with 24 spans a row; and 8,554,850 with 24 spans a row, names of
/// 250 bytes and the longest reasons. Two ways out if that is ever met: a length limit on task ids where a flow is
/// registered, or a budget of bytes for the spans of an overview.
pub const MOST_OVERVIEW_SPANS: usize = 24;
/// The widest window of the overview's clock: what ended before it is not drawn there, so it is not sent. Not a
/// threshold, and shown to nobody.
const WIDEST_WINDOW: Ms = 2 * 60 * 60 * 1000;
/// Of a reason in an overview's row, in bytes.
const MOST_OVERVIEW_REASON: usize = 200;
/// Of the values in one task's data, in bytes as they are sent, all together.
const MOST_VALUE_BYTES: usize = 2 * 1024 * 1024;

/// What a view is built from. `agents` is the leader's answer, `None` when it could not be asked: remarks, ranks and
/// the caps are settled with it, never after.
pub struct Source<'a> {
    pub state: &'a State,
    pub recent: &'a Recent,
    pub seq: i64,
    pub agents: Option<&'a proto::Agents>,
    /// Worked out when a page first needs it, from this source, unless the node has it from a moment ago.
    pub blocks: Arc<OnceLock<Blocks>>,
}

impl Source<'_> {
    pub fn blocks(&self) -> &Blocks {
        self.blocks.get_or_init(|| Blocks::new(self))
    }
}

/// What holds ready tasks back, and the room of the pools it was worked out for. It takes a walk of every ready task,
/// so it is shared by the pages of a short while. It says nothing of a task that became ready since then, and still
/// has those that are no longer ready.
#[derive(Debug)]
pub struct Blocks {
    tasks: BTreeMap<(RunId, u16), Block>,
    /// The state's time then. Journaled time never goes back, so it covers each task that was ready before, and none
    /// that became ready after.
    at: Ms,
    /// Of those that became ready at that very time, the ones it covers.
    at_once: BTreeSet<(RunId, u16)>,
    /// `None`: the leader could not be asked.
    rooms: Option<Rooms>,
    /// The leader looks at what a task needs. One from before the features gives any task to any agent.
    by_feature: bool,
}

/// Connected agents, and those of them with room, by pool and then by the features they all have. Every agent of a pool
/// is under no feature.
type Rooms = HashMap<String, HashMap<&'static [&'static str], (u32, u32)>>;

fn room(rooms: &Rooms, pool: &str, needs: &[&str]) -> (u32, u32) {
    rooms.get(pool).and_then(|rooms| rooms.get(needs)).copied().unwrap_or_default()
}

impl Blocks {
    fn new(source: &Source<'_>) -> Self {
        let rooms = source.agents.map(|known| {
            let mut rooms = Rooms::new();
            for agent in known.agents.iter().filter(|agent| agent.connected) {
                let free = held(source.state, &agent.name) < agent.capacity;
                let pool = rooms.entry(agent.pool.clone()).or_default();
                let has = |feature: &&str| agent.features.iter().any(|had| had == feature);
                for needs in NEEDS.into_iter().filter(|needs| needs.iter().all(has)) {
                    let (connected, with_room) = pool.entry(needs).or_default();
                    *connected += 1;
                    *with_room += u32::from(free);
                }
            }
            rooms
        });
        let by_feature = source.agents.is_none_or(|known| known.by_feature);
        let room = |pool: &str, needs: &'static [&'static str]| {
            let Some(rooms) = rooms.as_ref() else { return Room::Unknown };
            let needs = if by_feature { needs } else { &[] };
            match (room(rooms, pool, needs), room(rooms, pool, &[])) {
                ((_, 1..), _) => Room::Free,
                ((0, _), (1.., _)) => Room::Lacking,
                _ => Room::Full,
            }
        };
        let at = source.state.time();
        let at_once = source.state.ready().values().flat_map(|queue| queue.range((at, RunId::MIN, 0)..));
        let at_once = at_once.map(|&(_, run, task)| (run, task)).collect();
        Self { tasks: source.state.blocks(room), at, at_once, rooms, by_feature }
    }
}

/// The agents as this leader knows them.
pub fn agents(leader: &Leader) -> proto::Agents {
    let agents: Vec<_> = leader
        .agents()
        .map(|agent| proto::AgentInfo {
            name: agent.name.to_owned(),
            pool: agent.pool.to_owned(),
            capacity: agent.capacity,
            connected: agent.connected,
            since_ms: agent.since,
            protocol: agent.build.protocol,
            features: agent.build.features.iter().cloned().collect(),
        })
        .collect();
    let connected: BTreeSet<&str> = agents.iter().filter(|a| a.connected).map(|a| a.name.as_str()).collect();
    // From the tasks that hold: the leader's list may still name others.
    let held = leader.state().held_by().iter().filter(|(agent, _)| !connected.contains(agent.as_str()));
    let deadlines = held.flat_map(|(_, tasks)| tasks).filter_map(|&(run, task)| {
        let at_ms = *leader.deadlines().get(&(run, task))?;
        Some(proto::Deadline { run, task: task.into(), at_ms })
    });
    let deadlines = deadlines.collect();
    proto::Agents { epoch: leader.epoch(), agents, deadlines, by_feature: true }
}

/// The node adds when it built the page, and whoever sends it what the node knows of itself and of the lease.
fn head(source: &Source<'_>) -> console::Head {
    let enabled = FEATURES.into_iter().filter(|&feature| source.state.enabled(feature));
    console::Head {
        seq: source.seq,
        time_ms: source.state.time(),
        following_since_ms: source.recent.since,
        agents_known: source.agents.is_some(),
        features: enabled.map(|feature| feature.name().to_owned()).collect(),
        ..Default::default()
    }
}

pub fn overview(source: &Source<'_>) -> console::Overview {
    let (view, state) = (View::new(source), source.state);
    let (mut runs, runs_left_out) = view.ranked(state.runs().iter().map(|(&run, row)| (run, row)));
    let mut ended = view.ended(|_| true);
    for row in runs.iter_mut().chain(&mut ended) {
        shorten(row, state.time());
    }
    console::Overview {
        head: Some(head(source)),
        flows: state.flows().iter().take(MOST_FLOWS).map(|(id, entry)| flow_row(id, entry)).collect(),
        flows_left_out: count(state.flows().len().saturating_sub(MOST_FLOWS)),
        limits: view.limits(),
        pools: view.pools(),
        runs,
        runs_left_out,
        ended,
    }
}

/// An overview is read every second and is a list, so its rows carry only what the list shows. A flow's page has fewer
/// rows and a run's page is where a reason is read, so there both stay whole.
pub fn shorten(row: &mut console::RunRow, now: Ms) {
    row.spans.retain(|span| span.to_ms.is_none_or(|to| to >= now.saturating_sub(WIDEST_WINDOW)));
    let reason = match row.remark.as_mut().and_then(|remark| remark.why.as_mut()) {
        Some(Why::RetryWait(wait)) => &mut wait.reason,
        Some(Why::Failed(failed)) => &mut failed.reason,
        _ => return,
    };
    if reason.len() > MOST_OVERVIEW_REASON {
        reason.truncate(reason.floor_char_boundary(MOST_OVERVIEW_REASON));
        reason.push('…');
    }
}

/// `None` for a flow that was never published.
pub fn flow_page(source: &Source<'_>, flow: &str) -> Option<console::FlowPage> {
    let entry = source.state.flows().get(flow)?;
    let view = View::new(source);
    let unfinished = entry.running.iter().chain(&entry.queued);
    // How many were left out follows from the flow's row, which counts them all.
    let (runs, _) = view.ranked(unfinished.filter_map(|&run| Some((run, source.state.run(run)?))));
    let mut page = console::FlowPage {
        head: Some(head(source)),
        flow: Some(flow_row(flow, entry)),
        paused: entry.paused,
        versions: entry.versions.keys().cloned().collect(),
        runs: Some(console::FlowRuns { runs, ended: view.ended(|row| row.flow == flow) }),
        ..Default::default()
    };
    if let Some(current) = entry.current() {
        let ir = current.ir();
        page.tasks = ir.tasks.iter().map(task_spec).collect();
        page.edges = edges(current);
        page.params = params(current);
        page.params_json = ir.params.to_string();
        page.max_active_tasks = ir.max_active_tasks;
    }
    Some(page)
}

/// `None` for a run this node knows nothing of. Of a run's spans, the latest `most_spans`. Without the specs and the
/// parameters if `specs_of` is the run's version: the reader has them.
///
/// Of a run whose tasks the node no longer has, `tasks_kept` is false and only these mean something: `head`, and in
/// `run` its `run`, `state` and `ended_ms`, with `since_ms` equal to it and `rank`. All else is left at its default,
/// also what every run has: `created_ms` is 0, and `flow`, `key`, `version`, `trigger` and `params_json` are empty.
pub fn run_page(source: &Source<'_>, run: RunId, most_spans: usize, specs_of: &str) -> Option<console::RunPage> {
    let kept = || source.recent.kept().find(|(id, _)| *id == run).map(|(_, row)| row);
    let Some(row) = source.state.run(run).or_else(kept) else {
        let (end, at) = source.recent.end(run)?;
        let row = console::RunRow {
            run,
            state: run_end(end).into(),
            ended_ms: Some(at),
            since_ms: Some(at),
            rank: Rank::Ended as u32,
            ..Default::default()
        };
        return Some(console::RunPage { head: Some(head(source)), run: Some(row), ..Default::default() });
    };
    let view = View::new(source);
    let flow = view.flow(row);
    let unknown = flow.filter(|_| row.version != specs_of);
    let spans = view.spans(run, row, most_spans);
    let tasks = flow.map_or(&[][..], Flow::tasks).iter().zip(0u16..).filter_map(|(spec, position)| {
        let task = row.tasks.get(usize::from(position));
        if task.is_none() && row.state != RunState::Queued {
            return None; // cancelled before it started: it never had tasks
        }
        let mut own: Vec<_> = spans.iter().filter(|span| span.position == Some(position)).collect();
        own.sort_by_key(|span| span.order);
        Some(console::TaskRow {
            id: spec.id.clone(),
            state: task.map_or(console::TaskState::Pending, |task| task_state(task.state)).into(),
            attempt: task.map_or(0, |task| task.attempts),
            most: spec.retry.max_attempts,
            agent: task.map(|task| view.agent(run, position, task)).unwrap_or_default().to_owned(),
            since_ms: task.and_then(|task| since(row, task)),
            remark: view.remark(run, row, position),
            user_failures: task.map_or(0, |task| task.user_failures),
            platform_failures: task.map_or(0, |task| task.infra_failures),
            spans: own.into_iter().map(Drawn::span).collect(),
        })
    });
    Some(console::RunPage {
        head: Some(head(source)),
        tasks: tasks.collect(),
        version: row.version.clone(),
        trigger: state_name(row.trigger),
        params_json: row.params.to_string(),
        partition: row.partition.clone(),
        tasks_kept: true,
        edges: flow.map(edges).unwrap_or_default(),
        specs: unknown.map_or(&[][..], Flow::tasks).iter().map(task_spec).collect(),
        params: unknown.map(params).unwrap_or_default(),
        run: Some(view.run_row(run, row, &view.lead(run, row), &spans)),
    })
}

/// What a node can say of a task of a run: its data, or what else was asked.
#[derive(Debug)]
pub enum Held<T = console::TaskData> {
    Data(T),
    /// The run's version has no such task.
    NoTask,
    /// The run ended then: a node keeps no values of it, also where it still has the tasks.
    Ended(Ms),
    /// The node knows of no such run.
    Unknown,
}

pub fn task_data(state: &State, recent: &Recent, run: RunId, task: &str) -> Held {
    let (Some(row), Some(flow)) = (state.run(run), state.flow_of(run)) else {
        return recent.end(run).map_or(Held::Unknown, |(_, at)| Held::Ended(at));
    };
    let returned = |position: u16| {
        let task = row.tasks.get(usize::from(position)).filter(|task| task.state == TaskState::Succeeded)?;
        Some(task.outputs.as_slice())
    };
    let data = flow.position(task).and_then(|position| data_of(flow, position, &row.params, returned));
    data.map_or(Held::NoTask, Held::Data)
}

/// Where a task's logs are, but for the names the reader has, and how many attempts it has had.
#[derive(Debug)]
pub struct Logged {
    pub namespace: String,
    pub flow: String,
    pub attempts: u32,
}

/// Of an unfinished run, and also of one that ended while the node still has its tasks: unlike its values, all that
/// finding a log takes is kept.
pub fn task_log(state: &State, recent: &Recent, run: RunId, task: &str) -> Held<Logged> {
    let kept = || recent.kept().find(|(id, _)| *id == run).map(|(_, row)| row);
    let row = state.run(run).or_else(kept);
    let found = row.and_then(|row| Some((row, state.flows().get(&row.flow)?.versions.get(&row.version)?)));
    let Some((row, flow)) = found else {
        return recent.end(run).map_or(Held::Unknown, |(_, at)| Held::Ended(at));
    };
    let logged = flow.position(task).map(|position| Logged {
        namespace: flow.ir().namespace.clone(),
        flow: row.flow.clone(),
        attempts: row.tasks.get(usize::from(position)).map_or(0, |task| task.attempts),
    });
    logged.map_or(Held::NoTask, Held::Data)
}

/// The data of the task at `position`, whose inputs are what the leader would send its agent. `returned` tells what a
/// task returned, `None` when that is not recorded. `None` for a position the flow does not have.
pub fn data_of<'a>(
    flow: &'a Flow,
    position: u16,
    params: &'a Json,
    returned: impl Fn(u16) -> Option<&'a [Data]>,
) -> Option<console::TaskData> {
    let spec = flow.task(position)?;
    let own = returned(position);
    // `None` from the first value on that does not fit. The rest is not even written: a parameter of a megabyte may
    // be the input of a task thousands of times.
    let mut room = Some(MOST_VALUE_BYTES);
    let mut left_out = 0;
    let mut datum = |name: &str, given: Option<Given<'_>>| {
        let value = given.and_then(|given| {
            let fitting = room.and_then(|room| {
                let value = written(given);
                Some((room.checked_sub(value.encoded_len())?, value))
            });
            room = fitting.as_ref().map(|(rest, _)| *rest);
            fitting.map(|(_, value)| value)
        });
        let over = given.is_some() && value.is_none();
        left_out += u32::from(over);
        console::Datum { name: name.to_owned(), value, left_out: over }
    };
    // The outputs first: they have a limit of their own, and what a task returned is asked for more than constants.
    let outputs = own.unwrap_or_default().iter().map(|output| datum(&output.name, Some(Given::of(&output.value))));
    let outputs = outputs.collect();
    let inputs = leader::inputs(flow, spec, params, returned).map(|(name, given)| datum(name, given)).collect();
    Some(console::TaskData { inputs, outputs_recorded: own.is_some(), outputs, from_history: false, left_out })
}

fn written(given: Given<'_>) -> datum::Value {
    match given {
        Given::Inline(json) => datum::Value::Json(json.to_string()),
        Given::Ref(stored) => datum::Value::Stored(console::Stored {
            uri: stored.uri.clone(),
            version_id: stored.version_id.clone(),
            checksum: stored.checksum.clone(),
            size: i64::try_from(stored.size).unwrap_or(i64::MAX),
            schema_json: stored.schema.to_string(),
        }),
    }
}

fn count(items: usize) -> u32 {
    u32::try_from(items).unwrap_or(u32::MAX)
}

fn flow_row(id: &str, entry: &FlowEntry) -> console::FlowRow {
    let ir = entry.current().map(Flow::ir);
    let schedule = ir.and_then(|ir| ir.schedule.as_ref());
    let kind = schedule.map(|schedule| match schedule {
        Schedule::Cron { expression, tz, .. } => {
            schedule::Kind::Cron(console::Cron { expression: expression.clone(), tz: tz.clone() })
        }
        Schedule::Every { ms, .. } => schedule::Kind::EveryMs(*ms),
        Schedule::Dates { runs } => {
            schedule::Kind::Dates(count(runs.iter().filter(|run| run.at > entry.cursor).count()))
        }
    });
    console::FlowRow {
        id: id.to_owned(),
        active: entry.active,
        version: entry.current.clone().unwrap_or_default(),
        pool: ir.map(|ir| ir.pool.clone()).unwrap_or_default(),
        schedule: kind.map(|kind| console::Schedule { kind: Some(kind) }),
        next_due_ms: schedule.filter(|_| entry.schedule_runs()).and_then(|schedule| schedule.after(entry.cursor)),
        queued: count(entry.queued.len()),
        running: count(entry.running.len()),
        max_active_runs: ir.map_or(0, |ir| ir.max_active_runs),
        paused: entry.paused,
    }
}

fn task_spec(task: &TaskIr) -> console::TaskSpec {
    let limits = task.limits.iter();
    console::TaskSpec {
        id: task.id.clone(),
        kind: state_name(task.kind),
        entrypoint: task.entrypoint.clone(),
        attempts: task.retry.max_attempts,
        limits: limits.map(|limit| console::LimitUse { name: limit.name.clone(), weight: limit.weight }).collect(),
        timeout_ms: task.timeout_ms,
        rule: state_name(task.rule),
        inputs: task.inputs.iter().map(input_spec).collect(),
        outputs: task.outputs.iter().map(output_spec).collect(),
        // A container task has a hash too, of its image and command: there is no source to ask for.
        code_hash: if task.kind == ir::Kind::Python { task.code_hash.clone() } else { String::new() },
    }
}

fn input_spec(input: &ir::Input) -> console::InputSpec {
    let from = match &input.from {
        ir::Source::Param(name) => input_spec::From::Param(name.clone()),
        ir::Source::Output { task, name } => {
            input_spec::From::Output(console::OutputOf { task: task.clone(), name: name.clone() })
        }
        ir::Source::Constant(value) => input_spec::From::ConstantJson(value.to_string()),
    };
    console::InputSpec { name: input.name.clone(), from: Some(from) }
}

fn output_spec(output: &ir::OutputIr) -> console::OutputSpec {
    console::OutputSpec { name: output.name.clone(), type_json: output.ty.to_string(), inline: output.inline }
}

fn params(flow: &Flow) -> Vec<console::Param> {
    let ir = flow.ir();
    let param = |(name, default): (&String, Option<&Json>)| console::Param {
        name: name.clone(),
        type_json: ir.params[name]["type"].to_string(),
        default_json: default.map(ToString::to_string),
    };
    ir.declared().map(param).collect()
}

fn edges(flow: &Flow) -> Vec<console::Edge> {
    let mut edges = Vec::new();
    for (task, position) in flow.tasks().iter().zip(0u16..) {
        let source = |input: &ir::Input| match &input.from {
            ir::Source::Output { task, .. } => flow.position(task),
            _ => None,
        };
        let read: BTreeSet<u16> = task.inputs.iter().filter_map(source).collect();
        for &up in flow.upstream(position) {
            let Some(from) = flow.task(up) else { continue };
            edges.push(console::Edge { from: from.id.clone(), to: task.id.clone(), order_only: !read.contains(&up) });
        }
    }
    edges
}

fn task_state(state: TaskState) -> console::TaskState {
    match state {
        TaskState::Pending => console::TaskState::Pending,
        TaskState::Ready => console::TaskState::Ready,
        TaskState::Assigned => console::TaskState::Assigned,
        TaskState::Running => console::TaskState::Running,
        TaskState::RetryWait => console::TaskState::RetryWait,
        TaskState::Succeeded => console::TaskState::Succeeded,
        TaskState::Failed => console::TaskState::Failed,
        TaskState::NotTaken => console::TaskState::NotTaken,
        TaskState::UpstreamFailed => console::TaskState::UpstreamFailed,
        TaskState::Cancelling => console::TaskState::Cancelling,
        TaskState::Cancelled => console::TaskState::Cancelled,
    }
}

pub fn run_end(end: RunEnd) -> console::RunState {
    match end {
        RunEnd::Succeeded => console::RunState::Succeeded,
        RunEnd::Failed => console::RunState::Failed,
        RunEnd::Cancelled => console::RunState::Cancelled,
    }
}

/// Since when a task has been as it is, if that was recorded.
fn since(row: &Run, task: &Task) -> Option<Ms> {
    match task.state {
        TaskState::Pending => row.started_at,
        TaskState::Ready => task.ready_at,
        TaskState::Assigned => task.assigned_at,
        TaskState::Running => task.started_at,
        TaskState::Cancelling => row.cancel_at,
        _ => task.ended_at,
    }
}

/// What a run's own row is about.
struct Lead {
    rank: Rank,
    since: Option<Ms>,
    task: Option<u16>,
}

/// A span before its names are copied: a run may have many more than are kept.
#[derive(Clone, Copy)]
struct Drawn<'a> {
    /// `None`: the run itself.
    position: Option<u16>,
    task: &'a str,
    /// Among the spans of its task: by attempt, and what follows an attempt after it.
    order: u64,
    attempt: u32,
    kind: SpanKind,
    from: Option<Ms>,
    to: Option<Ms>,
    due: Option<Ms>,
    agent: &'a str,
}

impl Drawn<'_> {
    /// Orders spans by time. One that goes on is later than any that ended.
    fn age(&self) -> (bool, Option<Ms>, Option<u16>, u64) {
        let ended = matches!(self.kind, SpanKind::Succeeded | SpanKind::Failed | SpanKind::Cancelled);
        (self.to.is_none() && !ended, self.to.or(self.from), self.position, self.order)
    }

    fn span(&self) -> console::Span {
        console::Span {
            task: self.task.to_owned(),
            attempt: self.attempt,
            kind: self.kind.into(),
            from_ms: self.from,
            to_ms: self.to,
            due_ms: self.due,
            agent: self.agent.to_owned(),
            ..Default::default() // who failed it and why is told only of a run from history
        }
    }
}

/// What several parts of a page need, computed once for it.
struct View<'a> {
    source: &'a Source<'a>,
    agents: HashMap<&'a str, &'a proto::AgentInfo>,
    deadlines: HashMap<(RunId, u32), Ms>,
}

impl<'a> View<'a> {
    fn new(source: &'a Source<'a>) -> Self {
        let known = source.agents;
        let agents = known.iter().flat_map(|known| &known.agents).map(|agent| (agent.name.as_str(), agent));
        let deadlines = known.iter().flat_map(|known| &known.deadlines).map(|due| ((due.run, due.task), due.at_ms));
        Self { source, agents: agents.collect(), deadlines: deadlines.collect() }
    }

    /// What holds a ready task back, if anything does. `None`: it became ready after that was worked out, and why it
    /// waits is not known yet.
    fn held_back(&self, run: RunId, position: u16, task: &Task) -> Option<Option<&'a Block>> {
        let (blocks, ready_at) = (self.source.blocks(), task.ready_at?);
        let covered = ready_at < blocks.at || (ready_at == blocks.at && blocks.at_once.contains(&(run, position)));
        covered.then(|| blocks.tasks.get(&(run, position)))
    }

    /// The version a run is pinned to: versions outlive their runs.
    fn flow(&self, row: &Run) -> Option<&'a Flow> {
        self.source.state.flows().get(&row.flow)?.versions.get(&row.version)
    }

    /// Since when the task's agent has not been connected. `None`: it is, or the leader could not be asked.
    /// `Some(None)`: since a time nobody saw. This leader has not heard of the agent since it took over: the agent was
    /// lost with the last leader or during the takeover, or has yet to come back.
    fn silent(&self, task: &Task) -> Option<Option<Ms>> {
        self.source.agents?;
        match self.agents.get(task.agent.as_deref()?) {
            Some(agent) if agent.connected => None,
            known => Some(known.map(|agent| agent.since_ms)),
        }
    }

    fn deadline(&self, run: RunId, position: u16) -> Option<Ms> {
        self.deadlines.get(&(run, position.into())).copied()
    }

    fn latest(&self, run: RunId, position: u16) -> Option<&'a Attempt> {
        self.source.recent.attempts(run)?.latest.get(&position)
    }

    /// Where the latest attempt runs or ran: the state forgets it at the end.
    fn attempt_agent(&self, run: RunId, position: u16, task: &'a Task) -> &'a str {
        let seen = || self.latest(run, position).map(|attempt| attempt.agent.as_str());
        task.agent.as_deref().or_else(seen).unwrap_or_default()
    }

    /// The agent of a task's row: none while the task waits for its next attempt.
    fn agent(&self, run: RunId, position: u16, task: &'a Task) -> &'a str {
        let waits = matches!(task.state, TaskState::Pending | TaskState::Ready | TaskState::RetryWait);
        if waits { "" } else { self.attempt_agent(run, position, task) }
    }

    /// Unfinished runs, those that need a person sooner first, and how many were left out.
    fn ranked(&self, runs: impl Iterator<Item = (RunId, &'a Run)>) -> (Vec<console::RunRow>, u32) {
        let mut runs: Vec<_> = runs.map(|(run, row)| (self.lead(run, row), run, row)).collect();
        runs.sort_unstable_by_key(|(lead, run, _)| (lead.rank, lead.since.is_none(), lead.since, *run));
        let left_out = count(runs.len().saturating_sub(MOST_RUNS));
        runs.truncate(MOST_RUNS);
        (runs.iter().map(|(lead, run, row)| self.listed(*run, row, lead)).collect(), left_out)
    }

    fn ended(&self, wanted: impl Fn(&Run) -> bool) -> Vec<console::RunRow> {
        let kept = self.source.recent.kept().filter(|(_, row)| wanted(row));
        kept.map(|(run, row)| self.listed(run, row, &self.lead(run, row))).collect()
    }

    fn listed(&self, run: RunId, row: &'a Run, lead: &Lead) -> console::RunRow {
        self.run_row(run, row, lead, &self.spans(run, row, MOST_OVERVIEW_SPANS))
    }

    /// The task that explains why the run is where it is, if one does.
    fn lead(&self, run: RunId, row: &Run) -> Lead {
        let tasks = (0u16..).zip(&row.tasks);
        // A time that was not recorded says nothing, so it goes after those that were.
        let order = |lead: &Lead| (lead.rank, lead.since.is_none(), lead.since, lead.task);
        if let Some((end, at)) = self.source.recent.end(run) {
            let failed = tasks.filter(|(_, task)| end == RunEnd::Failed && task.state == TaskState::Failed);
            let failed = failed.map(|(position, task)| (task.ended_at, Some(position)));
            let failed = failed.map(|(since, task)| Lead { rank: Rank::Ended, since, task });
            return failed.min_by_key(order).unwrap_or(Lead { rank: Rank::Ended, since: Some(at), task: None });
        }
        let open = tasks.filter_map(|(position, task)| {
            let rank = match task.state {
                TaskState::Ready => match self.held_back(run, position, task) {
                    Some(Some(Block::LimitMissing { .. } | Block::LimitTooSmall { .. })) => Rank::NeverFits,
                    _ => Rank::Ready,
                },
                TaskState::Assigned => Rank::Ready,
                TaskState::RetryWait => Rank::RetryWait,
                TaskState::Cancelling => Rank::Cancelling,
                TaskState::Running if self.silent(task).is_some() => Rank::AgentSilent,
                TaskState::Running => Rank::Running,
                _ => return None,
            };
            Some(Lead { rank, since: since(row, task), task: Some(position) })
        });
        open.min_by_key(order).unwrap_or_else(|| {
            let (rank, since) = match row.state {
                RunState::Queued => (Rank::Queued, Some(row.created_at)),
                RunState::Running => (Rank::Running, row.started_at),
                RunState::Cancelling => (Rank::Cancelling, row.cancel_at),
            };
            Lead { rank, since, task: None }
        })
    }

    fn run_row(&self, run: RunId, row: &'a Run, lead: &Lead, spans: &[Drawn<'_>]) -> console::RunRow {
        let flow = self.flow(row);
        let end = self.source.recent.end(run);
        let state = match (end, row.state) {
            (Some((end, _)), _) => run_end(end),
            (None, RunState::Queued) => console::RunState::Queued,
            (None, RunState::Running) => console::RunState::Running,
            (None, RunState::Cancelling) => console::RunState::Cancelling,
        };
        let task = lead.task.and_then(|position| Some((position, row.tasks.get(usize::from(position))?)));
        let remark = match lead.task {
            Some(position) => self.remark(run, row, position),
            None if lead.rank == Rank::Queued => self.flow_full(row),
            None => None,
        };
        let spec = lead.task.and_then(|position| flow?.task(position));
        console::RunRow {
            run,
            flow: row.flow.clone(),
            key: row.key.clone(),
            state: state.into(),
            created_ms: row.created_at,
            started_ms: row.started_at,
            ended_ms: end.map(|(_, at)| at),
            // Not those of the row: it has none before the run starts.
            tasks: flow.map_or(0, |flow| count(flow.tasks().len())),
            tasks_done: count(row.tasks.len()).saturating_sub(row.open),
            task: spec.map(|spec| spec.id.clone()).unwrap_or_default(),
            agent: task.map(|(position, task)| self.agent(run, position, task)).unwrap_or_default().to_owned(),
            since_ms: lead.since,
            remark,
            rank: lead.rank as u32,
            spans: spans.iter().map(Drawn::span).collect(),
        }
    }

    fn flow_full(&self, row: &Run) -> Option<Remark> {
        let entry = self.source.state.flows().get(&row.flow)?;
        let (running, most) = (count(entry.running.len()), entry.current()?.ir().max_active_runs);
        (running >= most).then_some(Remark { why: Some(Why::FlowFull(console::FlowFull { running, most })) })
    }

    /// Why a task is where it is. A queued run has no tasks yet: each of them waits like a pending one.
    fn remark(&self, run: RunId, row: &'a Run, position: u16) -> Option<Remark> {
        let flow = self.flow(row)?;
        let spec = flow.task(position)?;
        let task = row.tasks.get(usize::from(position));
        let upstream = |wanted: fn(TaskState) -> bool| -> Vec<String> {
            let state = |up: u16| row.tasks.get(usize::from(up)).map_or(TaskState::Pending, |task| task.state);
            let wanted = flow.upstream(position).iter().filter(|&&up| wanted(state(up)));
            wanted.filter_map(|&up| flow.task(up)).map(|spec| spec.id.clone()).collect()
        };
        let Some(task) = task.filter(|task| task.state != TaskState::Pending) else {
            let tasks = upstream(|state| !state.is_final());
            let why = (!tasks.is_empty()).then_some(Why::Upstream(console::Upstream { tasks }))?;
            return Some(Remark { why: Some(why) });
        };
        let agent = || task.agent.clone().unwrap_or_default();
        // The state keeps the latest reason that was given, which may be of an attempt before the latest one.
        let reason = || {
            let none = self.latest(run, position).is_some_and(|attempt| attempt.no_reason);
            task.reason.clone().filter(|_| !none).unwrap_or_default()
        };
        let failed_by =
            || self.latest(run, position).map_or(console::FailedBy::Unknown, |attempt| attempt.failed_by).into();
        let why = match task.state {
            TaskState::Ready => {
                let (pool, blocks) = (flow.ir().pool.clone(), self.source.blocks());
                let rooms = &blocks.rooms;
                let room = |needs: &[&str]| rooms.as_ref().map(|rooms| room(rooms, &pool, needs)).unwrap_or_default();
                match self.held_back(run, position, task)? {
                    Some(block) => blocked(block.clone(), room(&[]).0, pool),
                    None => {
                        let needs = if blocks.by_feature { flow.needs(position) } else { &[] };
                        let ((connected, with_room), known) = (room(needs), rooms.is_some());
                        let feature = needs.join(" and ");
                        Why::PoolWait(console::PoolWait { pool, known, connected, with_room, feature })
                    }
                }
            }
            TaskState::Assigned => Why::Sent(console::Sent { agent: agent() }),
            TaskState::Running => {
                let since_ms = self.silent(task)?;
                let presumed_gone_ms = self.deadline(run, position);
                Why::AgentSilent(console::AgentSilent { agent: agent(), since_ms, presumed_gone_ms })
            }
            TaskState::RetryWait => Why::RetryWait(console::RetryWait {
                attempt: task.attempts,
                most: spec.retry.max_attempts,
                reason: reason(),
                retry_ms: task.retry_at?,
                user_failures: task.user_failures,
                platform_failures: task.infra_failures,
                latest: failed_by(),
            }),
            TaskState::Cancelling => Why::Stopping(console::Stopping { agent: agent(), task: spec.id.clone() }),
            TaskState::Failed => {
                Why::Failed(console::Failed { reason: reason(), attempts: task.attempts, latest: failed_by() })
            }
            TaskState::UpstreamFailed => {
                let tasks = upstream(|state| {
                    matches!(state, TaskState::Failed | TaskState::UpstreamFailed | TaskState::Cancelled)
                });
                Why::UpstreamFailed(console::UpstreamFailed { tasks })
            }
            TaskState::NotTaken => Why::NotTaken(console::NotTaken {}),
            TaskState::Pending | TaskState::Succeeded | TaskState::Cancelled => return None,
        };
        Some(Remark { why: Some(why) })
    }

    /// The latest `most` spans of a run, in the order of time.
    fn spans(&self, run: RunId, row: &'a Run, most: usize) -> Vec<Drawn<'a>> {
        let blank = Drawn {
            position: None,
            task: "",
            order: 0,
            attempt: 0,
            kind: SpanKind::Waiting,
            from: None,
            to: None,
            due: None,
            agent: "",
        };
        if row.state == RunState::Queued {
            return vec![Drawn { from: Some(row.created_at), ..blank }];
        }
        let Some(flow) = self.flow(row) else { return Vec::new() };
        let seen = self.source.recent.attempts(run);
        // An attempt that failed and is not, or will not be, the latest one.
        let failed = |position: u16, attempt: &'a Attempt| Drawn {
            position: Some(position),
            task: flow.task(position).map_or("", |spec| &spec.id),
            order: 2 * u64::from(attempt.number),
            attempt: attempt.number,
            kind: SpanKind::Failed,
            from: attempt.started,
            to: attempt.ended,
            agent: &attempt.agent,
            ..blank
        };
        let earlier = seen.map_or(&[][..], |seen| &seen.earlier);
        let mut spans: Vec<_> = earlier.iter().map(|(position, attempt)| failed(*position, attempt)).collect();
        for ((position, task), spec) in (0u16..).zip(&row.tasks).zip(flow.tasks()) {
            let order = 2 * u64::from(task.attempts);
            let waiting = Drawn { position: Some(position), task: &spec.id, order: order + 1, ..blank };
            let agent = self.attempt_agent(run, position, task);
            let attempt = Drawn { order, attempt: task.attempts, agent, ..waiting };
            let over = Drawn { from: task.started_at, to: task.ended_at, ..attempt };
            let latest = seen.and_then(|seen| seen.latest.get(&position));
            let lost = latest.filter(|attempt| attempt.failed).map(|attempt| failed(position, attempt));
            match task.state {
                TaskState::Pending | TaskState::NotTaken | TaskState::UpstreamFailed => {}
                TaskState::Ready => {
                    spans.extend(lost);
                    spans.push(Drawn { from: task.ready_at, ..waiting });
                }
                TaskState::Assigned => spans.push(Drawn { from: task.assigned_at, ..attempt }),
                TaskState::Running => match self.silent(task) {
                    None => spans.push(Drawn { kind: SpanKind::Running, from: task.started_at, ..attempt }),
                    Some(since) => {
                        // What the leader said may be older than the attempt. Of a break that nobody saw no time is
                        // made up: the whole attempt is one span, which runs as far as the journal says.
                        let cut = since.max(task.started_at);
                        if task.started_at != cut {
                            let (from, to) = (task.started_at, cut);
                            spans.push(Drawn { kind: SpanKind::Running, from, to, ..attempt });
                        }
                        let (kind, due) = (SpanKind::AgentSilent, self.deadline(run, position));
                        spans.push(Drawn { kind, from: cut, due, order: order + 1, ..attempt });
                    }
                },
                TaskState::Cancelling => {
                    // The time it ran before is a span of its own, or it would vanish until the attempt is over.
                    if task.started_at.is_some() && task.started_at < row.cancel_at {
                        let (from, to) = (task.started_at, row.cancel_at);
                        spans.push(Drawn { kind: SpanKind::Running, from, to, ..attempt });
                    }
                    let (kind, from) = (SpanKind::Cancelling, row.cancel_at);
                    spans.push(Drawn { kind, from, order: order + 1, ..attempt });
                }
                TaskState::RetryWait => {
                    spans.push(Drawn { kind: SpanKind::Failed, ..over });
                    spans.push(Drawn { from: task.ended_at, due: task.retry_at, ..waiting });
                }
                TaskState::Succeeded => spans.push(Drawn { kind: SpanKind::Succeeded, ..over }),
                TaskState::Failed => spans.push(Drawn { kind: SpanKind::Failed, ..over }),
                // The state's `ended_at` is when it was cancelled, also if its latest attempt had failed before.
                TaskState::Cancelled if lost.is_some() => spans.extend(lost),
                TaskState::Cancelled => {
                    if task.started_at.is_some() || latest.is_some_and(|attempt| attempt.ran) {
                        spans.push(Drawn { kind: SpanKind::Cancelled, ..over });
                    }
                }
            }
        }
        spans.sort_unstable_by_key(Drawn::age);
        spans.drain(..spans.len().saturating_sub(most));
        spans
    }

    fn limits(&self) -> Vec<console::LimitRow> {
        let state = self.source.state;
        let row = |name: &str| console::LimitRow { name: name.to_owned(), ..Default::default() };
        let mut rows: BTreeMap<&str, console::LimitRow> = BTreeMap::new();
        for (name, limit) in state.limits() {
            rows.insert(
                name,
                console::LimitRow { exists: true, capacity: limit.capacity, held: limit.held, ..row(name) },
            );
        }
        for (&(run, position), block) in &self.source.blocks().tasks {
            let Some(task) = state.task(run, position) else { continue };
            // It may have gone on since then, and even be ready again.
            if task.state != TaskState::Ready || self.held_back(run, position, task).is_none() {
                continue;
            }
            let limit = match block {
                Block::RunFull { .. } | Block::FeatureMissing { .. } => continue,
                Block::LimitMissing { limit }
                | Block::LimitTooSmall { limit, .. }
                | Block::LimitFull { limit, .. }
                | Block::LimitKept { limit } => limit,
            };
            let row = rows.entry(limit).or_insert_with(|| row(limit));
            row.waiting += 1;
            row.waiting_since_ms = row.waiting_since_ms.into_iter().chain(task.ready_at).min();
        }
        let mut holders: HashMap<&str, Vec<(RunId, u16, u32)>> = HashMap::new();
        for &(run, position) in state.held_by().values().flatten() {
            let spec = state.flow_of(run).and_then(|flow| flow.task(position));
            for limit in spec.map_or(&[][..], |spec| &spec.limits) {
                holders.entry(&limit.name).or_default().push((run, position, limit.weight));
            }
        }
        for (name, mut held) in holders {
            let Some(row) = rows.get_mut(name) else { continue };
            row.holders_left_out = count(held.len().saturating_sub(MOST_HOLDERS));
            held.sort_unstable();
            held.truncate(MOST_HOLDERS);
            let holder = |(id, position, weight)| {
                let (run, spec) = (state.run(id)?, state.flow_of(id)?.task(position)?);
                let (flow, key, task) = (run.flow.clone(), run.key.clone(), spec.id.clone());
                Some(console::Holder { run: id, flow, key, task, weight })
            };
            row.holders = held.into_iter().filter_map(holder).collect();
        }
        rows.into_values().collect()
    }

    /// Every pool that a current version names, that has a queue, or that an agent is in: a flow may have moved to
    /// another pool while its runs still hold agents of the last one.
    fn pools(&self) -> Vec<console::PoolRow> {
        let state = self.source.state;
        let mut pools: BTreeMap<&str, Vec<console::AgentRow>> = BTreeMap::new();
        let current = state.flows().values().filter_map(|entry| Some(entry.current()?.ir().pool.as_str()));
        for pool in current.chain(state.ready().keys().map(String::as_str)) {
            pools.entry(pool).or_default();
        }
        let gone = |name: &str| {
            let held = state.held_by().get(name).into_iter().flatten();
            held.filter_map(|&(run, task)| self.deadline(run, task)).min()
        };
        for (&name, agent) in &self.agents {
            pools.entry(&agent.pool).or_default().push(console::AgentRow {
                name: name.to_owned(),
                known: true,
                connected: agent.connected,
                since_ms: Some(agent.since_ms),
                capacity: agent.capacity,
                held: held(state, name),
                presumed_gone_ms: if agent.connected { None } else { gone(name) },
            });
        }
        for (name, tasks) in state.held_by().iter().filter(|(name, _)| !self.agents.contains_key(name.as_str())) {
            // An agent is in one pool: that of any task it holds.
            let Some(flow) = tasks.first().and_then(|&(run, _)| state.flow_of(run)) else { continue };
            pools.entry(&flow.ir().pool).or_default().push(console::AgentRow {
                name: name.clone(),
                held: count(tasks.len()),
                presumed_gone_ms: gone(name),
                ..Default::default()
            });
        }
        let row = |(name, mut agents): (&str, Vec<console::AgentRow>)| {
            agents.sort_unstable_by(|a, b| a.name.cmp(&b.name));
            let queue = state.ready().get(name);
            console::PoolRow {
                name: name.to_owned(),
                ready: queue.map_or(0, |queue| count(queue.len())),
                ready_since_ms: queue.and_then(|queue| queue.first()).map(|&(at, ..)| at),
                agents,
            }
        };
        pools.into_iter().map(row).collect()
    }
}

/// Tasks the agent holds a slot for.
fn held(state: &State, agent: &str) -> u32 {
    state.held_by().get(agent).map_or(0, |tasks| count(tasks.len()))
}

/// `connected` are the agents of the task's pool.
fn blocked(block: Block, connected: u32, pool: String) -> Why {
    match block {
        Block::RunFull { active, most } => Why::RunFull(console::RunFull { active, most }),
        Block::FeatureMissing { feature } => Why::FeatureMissing(console::FeatureMissing { pool, feature, connected }),
        Block::LimitMissing { limit } => Why::LimitMissing(console::LimitMissing { limit }),
        Block::LimitTooSmall { limit, capacity, weight } => {
            Why::LimitTooSmall(console::LimitTooSmall { limit, capacity, weight })
        }
        Block::LimitFull { limit, held, capacity, weight } => {
            Why::LimitFull(console::LimitFull { limit, held, capacity, weight })
        }
        Block::LimitKept { limit } => Why::LimitKept(console::LimitKept { limit }),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
pub mod tests {
    use std::time::{Duration, Instant};

    use ostro_core::fact::{Cause, Fact, Feature, Ref, SkipReason, Token, Trigger, Value};
    use ostro_core::ir::Ir;
    use ostro_core::leader::Input;
    use ostro_proto::prost::Message as _;
    use serde_json::json;

    use super::*;
    use crate::standby;

    /// A node that follows a journal the test writes. Each fact is of the time `at`.
    pub struct Node {
        state: State,
        recent: Recent,
        seq: i64,
        pub at: Ms,
        agents: Option<proto::Agents>,
        /// The journal, as far as it is written.
        pub facts: Vec<Fact>,
    }

    pub fn task(id: &str, extra: Json) -> Json {
        let mut task = json!({"id": id, "kind": "python", "entrypoint": format!("m:{id}"), "code_hash": "h",
            "inputs": [], "after": [], "outputs": [{"name": "return", "type": {}, "inline": true}],
            "retry": {"max_attempts": 3, "delay_ms": 0, "backoff": 1.0, "max_delay_ms": 0}, "timeout_ms": null,
            "lease_ms": 1000, "limits": [], "resources": {}, "mode": "warm"});
        task.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        task
    }

    pub fn flow(id: &str, tasks: &[Json], extra: Json) -> Flow {
        let mut ir = json!({"format": ostro_core::ir::FORMAT, "id": id, "namespace": "n", "version": "1", "image": "i",
            "pool": "p", "params": {}, "schedule": null, "catch_up": "none", "max_active_runs": 10_000,
            "max_active_tasks": 16, "tasks": tasks});
        ir.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        Flow::new(serde_json::from_value::<Ir>(ir).unwrap()).unwrap()
    }

    /// Flow `f` of one task `a`.
    fn one(extra: Json) -> Flow {
        flow("f", &[task("a", extra)], json!({}))
    }

    fn agent(name: &str, capacity: u32, silent_since: Option<Ms>) -> proto::AgentInfo {
        let connected = silent_since.is_none();
        proto::AgentInfo {
            name: name.into(),
            pool: "p".into(),
            capacity,
            connected,
            since_ms: silent_since.unwrap_or(1),
            ..Default::default()
        }
    }

    impl Node {
        /// Without `attempt-times`, and without an answer of the leader.
        fn plain(flow: Flow) -> Self {
            let state = State::default();
            let mut node = Self { recent: Recent::new(&state), state, seq: 0, at: 1, agents: None, facts: vec![] };
            node.publish(flow);
            node
        }

        /// With the feature, and an agent `w` with room for a hundred.
        pub fn new(flow: Flow) -> Self {
            let mut node = Self::plain(flow);
            node.fold(Fact::FeatureEnabled { at: 1, feature: Feature::AttemptTimes });
            node.knows(vec![agent("w", 100, None)], &[]);
            node
        }

        fn knows(&mut self, agents: Vec<proto::AgentInfo>, deadlines: &[(RunId, u32, Ms)]) {
            let deadlines = deadlines.iter().map(|&(run, task, at_ms)| proto::Deadline { run, task, at_ms }).collect();
            self.agents = Some(proto::Agents { epoch: 1, agents, deadlines, by_feature: true });
        }

        pub fn fold(&mut self, fact: Fact) {
            standby::fold(&mut self.state, &mut self.recent, &fact).unwrap();
            self.seq += 1;
            self.facts.push(fact);
        }

        pub fn publish(&mut self, flow: Flow) {
            let (at, id, version) = (self.at, flow.id().to_owned(), flow.version().to_owned());
            self.fold(Fact::FlowRegistered { at, flow });
            self.fold(Fact::FlowActivated { at, flow: id, version });
        }

        /// From here on the journal tells a task's own failures from the platform's.
        pub fn tell_causes(&mut self) {
            self.fold(Fact::FeatureEnabled { at: self.at, feature: Feature::FailureCause });
        }

        fn limit(&mut self, name: &str, capacity: u32) {
            self.fold(Fact::LimitSet { at: self.at, name: name.into(), capacity });
        }

        pub fn queue(&mut self, run: RunId, flow: &str) {
            self.fold(Fact::RunCreated {
                at: self.at,
                run,
                flow: flow.into(),
                version: "1".into(),
                key: format!("k{run}"),
                partition: None,
                generation: 1,
                params: json!({}),
                trigger: Trigger::Manual,
            });
        }

        pub fn start(&mut self, run: RunId) {
            self.queue(run, "f");
            self.fold(Fact::RunStarted { at: self.at, run });
        }

        pub fn ready(&mut self, run: RunId, task: u16) {
            self.fold(Fact::TaskReady { at: self.at, run, task });
        }

        pub fn token(&self, run: RunId, task: u16, attempt: u32) -> Token {
            Token { run, task, attempt, nonce: 1 }
        }

        pub fn assign(&mut self, run: RunId, task: u16, agent: &str) {
            let token = self.token(run, task, self.state.task(run, task).unwrap().attempts + 1);
            self.fold(Fact::TaskAssigned { at: self.at, token, agent: agent.into() });
        }

        /// From ready to running at once.
        pub fn run(&mut self, run: RunId, task: u16, agent: &str) {
            self.ready(run, task);
            self.assign(run, task, agent);
            self.fold(Fact::TaskRunning { at: self.at, run, task });
        }

        pub fn fail(&mut self, run: RunId, task: u16, retry_at: Option<Ms>, reason: Option<&str>) {
            let (at, cause, reason) = (self.at, Cause::User, reason.map(Into::into));
            self.fold(Fact::TaskFailed { at, run, task, cause, retry_at, reason });
        }

        pub fn succeed(&mut self, run: RunId, task: u16) {
            self.returned(run, task, vec![]);
        }

        pub fn returned(&mut self, run: RunId, task: u16, outputs: Vec<Data>) {
            let token = self.state.task(run, task).unwrap().token.unwrap();
            self.fold(Fact::TaskSucceeded { at: self.at, token, outputs });
        }

        pub fn data(&self, run: RunId, task: &str) -> Held {
            task_data(&self.state, &self.recent, run, task)
        }

        /// As the node's loop does.
        pub fn answer(&self, read: crate::hub::Read) {
            let at = (&self.state, self.seq);
            let (reply, answer) = standby::answer(read, at, &self.recent, None, &mut Default::default());
            drop(reply.send(answer));
        }

        pub fn finish(&mut self, run: RunId, end: RunEnd) {
            self.fold(Fact::RunFinished { at: self.at, run, end });
        }

        fn source(&self) -> Source<'_> {
            let agents = self.agents.as_ref();
            Source { state: &self.state, recent: &self.recent, seq: self.seq, agents, blocks: Arc::default() }
        }

        pub fn overview(&self) -> console::Overview {
            overview(&self.source())
        }

        pub fn page(&self, run: RunId) -> console::RunPage {
            run_page(&self.source(), run, MOST_SPANS, "").unwrap()
        }

        fn why(&self, run: RunId, task: usize) -> Option<Why> {
            self.page(run).tasks[task].remark.clone().map(|remark| remark.why.unwrap())
        }
    }

    pub fn inline(name: &str, value: Json) -> Data {
        Data { name: name.into(), value: Value::Inline(value) }
    }

    pub fn stored(name: &str) -> Data {
        let (uri, version_id, checksum) = (format!("s3://b/{name}"), "v1".into(), "sha256:00".into());
        let value = Value::Ref(Ref { uri, version_id, checksum, size: 1 << 40, schema: json!({"rows": "a\0b"}) });
        Data { name: name.into(), value }
    }

    pub fn input(name: &str, from: Json) -> Json {
        json!({"name": name, "from": from})
    }

    pub fn output_of(name: &str, task: &str, output: &str) -> Json {
        input(name, json!({"output": {"task": task, "name": output}}))
    }

    fn held(node: &Node, run: RunId, task: &str) -> console::TaskData {
        match node.data(run, task) {
            Held::Data(data) => data,
            other => panic!("{other:?}"),
        }
    }

    /// The names and values, a stored one by its address.
    pub fn values(data: &[console::Datum]) -> Vec<(&str, Option<&str>)> {
        data.iter()
            .map(|datum| {
                let value = datum.value.as_ref().map(|value| match value {
                    datum::Value::Json(json) => json.as_str(),
                    datum::Value::Stored(stored) => stored.uri.as_str(),
                });
                (datum.name.as_str(), value)
            })
            .collect()
    }

    type Bar = (SpanKind, u32, Option<Ms>, Option<Ms>, Option<Ms>, String);

    fn bars(spans: &[console::Span]) -> Vec<Bar> {
        let bar = |span: &console::Span| {
            (span.kind(), span.attempt, span.from_ms, span.to_ms, span.due_ms, span.agent.clone())
        };
        spans.iter().map(bar).collect()
    }

    // Why a run or a task is where it is.

    #[test]
    fn a_queued_run_says_that_its_flow_is_at_its_most() {
        let mut node = Node::new(flow("f", &[task("a", json!({}))], json!({"max_active_runs": 1})));
        node.start(1);
        node.at = 5;
        node.queue(2, "f");
        let row = node.overview().runs.into_iter().find(|row| row.run == 2).unwrap();
        assert_eq!(row.remark.unwrap().why, Some(Why::FlowFull(console::FlowFull { running: 1, most: 1 })));
        assert_eq!((row.rank, row.since_ms, row.tasks), (Rank::Queued as u32, Some(5), 1));
        assert_eq!(row.task, "");
        assert_eq!(bars(&row.spans), [(SpanKind::Waiting, 0, Some(5), None, None, String::new())]);
        assert_eq!(node.page(2).tasks[0].state(), console::TaskState::Pending);
    }

    #[test]
    fn a_pending_task_names_the_tasks_it_waits_for() {
        let tasks = [task("a", json!({})), task("b", json!({})), task("c", json!({"after": ["a", "b"]}))];
        let mut node = Node::new(flow("f", &tasks, json!({})));
        node.start(1);
        node.run(1, 0, "w");
        node.run(1, 1, "w");
        node.succeed(1, 0);
        assert_eq!(node.why(1, 2), Some(Why::Upstream(console::Upstream { tasks: vec!["b".into()] })));
        assert_eq!(node.page(1).tasks[2].since_ms, Some(1), "since its run started");
    }

    #[test]
    fn a_ready_task_of_a_full_run_says_so() {
        let tasks = [task("a", json!({})), task("b", json!({}))];
        let mut node = Node::new(flow("f", &tasks, json!({"max_active_tasks": 1})));
        node.start(1);
        node.run(1, 0, "w");
        node.ready(1, 1);
        assert_eq!(node.why(1, 1), Some(Why::RunFull(console::RunFull { active: 1, most: 1 })));
    }

    #[test]
    fn a_limit_nobody_created_is_named_and_listed() {
        let mut node = Node::new(one(json!({"limits": [{"name": "x", "weight": 1}]})));
        node.start(1);
        node.at = 7;
        node.ready(1, 0);
        assert_eq!(node.why(1, 0), Some(Why::LimitMissing(console::LimitMissing { limit: "x".into() })));
        let listed =
            console::LimitRow { name: "x".into(), waiting: 1, waiting_since_ms: Some(7), ..Default::default() };
        let overview = node.overview();
        assert_eq!(overview.limits, [listed]);
        assert_eq!(overview.runs[0].rank, Rank::NeverFits as u32);
    }

    /// Two runs of one task that takes 2 of the limit `x`.
    fn sharing(capacity: u32) -> Node {
        let mut node = Node::new(one(json!({"limits": [{"name": "x", "weight": 2}]})));
        node.limit("x", capacity);
        node.start(1);
        node.start(2);
        node
    }

    #[test]
    fn a_full_limit_says_who_holds_it_and_who_waits() {
        let mut node = sharing(3);
        node.run(1, 0, "w");
        node.at = 9;
        node.ready(2, 0);
        let full = console::LimitFull { limit: "x".into(), held: 2, capacity: 3, weight: 2 };
        assert_eq!(node.why(2, 0), Some(Why::LimitFull(full)));
        let holder = console::Holder { run: 1, flow: "f".into(), key: "k1".into(), task: "a".into(), weight: 2 };
        let row = console::LimitRow {
            name: "x".into(),
            exists: true,
            capacity: 3,
            held: 2,
            waiting: 1,
            waiting_since_ms: Some(9),
            holders: vec![holder],
            holders_left_out: 0,
        };
        assert_eq!(node.overview().limits, [row]);
    }

    #[test]
    fn a_limit_kept_for_a_task_ahead_says_so_only_while_a_pass_would_come() {
        let limits = |weight| json!({"limits": [{"name": "x", "weight": weight}]});
        let tasks = [task("a", limits(1)), task("heavy", limits(2)), task("light", limits(1))];
        let mut node = Node::new(flow("f", &tasks, json!({})));
        node.limit("x", 2);
        node.start(1);
        node.run(1, 0, "w");
        node.ready(1, 1);
        node.ready(1, 2);
        assert_eq!(node.why(1, 2), Some(Why::LimitKept(console::LimitKept { limit: "x".into() })));
        node.agents = None;
        assert!(matches!(node.why(1, 2), Some(Why::PoolWait(_))), "nobody can say that a pass would come to it");
    }

    #[test]
    fn a_task_that_never_fits_its_limit_says_so() {
        let mut node = sharing(1);
        node.ready(1, 0);
        let small = console::LimitTooSmall { limit: "x".into(), capacity: 1, weight: 2 };
        assert_eq!(node.why(1, 0), Some(Why::LimitTooSmall(small)));
        assert_eq!(node.overview().runs[0].rank, Rank::NeverFits as u32);
    }

    #[test]
    fn a_task_nothing_holds_back_waits_for_an_agent_of_its_pool() {
        let mut node = Node::new(one(json!({})));
        node.start(1);
        node.start(2);
        node.run(1, 0, "full");
        node.ready(2, 0);
        let other = proto::AgentInfo { pool: "other".into(), ..agent("elsewhere", 5, None) };
        node.knows(vec![agent("full", 1, None), agent("silent", 5, Some(1)), other], &[]);
        let wait = |known, connected| console::PoolWait { pool: "p".into(), known, connected, ..Default::default() };
        assert_eq!(node.why(2, 0), Some(Why::PoolWait(wait(true, 1))));
        node.agents = None;
        assert_eq!(node.why(2, 0), Some(Why::PoolWait(wait(false, 0))));
    }

    #[test]
    fn a_task_says_which_feature_no_connected_agent_of_its_pool_has() {
        let image = format!("code:sha256:{}", "0".repeat(64));
        let limits = json!({"limits": [{"name": "x", "weight": 1}]});
        let mut node = Node::new(flow("f", &[task("a", limits)], json!({"image": image})));
        node.limit("x", 1);
        for run in 1..=3 {
            node.start(run);
        }
        node.run(1, 0, "new");
        node.ready(2, 0);
        node.ready(3, 0);
        let new = |capacity| proto::AgentInfo { features: vec!["code".into()], ..agent("new", capacity, None) };
        let odd = proto::AgentInfo { features: vec!["code2".into()], ..agent("odd", 5, None) };
        let other = proto::AgentInfo { pool: "other".into(), ..new(5) };
        let lost = proto::AgentInfo { connected: false, ..new(5) };

        // Agents with room are there, and none that can do it: neither one of another pool nor one that is lost.
        for without in [other, lost] {
            node.knows(vec![agent("old", 5, None), odd.clone(), without], &[]);
            let missing = console::FeatureMissing { pool: "p".into(), feature: "code".into(), connected: 2 };
            assert_eq!(node.why(2, 0), Some(Why::FeatureMissing(missing)), "told before the full limit");
            let overview = node.overview();
            // As a task whose pool has no agent at all: the next one to connect may be the one it waits for.
            assert_eq!(overview.runs.iter().filter(|row| row.rank == Rank::Ready as u32).count(), 2);
            assert_eq!((overview.limits[0].held, overview.limits[0].waiting), (1, 0), "it does not wait for the limit");
        }

        // From here on the agents alone hold it back. Those without the feature are not counted for it.
        node.limit("x", 9);
        let wait = |known, connected, with_room| {
            let (pool, feature) = ("p".to_owned(), "code".to_owned());
            Some(Why::PoolWait(console::PoolWait { pool, known, connected, with_room, feature }))
        };
        node.knows(vec![agent("old", 5, None), odd.clone(), new(1)], &[]);
        assert_eq!(node.why(2, 0), wait(true, 1, 0), "the one that can is full");
        node.knows(vec![agent("old", 0, None), new(2)], &[]);
        assert_eq!(node.why(2, 0), wait(true, 1, 1));
        node.knows(vec![], &[]);
        assert_eq!(node.why(2, 0), wait(true, 0, 0), "no agent at all");
        node.agents = None;
        assert_eq!(node.why(2, 0), wait(false, 0, 0));
    }

    /// A task may need two features at once: the packed code's and the secrets'. Only an agent with both can take it.
    #[test]
    fn a_task_that_declares_secrets_says_that_no_agent_of_its_pool_can_read_them() {
        let secret = json!({"secrets": ["crm"]});
        let image = format!("code:sha256:{}", "0".repeat(64));
        for (image, packed) in [("image", false), (image.as_str(), true)] {
            let mut node = Node::new(flow("f", &[task("a", secret.clone())], json!({"image": image})));
            node.start(1);
            node.ready(1, 0);
            let with = |name: &str, features: &[&str]| proto::AgentInfo {
                features: features.iter().map(|&feature| feature.into()).collect(),
                ..agent(name, 5, None)
            };
            node.knows(vec![agent("plain", 5, None), with("packed", &["code"])], &[]);
            let missing = |feature: &str, connected| {
                let (pool, feature) = ("p".into(), feature.into());
                Some(Why::FeatureMissing(console::FeatureMissing { pool, feature, connected }))
            };
            assert_eq!(node.why(1, 0), missing("secrets", 2));

            node.knows(vec![with("packed", &["code"]), with("secretive", &["secrets"])], &[]);
            let wait = |feature: &str, connected| {
                let (pool, feature) = ("p".into(), feature.into());
                Some(Why::PoolWait(console::PoolWait { pool, known: true, connected, with_room: connected, feature }))
            };
            let expected = if packed { missing("code and secrets", 2) } else { wait("secrets", 1) };
            assert_eq!(node.why(1, 0), expected);

            node.knows(vec![with("both", &["code", "secrets"])], &[]);
            assert_eq!(node.why(1, 0), wait(if packed { "code and secrets" } else { "secrets" }, 1));
        }
    }

    /// As during an upgrade, when this node is new and the leader is not yet.
    #[test]
    fn a_leader_from_before_the_features_gives_any_task_to_any_agent_and_the_page_says_so() {
        let image = format!("code:sha256:{}", "0".repeat(64));
        let mut node = Node::new(flow("f", &[task("a", json!({}))], json!({"image": image})));
        node.start(1);
        node.ready(1, 0);
        for (capacity, with_room) in [(5, 1), (0, 0)] {
            node.knows(vec![agent("old", capacity, None)], &[]);
            node.agents.as_mut().unwrap().by_feature = false;
            let wait =
                console::PoolWait { pool: "p".into(), known: true, connected: 1, with_room, feature: String::new() };
            assert_eq!(node.why(1, 0), Some(Why::PoolWait(wait)));
        }
    }

    #[test]
    fn a_task_that_became_ready_after_the_kept_result_is_given_no_reason() {
        let mut node = Node::new(flow("f", &[task("a", json!({})), task("b", json!({}))], json!({})));
        node.start(1);
        node.ready(1, 0);
        let kept = node.source().blocks;
        kept.get_or_init(|| Blocks::new(&node.source()));
        let page =
            |node: &Node| run_page(&Source { blocks: kept.clone(), ..node.source() }, 1, MOST_SPANS, "").unwrap();
        let remarks = |page: &console::RunPage| page.tasks.iter().map(|t| t.remark.is_some()).collect::<Vec<_>>();
        assert!(matches!(node.why(1, 0), Some(Why::PoolWait(_))));
        node.ready(1, 1);
        assert_eq!(remarks(&page(&node)), [true, false], "the second one is not in it, though of the same time");
        assert!(matches!(node.why(1, 1), Some(Why::PoolWait(_))), "the next result has it");
        // The first one is ready again: what was found for it is of the time before.
        node.at = 2;
        node.assign(1, 0, "w");
        node.fold(Fact::AssignmentAbandoned { at: 2, run: 1, task: 0 });
        let page = page(&node);
        assert_eq!(remarks(&page), [false, false]);
        let row = page.run.unwrap();
        assert_eq!((row.task.as_str(), row.rank, row.remark), ("b", Rank::Ready as u32, None));
    }

    #[test]
    fn an_assigned_task_names_the_agent_it_was_sent_to() {
        let mut node = Node::new(one(json!({})));
        node.start(1);
        node.ready(1, 0);
        node.at = 4;
        node.assign(1, 0, "w");
        assert_eq!(node.why(1, 0), Some(Why::Sent(console::Sent { agent: "w".into() })));
        let row = &node.overview().runs[0];
        assert_eq!((row.rank, row.agent.as_str(), row.since_ms), (Rank::Ready as u32, "w", Some(4)));
        assert_eq!(bars(&row.spans), [(SpanKind::Waiting, 1, Some(4), None, None, "w".into())]);
    }

    #[test]
    fn a_task_that_waits_to_retry_says_why_it_failed_and_when_it_goes_on() {
        let mut node = Node::new(one(json!({})));
        node.tell_causes();
        node.start(1);
        node.at = 10;
        node.run(1, 0, "w");
        node.at = 20;
        node.fail(1, 0, Some(90), Some("ValueError: x"));
        let wait = console::RetryWait {
            attempt: 1,
            most: 3,
            reason: "ValueError: x".into(),
            retry_ms: 90,
            user_failures: 1,
            platform_failures: 0,
            latest: console::FailedBy::Task.into(),
        };
        assert_eq!(node.why(1, 0), Some(Why::RetryWait(wait)));
        let row = &node.overview().runs[0];
        assert_eq!((row.rank, row.agent.as_str(), row.since_ms), (Rank::RetryWait as u32, "", Some(20)));
        let failed = (SpanKind::Failed, 1, Some(10), Some(20), None, "w".into());
        // With a due time and no agent: a retry.
        assert_eq!(bars(&row.spans), [failed, (SpanKind::Waiting, 0, Some(20), None, Some(90), String::new())]);
    }

    #[test]
    fn a_reason_is_never_shown_for_an_attempt_that_gave_none() {
        let mut node = Node::new(one(json!({})));
        node.tell_causes();
        node.start(1);
        node.run(1, 0, "w");
        node.fail(1, 0, Some(1), Some("ValueError: x"));
        node.run(1, 0, "w");
        node.fold(Fact::AttemptSuspected { at: 1, run: 1, task: 0, retry_at: Some(1) });
        let reason = |node: &Node| match node.why(1, 0) {
            Some(Why::RetryWait(wait)) => (wait.attempt, wait.reason, wait.platform_failures),
            Some(Why::Failed(failed)) => (failed.attempts, failed.reason, 0),
            other => panic!("{other:?}"),
        };
        assert_eq!(reason(&node), (2, String::new(), 1), "the state still has the first attempt's reason");
        assert_eq!(latest_failure(&node), console::FailedBy::Lost);
        node.run(1, 0, "w");
        node.fail(1, 0, None, None);
        assert_eq!(reason(&node), (3, String::new(), 0));
        assert_eq!(latest_failure(&node), console::FailedBy::Task);
    }

    /// Who the remark on the first task of run 1 says caused its latest failure.
    fn latest_failure(node: &Node) -> console::FailedBy {
        match node.why(1, 0) {
            Some(Why::RetryWait(wait)) => wait.latest(),
            Some(Why::Failed(failed)) => failed.latest(),
            other => panic!("{other:?}"),
        }
    }

    /// The first task of run 1 runs again, and its agent reports a failure that is not the task's.
    fn platform_failure(node: &mut Node, retry_at: Option<Ms>) {
        node.run(1, 0, "w");
        node.fold(Fact::TaskFailed { at: 1, run: 1, task: 0, cause: Cause::Infra, retry_at, reason: None });
    }

    #[test]
    fn a_failure_the_agent_reports_as_not_the_tasks_is_the_platforms() {
        let mut node = Node::new(one(json!({})));
        node.tell_causes();
        node.start(1);
        platform_failure(&mut node, Some(1));
        assert_eq!(latest_failure(&node), console::FailedBy::Platform);
        platform_failure(&mut node, None);
        assert!(matches!(node.why(1, 0), Some(Why::Failed(_))));
        assert_eq!(latest_failure(&node), console::FailedBy::Platform);
    }

    #[test]
    fn a_task_on_an_agent_that_is_not_connected_says_since_when_and_until_when() {
        let mut node = Node::new(one(json!({})));
        node.start(1);
        node.at = 10;
        node.run(1, 0, "w");
        node.knows(vec![agent("w", 5, Some(30))], &[(1, 0, 70)]);
        let silent = console::AgentSilent { agent: "w".into(), since_ms: Some(30), presumed_gone_ms: Some(70) };
        assert_eq!(node.why(1, 0), Some(Why::AgentSilent(silent)));
        let overview = node.overview();
        let expected = [
            (SpanKind::Running, 1, Some(10), Some(30), None, "w".into()),
            (SpanKind::AgentSilent, 1, Some(30), None, Some(70), "w".into()),
        ];
        assert_eq!(bars(&overview.runs[0].spans), expected);
        assert_eq!(overview.runs[0].rank, Rank::AgentSilent as u32);
        let row = &overview.pools[0].agents[0];
        assert_eq!((row.known, row.connected, row.held, row.presumed_gone_ms), (true, false, 1, Some(70)));
        // An answer of the leader from before the attempt: it never ran for less than no time.
        node.knows(vec![agent("w", 5, Some(3))], &[]);
        let spans = bars(&node.page(1).tasks[0].spans);
        assert_eq!(spans, [(SpanKind::AgentSilent, 1, Some(10), None, None, "w".into())]);
    }

    fn cancelling(node: &mut Node, run: RunId, tasks: &[u16]) {
        node.fold(Fact::RunCancelling { at: node.at, run });
        for &task in tasks {
            node.fold(Fact::TaskCancelling { at: node.at, run, task });
        }
    }

    #[test]
    fn a_cancelled_run_waits_for_an_agent_to_stop_its_task() {
        let mut node = Node::new(one(json!({})));
        node.start(1);
        node.run(1, 0, "w");
        node.at = 30;
        cancelling(&mut node, 1, &[0]);
        let row = &node.overview().runs[0];
        let stopping = console::Stopping { agent: "w".into(), task: "a".into() };
        assert_eq!(row.remark.clone().unwrap().why, Some(Why::Stopping(stopping)));
        assert_eq!(
            (row.rank, row.state(), row.since_ms),
            (Rank::Cancelling as u32, console::RunState::Cancelling, Some(30))
        );
        let expected = [
            (SpanKind::Running, 1, Some(1), Some(30), None, "w".into()),
            (SpanKind::Cancelling, 1, Some(30), None, None, "w".into()),
        ];
        assert_eq!(bars(&row.spans), expected);
        assert_eq!(bars(&node.page(1).tasks[0].spans), expected);
    }

    #[test]
    fn a_task_cancelled_before_it_ran_or_in_that_moment_is_drawn_from_the_cancel_only() {
        let mut node = Node::new(flow("f", &[task("sent", json!({})), task("just", json!({}))], json!({})));
        node.start(1);
        node.ready(1, 0);
        node.assign(1, 0, "w");
        node.at = 30;
        node.run(1, 1, "w");
        cancelling(&mut node, 1, &[0, 1]);
        for task in node.page(1).tasks {
            assert_eq!(bars(&task.spans), [(SpanKind::Cancelling, 1, Some(30), None, None, "w".into())], "{}", task.id);
        }
    }

    #[test]
    fn what_ran_before_a_cancel_gives_way_to_newer_spans() {
        let count = MOST_OVERVIEW_SPANS - 1;
        let tasks: Vec<_> = (0..count).map(|n| task(&format!("t{n}"), json!({}))).collect();
        let mut node = Node::new(flow("f", &tasks, json!({"max_active_tasks": 100})));
        node.start(1);
        let all: Vec<_> = (0..u16::try_from(count).unwrap()).collect();
        for &task in &all {
            node.run(1, task, "w");
        }
        node.at = 30;
        cancelling(&mut node, 1, &all);
        let row = &node.overview().runs[0];
        let of = |kind| row.spans.iter().filter(|span| span.kind() == kind).count();
        assert_eq!((of(SpanKind::Cancelling), of(SpanKind::Running)), (count, 1));
    }

    /// `a`, then `b` after it, then `c` after `b`; `a` fails.
    fn failed_chain() -> Node {
        let after = |up: &str| json!({"after": [up]});
        let tasks = [task("a", json!({})), task("b", after("a")), task("c", after("b"))];
        let mut node = Node::new(flow("f", &tasks, json!({})));
        node.tell_causes();
        node.start(1);
        node.at = 10;
        node.run(1, 0, "w");
        node.at = 20;
        node.fail(1, 0, None, Some("ValueError: x"));
        for task in [1, 2] {
            node.fold(Fact::TaskSkipped { at: 20, run: 1, task, reason: SkipReason::UpstreamFailed });
        }
        node
    }

    #[test]
    fn a_failed_task_says_why() {
        let latest = console::FailedBy::Task.into();
        let failed = console::Failed { reason: "ValueError: x".into(), attempts: 1, latest };
        assert_eq!(failed_chain().why(1, 0), Some(Why::Failed(failed)));
    }

    #[test]
    fn a_task_whose_upstream_failed_names_it() {
        let node = failed_chain();
        for (task, up) in [(1, "a"), (2, "b")] {
            assert_eq!(
                node.why(1, task),
                Some(Why::UpstreamFailed(console::UpstreamFailed { tasks: vec![up.into()] }))
            );
        }
    }

    #[test]
    fn a_branch_that_was_not_taken_says_so() {
        let tasks = [task("a", json!({})), task("b", json!({"after": ["a"], "rule": "any_failed"}))];
        let mut node = Node::new(flow("f", &tasks, json!({})));
        node.start(1);
        node.run(1, 0, "w");
        node.succeed(1, 0);
        node.fold(Fact::TaskSkipped { at: 1, run: 1, task: 1, reason: SkipReason::NotTaken });
        assert_eq!(node.why(1, 1), Some(Why::NotTaken(console::NotTaken {})));
        assert_eq!(node.why(1, 0), None, "a success needs no explanation");
    }

    // The order of runs, and what is drawn of them.

    #[test]
    fn runs_that_need_a_person_sooner_come_first() {
        let limited = json!({"limits": [{"name": "nobody-made-it", "weight": 1}]});
        let mut node = Node::new(flow("f", &[task("a", json!({})), task("b", limited)], json!({"max_active_runs": 7})));
        node.start(1);
        node.run(1, 0, "w"); // running
        node.start(2);
        node.run(2, 0, "w");
        cancelling(&mut node, 2, &[0]); // cancelling
        node.start(3);
        node.ready(3, 0); // ready
        node.start(4);
        node.run(4, 0, "w");
        node.fail(4, 0, Some(50), None); // waits to retry
        node.start(5);
        node.run(5, 0, "w");
        node.ready(5, 1); // runs, but another task of it never fits
        node.start(6);
        node.run(6, 0, "gone"); // on an agent that is not connected
        node.start(7);
        node.at = 2;
        node.run(7, 0, "w"); // running, for less long
        node.queue(8, "f"); // queued
        node.knows(vec![agent("w", 100, None), agent("gone", 1, Some(2))], &[]);
        let overview = node.overview();
        let order: Vec<_> = overview.runs.iter().map(|row| (row.run, row.rank)).collect();
        assert_eq!(order, [(6, 0), (5, 1), (4, 2), (3, 3), (8, 4), (2, 5), (1, 6), (7, 6)]);
        assert_eq!(overview.runs[1].task, "b", "the row is about the task that ranks first");
    }

    #[test]
    fn a_retry_draws_two_attempts() {
        let mut node = Node::new(one(json!({})));
        node.start(1);
        node.at = 10;
        node.run(1, 0, "w");
        node.at = 20;
        node.fail(1, 0, Some(30), None);
        let failed = || (SpanKind::Failed, 1, Some(10), Some(20), None, "w".into());
        node.at = 30;
        node.ready(1, 0);
        let waits = (SpanKind::Waiting, 0, Some(30), None, None, String::new());
        assert_eq!(bars(&node.page(1).tasks[0].spans), [failed(), waits], "the failure stays while the task is ready");
        node.at = 31;
        node.assign(1, 0, "v");
        // This one is abandoned: it never ran, so nothing is drawn of it.
        node.fold(Fact::AssignmentAbandoned { at: 31, run: 1, task: 0 });
        node.assign(1, 0, "v");
        node.fold(Fact::TaskRunning { at: 31, run: 1, task: 0 });
        node.at = 40;
        node.succeed(1, 0);
        let expected = [failed(), (SpanKind::Succeeded, 3, Some(31), Some(40), None, "v".into())];
        let page = node.page(1);
        assert_eq!(bars(&page.tasks[0].spans), expected);
        assert_eq!(bars(&page.run.unwrap().spans), expected);
    }

    #[test]
    fn a_suspected_attempt_that_succeeds_after_all_is_drawn_once() {
        let mut node = Node::new(one(json!({})));
        node.start(1);
        node.run(1, 0, "w");
        node.at = 10;
        node.fold(Fact::AttemptSuspected { at: 10, run: 1, task: 0, retry_at: Some(10) });
        node.ready(1, 0);
        node.at = 12;
        node.succeed(1, 0);
        let expected = [(SpanKind::Succeeded, 1, Some(1), Some(12), None, "w".into())];
        assert_eq!(bars(&node.page(1).tasks[0].spans), expected);
    }

    #[test]
    fn a_cancelled_task_is_drawn_only_for_the_time_it_ran() {
        let tasks = ["ran", "failed", "sent", "idle"].map(|id| task(id, json!({})));
        let mut node = Node::new(flow("f", &tasks, json!({})));
        node.start(1);
        node.at = 10;
        node.run(1, 0, "w");
        node.run(1, 1, "w");
        node.ready(1, 2);
        node.assign(1, 2, "w");
        node.at = 20;
        node.fail(1, 1, Some(99), None);
        node.at = 30;
        cancelling(&mut node, 1, &[0, 2]);
        for task in 0..4 {
            node.fold(Fact::TaskCancelled { at: 30, run: 1, task });
        }
        let page = node.page(1);
        let spans: Vec<_> = page.tasks.iter().map(|task| bars(&task.spans)).collect();
        assert_eq!(spans[0], [(SpanKind::Cancelled, 1, Some(10), Some(30), None, "w".into())]);
        assert_eq!(spans[1], [(SpanKind::Failed, 1, Some(10), Some(20), None, "w".into())], "it had ended by itself");
        assert!(spans[2].is_empty() && spans[3].is_empty(), "{spans:?}");
    }

    // What a node remembers.

    #[test]
    fn a_run_that_ended_is_still_answered_with_its_tasks() {
        let mut node = failed_chain();
        node.at = 25;
        node.finish(1, RunEnd::Failed);
        assert!(node.state.run(1).is_none());
        let page = node.page(1);
        assert!(page.tasks_kept);
        let states: Vec<_> = page.tasks.iter().map(console::TaskRow::state).collect();
        assert_eq!(
            states,
            [console::TaskState::Failed, console::TaskState::UpstreamFailed, console::TaskState::UpstreamFailed]
        );
        assert_eq!((page.tasks[0].agent.as_str(), page.edges.len()), ("w", 2));
        assert_eq!((page.version.as_str(), page.trigger.as_str(), page.params_json.as_str()), ("1", "manual", "{}"));
        let row = page.run.unwrap();
        assert_eq!((row.state(), row.ended_ms, row.rank), (console::RunState::Failed, Some(25), Rank::Ended as u32));
        assert_eq!((row.task.as_str(), row.since_ms, row.tasks_done), ("a", Some(20), 3));
        assert!(matches!(row.remark.unwrap().why, Some(Why::Failed(_))));
        let overview = node.overview();
        assert!(overview.runs.is_empty());
        assert_eq!(overview.ended.iter().map(|row| row.run).collect::<Vec<_>>(), [1]);
        assert_eq!(flow_page(&node.source(), "f").unwrap().runs.unwrap().ended.len(), 1);
        assert!(run_page(&node.source(), 9, MOST_SPANS, "").is_none(), "a run that never was");
        let source = node.source();
        run_page(&source, 1, MOST_SPANS, "").unwrap();
        assert!(source.blocks.get().is_none(), "no task of it is ready, so nobody asks what holds ready tasks back");
    }

    #[test]
    fn the_201st_ended_run_pushes_out_the_first() {
        let mut node = Node::new(one(json!({})));
        for run in 1..=201 {
            node.at = run;
            node.start(run);
            node.run(run, 0, "w");
            node.succeed(run, 0);
            assert!(node.recent.attempts(run).is_some());
            node.finish(run, RunEnd::Succeeded);
            if run == 200 {
                assert!(node.page(1).tasks_kept);
            }
        }
        let gone = node.page(1);
        assert!(!gone.tasks_kept && gone.tasks.is_empty() && gone.edges.is_empty());
        let row = gone.run.unwrap();
        assert_eq!((row.run, row.state(), row.ended_ms), (1, console::RunState::Succeeded, Some(1)));
        assert!(node.recent.attempts(1).is_none(), "its attempts go with it");
        let ended = node.overview().ended;
        assert_eq!((ended.len(), ended[0].run, ended[199].run), (200, 201, 2), "the latest first");
    }

    #[test]
    fn a_node_that_starts_from_a_snapshot_goes_on_from_the_attempts_in_it() {
        let mut node = Node::new(flow("f", &[task("a", json!({})), task("b", json!({}))], json!({})));
        node.start(1);
        node.at = 10;
        node.run(1, 0, "w");
        node.run(1, 1, "w");
        node.at = 20;
        node.fail(1, 1, Some(20), None);
        node.ready(1, 1);
        node.recent = Recent::new(&node.state);
        assert_eq!(node.overview().head.unwrap().following_since_ms, 20);
        node.knows(vec![agent("v", 100, None), agent("w", 100, None)], &[]);
        node.at = 30;
        node.fail(1, 0, Some(30), None);
        node.run(1, 0, "v");
        let page = node.page(1);
        let failed = |to, agent: &str| (SpanKind::Failed, 1, Some(10), Some(to), None, agent.to_owned());
        let expected = [failed(30, "w"), (SpanKind::Running, 2, Some(30), None, None, "v".into())];
        assert_eq!(bars(&page.tasks[0].spans), expected);
        // The state no longer says where it failed.
        assert_eq!(bars(&page.tasks[1].spans)[0], failed(20, ""));
    }

    /// The same journal seen by a node that starts from a snapshot of the state as it is now.
    fn restart(node: &Node) -> Recent {
        Recent::new(&serde_json::from_slice(&serde_json::to_vec(&node.state).unwrap()).unwrap())
    }

    #[test]
    fn a_failure_before_a_cancellation_is_drawn_as_one_after_a_snapshot_too() {
        let mut node = Node::new(flow("f", &[task("a", json!({})), task("b", json!({}))], json!({})));
        node.start(1);
        node.at = 10;
        node.run(1, 0, "w");
        node.run(1, 1, "w"); // holds the run open
        node.at = 20;
        node.fail(1, 0, Some(99), None);
        node.at = 30;
        cancelling(&mut node, 1, &[1]);
        node.fold(Fact::TaskCancelled { at: 30, run: 1, task: 0 });
        let seen = node.page(1);
        assert_eq!(bars(&seen.tasks[0].spans), [(SpanKind::Failed, 1, Some(10), Some(20), None, "w".into())]);
        node.recent = restart(&node);
        let loaded = node.page(1);
        // The state no longer says when it failed, nor where: that is absent, and nothing else differs.
        assert_eq!(bars(&loaded.tasks[0].spans), [(SpanKind::Failed, 1, Some(10), None, None, String::new())]);
        let known = |mut page: console::RunPage| {
            page.head = None;
            page.tasks[0].agent.clear();
            for span in page.run.as_mut().unwrap().spans.iter_mut().chain(&mut page.tasks[0].spans) {
                if span.task == "a" {
                    (span.to_ms, span.agent) = (None, String::new());
                }
            }
            page
        };
        assert_eq!(known(seen), known(loaded));
    }

    #[test]
    fn after_a_snapshot_a_reason_is_shown_only_if_it_must_be_the_latest_failures() {
        let mut node = Node::new(one(json!({})));
        let reason = |node: &Node| match node.why(1, 0) {
            Some(Why::RetryWait(wait)) => wait.reason,
            other => panic!("{other:?}"),
        };
        node.start(1);
        node.run(1, 0, "w");
        node.fail(1, 0, Some(1), Some("ValueError: x"));
        node.recent = restart(&node);
        assert_eq!(reason(&node), "ValueError: x");
        node.run(1, 0, "w");
        node.fail(1, 0, Some(1), None);
        assert_eq!(reason(&node), "", "seen: the second failure gave none");
        node.recent = restart(&node);
        assert_eq!(reason(&node), "", "the state cannot say that it is the first one's");
    }

    #[test]
    fn after_a_snapshot_who_caused_a_failure_is_said_only_if_the_state_can_tell() {
        use console::FailedBy::{Lost, Platform, Task, Unknown};
        let started = || {
            let mut node = Node::new(one(json!({})));
            node.tell_causes();
            node.start(1);
            node
        };
        let user = |node: &mut Node| {
            node.run(1, 0, "w");
            node.fail(1, 0, Some(1), Some("ValueError: x"));
        };
        let silent_user = |node: &mut Node| {
            node.run(1, 0, "w");
            node.fail(1, 0, Some(1), None);
        };
        let lost = |node: &mut Node| {
            node.run(1, 0, "w");
            node.fold(Fact::AttemptSuspected { at: 1, run: 1, task: 0, retry_at: Some(1) });
        };
        let platform = |node: &mut Node| platform_failure(node, Some(1));
        let loaded = |failures: &[&dyn Fn(&mut Node)]| {
            let mut node = started();
            for failure in failures {
                failure(&mut node);
            }
            node.recent = restart(&node);
            latest_failure(&node)
        };
        assert_eq!(loaded(&[&user, &user]), Task);
        assert_eq!(loaded(&[&silent_user]), Unknown, "without a reason it may be from before the feature");
        assert_eq!(loaded(&[&silent_user, &user]), Task);
        assert_eq!(loaded(&[&user, &silent_user]), Task, "an earlier reason proves that the later failure came after");
        assert_eq!(loaded(&[&platform]), Platform);
        assert_eq!(loaded(&[&lost]), Lost);
        assert_eq!(loaded(&[&user, &lost]), Lost, "a suspected attempt is the latest one");
        assert_eq!(loaded(&[&user, &platform]), Unknown, "the state does not say which came last");
        assert_eq!(loaded(&[&lost, &user]), Unknown);
        let mut node = started();
        node.recent = restart(&node);
        user(&mut node);
        assert_eq!(latest_failure(&node), Task, "folded by a node whose state had the feature already");
    }

    #[test]
    fn without_failure_causes_only_a_suspected_attempt_says_who_caused_it() {
        use console::FailedBy::{Lost, Task, Unknown};
        let mut node = Node::new(one(json!({})));
        node.start(1);
        node.run(1, 0, "w");
        node.fail(1, 0, Some(1), None);
        assert_eq!(latest_failure(&node), Unknown);
        node.recent = restart(&node);
        assert_eq!(latest_failure(&node), Unknown, "nor can the state's counts tell");
        platform_failure(&mut node, Some(1));
        assert_eq!(latest_failure(&node), Unknown);
        node.run(1, 0, "w");
        node.fold(Fact::AttemptSuspected { at: 1, run: 1, task: 0, retry_at: Some(1) });
        assert_eq!(latest_failure(&node), Lost);
        node.recent = restart(&node);
        assert_eq!(latest_failure(&node), Lost);
        // Enabling the feature says nothing about what failed before it.
        node.run(1, 0, "w");
        node.fail(1, 0, Some(1), None);
        node.tell_causes();
        assert_eq!(latest_failure(&node), Unknown);
        node.run(1, 0, "w");
        node.fail(1, 0, Some(1), None);
        assert_eq!(latest_failure(&node), Task);
        let mut platform_only = Node::new(one(json!({})));
        platform_only.start(1);
        platform_failure(&mut platform_only, Some(1));
        platform_only.recent = restart(&platform_only);
        assert_eq!(latest_failure(&platform_only), Unknown);
        // Recorded as the task's own before the feature, and loaded by a node after it: it may be the platform's.
        let mut upgraded = Node::new(one(json!({})));
        upgraded.start(1);
        upgraded.run(1, 0, "w");
        upgraded.fail(1, 0, Some(1), None);
        upgraded.tell_causes();
        upgraded.recent = restart(&upgraded);
        assert_eq!(latest_failure(&upgraded), Unknown);
    }

    #[test]
    fn a_suspected_attempt_with_none_to_follow_failed_the_task_because_it_was_lost() {
        let mut node = Node::new(one(json!({})));
        node.start(1);
        node.run(1, 0, "w");
        node.fold(Fact::AttemptSuspected { at: 1, run: 1, task: 0, retry_at: None });
        assert!(matches!(node.why(1, 0), Some(Why::Failed(_))));
        assert_eq!(latest_failure(&node), console::FailedBy::Lost);
    }

    #[test]
    fn ended_runs_are_kept_up_to_20000_tasks_in_all() {
        let tasks = |count: usize| (0..count).map(|n| task(&format!("t{n}"), json!({}))).collect::<Vec<_>>();
        let mut node = Node::new(flow("f", &tasks(4000), json!({})));
        node.publish(flow("small", &tasks(1), json!({})));
        let end = |node: &mut Node, run: RunId, flow: &str, count: u16| {
            node.queue(run, flow);
            node.fold(Fact::RunStarted { at: 1, run });
            cancelling(node, run, &[]);
            for task in 0..count {
                node.fold(Fact::TaskCancelled { at: 1, run, task });
            }
            node.finish(run, RunEnd::Cancelled);
        };
        for run in 1..=5 {
            end(&mut node, run, "f", 4000);
        }
        let kept = |node: &Node| node.recent.kept().map(|(run, _)| run).collect::<Vec<_>>();
        assert_eq!(kept(&node), [5, 4, 3, 2, 1], "20,000 tasks");
        end(&mut node, 6, "small", 1);
        assert_eq!(kept(&node), [6, 5, 4, 3, 2]);
        let gone = node.page(1);
        assert!(!gone.tasks_kept && gone.tasks.is_empty());
        assert_eq!((gone.run.unwrap().state(), node.page(6).tasks.len()), (console::RunState::Cancelled, 1));
    }

    #[test]
    fn an_overviews_rows_are_shorter_than_a_pages() {
        let tasks = ["old", "recent", "fails", "gone"].map(|id| task(id, json!({})));
        let mut node = Node::new(flow("f", &tasks, json!({})));
        node.start(1);
        node.run(1, 0, "w");
        node.run(1, 1, "w");
        node.succeed(1, 0);
        node.at = 2;
        node.succeed(1, 1);
        node.at = 2 + 2 * 60 * 60 * 1000; // two hours after the second one ended
        node.run(1, 2, "w");
        // Cut before the character that the 200th byte is in the middle of.
        let reason = format!("a{}", "\u{e9}".repeat(300));
        node.fail(1, 2, Some(node.at), Some(&reason));
        let overview = node.overview();
        let page = flow_page(&node.source(), "f").unwrap().runs.unwrap();
        let shown = |row: &console::RunRow| match row.remark.clone().unwrap().why {
            Some(Why::RetryWait(wait)) => wait.reason,
            other => panic!("{other:?}"),
        };
        let drawn = |row: &console::RunRow| row.spans.iter().map(|span| span.task.clone()).collect::<Vec<_>>();
        assert_eq!(shown(&overview.runs[0]), format!("a{}\u{2026}", "\u{e9}".repeat(99)));
        assert_eq!(drawn(&overview.runs[0]), ["recent", "fails", "fails"]);
        assert_eq!(shown(&page.runs[0]), reason);
        assert_eq!(drawn(&page.runs[0]), ["old", "recent", "fails", "fails"]);
        // The same for a run that ended.
        node.run(1, 2, "w");
        node.fail(1, 2, None, Some(&reason));
        node.fold(Fact::TaskSkipped { at: node.at, run: 1, task: 3, reason: SkipReason::NotTaken });
        node.finish(1, RunEnd::Failed);
        let row = &node.overview().ended[0];
        let Some(Why::Failed(failed)) = row.remark.clone().unwrap().why else { panic!("{row:?}") };
        assert_eq!((failed.reason.len(), row.spans.len()), (199 + 3, 3));
    }

    #[test]
    fn times_are_absent_without_the_feature() {
        let tasks = ["a", "b", "c"].map(|id| task(id, json!({})));
        let mut node = Node::plain(flow("f", &tasks, json!({})));
        node.start(1);
        node.at = 10;
        node.run(1, 0, "w");
        node.run(1, 1, "w");
        node.succeed(1, 1);
        node.run(1, 2, "w");
        node.fail(1, 2, Some(50), None);
        let page = node.page(1);
        assert!(page.head.as_ref().unwrap().features.is_empty());
        assert_eq!(page.tasks.iter().map(|task| task.since_ms).collect::<Vec<_>>(), [None; 3]);
        assert_eq!(bars(&page.tasks[0].spans), [(SpanKind::Running, 1, None, None, None, "w".into())]);
        assert_eq!(bars(&page.tasks[1].spans), [(SpanKind::Succeeded, 1, None, None, None, "w".into())]);
        let failed = (SpanKind::Failed, 1, None, None, None, "w".into());
        assert_eq!(bars(&page.tasks[2].spans), [failed, (SpanKind::Waiting, 0, None, None, Some(50), String::new())]);
        let node = Node::new(one(json!({})));
        assert_eq!(node.overview().head.unwrap().features, ["attempt-times"]);
    }

    // What the leader says of its agents.

    #[test]
    fn without_the_leader_only_what_agents_hold_is_known() {
        let mut node = Node::new(one(json!({})));
        node.start(1);
        node.run(1, 0, "w");
        node.agents = None;
        let overview = node.overview();
        assert!(!overview.head.unwrap().agents_known);
        let unknown = console::AgentRow { name: "w".into(), held: 1, ..Default::default() };
        assert_eq!(overview.pools[0].agents, [unknown]);
        assert_eq!((overview.runs[0].rank, overview.runs[0].remark.as_ref()), (Rank::Running as u32, None));
    }

    #[test]
    fn the_run_of_a_silent_agent_is_first_among_600() {
        let mut node = Node::new(one(json!({})));
        for run in 1..=600 {
            node.at = run;
            node.start(run);
            node.run(run, 0, if run == 600 { "silent" } else { "w" });
        }
        node.knows(vec![agent("w", 1000, None), agent("silent", 1, None)], &[]);
        let last = |node: &Node| node.overview().runs.iter().position(|row| row.run == 600);
        assert_eq!(last(&node), None, "it runs for the shortest time");
        node.knows(vec![agent("w", 1000, None), agent("silent", 1, Some(600))], &[(600, 0, 700)]);
        assert_eq!(last(&node), Some(0));
        assert_eq!(node.overview().runs_left_out, 100);
    }

    #[test]
    fn an_agent_the_leader_does_not_know_is_listed_with_what_it_holds() {
        let mut node = Node::new(one(json!({})));
        node.start(1);
        node.run(1, 0, "lost");
        node.knows(vec![agent("w", 5, None)], &[(1, 0, 80)]);
        let overview = node.overview();
        let lost = &overview.pools[0].agents[0];
        assert_eq!((lost.name.as_str(), lost.known, lost.connected, lost.since_ms), ("lost", false, false, None));
        assert_eq!((lost.held, lost.presumed_gone_ms), (1, Some(80)));
        assert_eq!(overview.runs[0].rank, Rank::AgentSilent as u32, "an agent the leader lacks is not connected");
    }

    /// Lost with the last leader: the next one has never seen the agent, and waits for it for a lease from its takeover.
    #[test]
    fn after_a_takeover_a_task_on_an_agent_that_did_not_come_back_is_silent_on_every_node() {
        use crate::hub::{Answer, Leads, Read};

        let node = || {
            let tasks = [task("a", json!({"lease_ms": 100_000})), task("b", json!({}))];
            let mut node = Node::new(flow("f", &tasks, json!({})));
            node.at = 5;
            node.start(1);
            node.run(1, 0, "lost");
            node.run(1, 1, "w");
            node.start(2);
            node.run(2, 0, "lost");
            node.at = 8;
            cancelling(&mut node, 2, &[0]);
            node
        };
        let (taken, follower) = (node(), node());
        let mut leader = Leader::take_over(taken.state, 2, 1, 1000);
        let up = Input::AgentUp {
            agent: "w".into(),
            pool: "p".into(),
            capacity: 5,
            build: Default::default(),
            attempts: vec![],
        };
        leader.decide(up, 1001);
        let gone = 1000 + 100_000 + ostro_core::leader::LEASE_MARGIN_MS;
        let agents = Some(std::sync::Arc::new(agents(&leader)));
        let paths = [
            ((leader.state(), taken.seq), &taken.recent, Some(&leader), Leads { epoch: Some(2), agents: None }),
            ((&follower.state, follower.seq), &follower.recent, None, Leads { epoch: Some(2), agents }),
        ];
        let answers = paths.map(|(state, recent, leader, leads)| {
            let mut built = standby::Built::default();
            let mut ask = |read: fn(Leads, crate::hub::Reply) -> Read| {
                let reply = tokio::sync::oneshot::channel().0;
                standby::answer(read(leads.clone(), reply), state, recent, leader, &mut built).1.unwrap()
            };
            let Answer::Overview(overview) = ask(|leads, reply| Read::Overview { leads, reply }) else { panic!() };
            let Answer::Flow(Some(flow)) = ask(|leads, reply| Read::Flow { flow: "f".into(), leads, reply }) else {
                panic!()
            };
            let Answer::RunPage(Some(page)) =
                ask(|leads, reply| Read::RunPage { run: 1, specs_of: String::new(), leads, reply })
            else {
                panic!()
            };

            let silent = console::AgentSilent { agent: "lost".into(), since_ms: None, presumed_gone_ms: Some(gone) };
            let bar = (SpanKind::AgentSilent, 1, Some(5), None, Some(gone), "lost".to_owned());
            let runs = [&overview.runs[0], &flow.runs.as_ref().unwrap().runs[0], page.run.as_ref().unwrap()];
            for row in runs {
                assert_eq!((row.rank, row.task.as_str()), (Rank::AgentSilent as u32, "a"));
                assert_eq!(row.remark.as_ref().unwrap().why, Some(Why::AgentSilent(silent.clone())));
                assert_eq!(bars(&row.spans).iter().filter(|other| **other == bar).count(), 1, "{:?}", row.spans);
            }
            assert_eq!(page.tasks[0].remark.as_ref().unwrap().why, Some(Why::AgentSilent(silent)));
            assert_eq!(bars(&page.tasks[0].spans), [bar]);
            assert_eq!(page.tasks[1].remark, None, "its agent came back");
            let row =
                console::AgentRow { name: "lost".into(), held: 2, presumed_gone_ms: Some(gone), ..Default::default() };
            let cancelled = [
                (SpanKind::Running, 1, Some(5), Some(8), None, "lost".to_owned()),
                (SpanKind::Cancelling, 1, Some(8), None, None, "lost".to_owned()),
            ];
            assert_eq!(bars(&overview.runs[1].spans), cancelled);
            assert_eq!(overview.pools[0].agents[0], row);
            (overview.runs.clone(), overview.pools.clone(), flow.runs, page.tasks)
        });
        assert_eq!(answers[0], answers[1]);
    }

    #[test]
    fn a_leader_gives_deadlines_only_of_attempts_whose_agent_is_not_connected() {
        let tasks = ["a", "b"].map(|id| task(id, json!({})));
        let mut leader = Leader::take_over(State::default(), 7, 1, 0);
        let up = |agent: &str| Input::AgentUp {
            agent: agent.into(),
            pool: "p".into(),
            capacity: 1,
            build: Default::default(),
            attempts: vec![],
        };
        leader.decide(Input::PutFlow(flow("f", &tasks, json!({}))), 1);
        leader.decide(up("v"), 1);
        leader.decide(up("w"), 1);
        let trigger =
            Input::Trigger { flow: "f".into(), key: "k".into(), params: json!({}), existing: None, partition: None };
        leader.decide(trigger, 2);
        let on = |leader: &Leader, agent: &str| *leader.state().held_by()[agent].first().unwrap();
        let (run, silent) = on(&leader, "w");
        leader.decide(Input::AgentCut { agent: "w".into() }, 5);
        let told = agents(&leader);
        assert_eq!(told.epoch, 7);
        let of: Vec<_> = told.agents.iter().map(|a| (a.name.as_str(), a.connected, a.since_ms)).collect();
        assert_eq!(of, [("v", true, 1), ("w", false, 5)]);
        let at_ms = leader.deadlines()[&(run, silent)];
        assert_eq!(told.deadlines, [proto::Deadline { run, task: silent.into(), at_ms }]);
        // Cancelled and stopped: the leader's own list names the task until the time comes.
        leader.decide(Input::Cancel { run }, 6);
        let token = leader.state().task(run, silent).unwrap().token.unwrap();
        let outcome = ostro_core::leader::Outcome::Success { outputs: vec![] };
        leader.decide(Input::Result { agent: "w".into(), token, outcome }, 7);
        assert!(leader.deadlines().contains_key(&(run, silent)));
        assert!(agents(&leader).deadlines.is_empty());
    }

    // Lists and flows.

    #[test]
    fn lists_are_capped_and_say_what_was_left_out() {
        let tasks: Vec<_> =
            (0..60).map(|n| task(&format!("t{n}"), json!({"limits": [{"name": "x", "weight": 1}]}))).collect();
        let mut node = Node::new(flow("f", &tasks, json!({"max_active_tasks": 60})));
        node.limit("x", 100);
        node.start(1);
        for position in 0..60 {
            node.at += 1;
            node.run(1, position, "w");
        }
        for run in 2..=MOST_RUNS as RunId + 3 {
            node.queue(run, "f");
        }
        for number in 0..MOST_FLOWS {
            node.publish(flow(&format!("g{number}"), &[], json!({})));
        }
        let overview = node.overview();
        assert_eq!((overview.runs.len(), overview.runs_left_out), (MOST_RUNS, 3));
        assert_eq!((overview.flows.len(), overview.flows_left_out), (MOST_FLOWS, 1));
        let limit = &overview.limits[0];
        assert_eq!((limit.holders.len(), limit.holders_left_out, limit.held), (MOST_HOLDERS, 10, 60));
        let page = flow_page(&node.source(), "f").unwrap();
        let (row, runs) = (page.flow.unwrap(), page.runs.unwrap().runs);
        assert_eq!((runs.len(), row.running, row.queued), (MOST_RUNS, 1, MOST_RUNS as u32 + 2));
        // Of a run's bars, the latest.
        node.at += 1;
        node.fold(Fact::RunCancelling { at: node.at, run: 2 });
        node.finish(2, RunEnd::Cancelled);
        let spans = node.page(1).run.unwrap().spans;
        assert_eq!(spans.len(), 60);
        let (view, row) = (node.source(), node.state.run(1).unwrap());
        let latest: Vec<_> = View::new(&view).spans(1, row, MOST_OVERVIEW_SPANS).iter().map(Drawn::span).collect();
        assert_eq!(latest, spans[60 - MOST_OVERVIEW_SPANS..]);
    }

    #[test]
    fn a_task_that_fails_for_ever_keeps_its_latest_attempts() {
        let mut node = Node::new(one(json!({"retry": {"max_attempts": 1000, "delay_ms": 0, "backoff": 1.0,
                                                      "max_delay_ms": 0}})));
        node.start(1);
        for _ in 0..300 {
            node.at += 1;
            node.run(1, 0, "w");
            node.fail(1, 0, Some(node.at), None);
        }
        assert_eq!(node.recent.attempts(1).unwrap().earlier.len(), MOST_SPANS);
        let spans = &node.page(1).tasks[0].spans;
        // The wait for the next one is a span too.
        let attempts: Vec<_> = spans.iter().map(|span| span.attempt).collect();
        assert_eq!(attempts, (102..=300).chain([0]).collect::<Vec<_>>());
        assert_eq!(node.overview().runs[0].spans.len(), MOST_OVERVIEW_SPANS);
    }

    #[test]
    fn a_flow_says_when_it_is_due_next() {
        let every = json!({"schedule": {"kind": "every", "ms": 60_000, "anchor": 0, "interval": false}});
        let mut node = Node::new(flow("f", &[], every));
        let row = |node: &Node| node.overview().flows[0].clone();
        assert_eq!(row(&node).next_due_ms, Some(60_000));
        assert_eq!(row(&node).schedule.unwrap().kind, Some(schedule::Kind::EveryMs(60_000)));
        node.fold(Fact::Fired { at: 60_000, flow: "f".into(), due: 60_000 });
        assert_eq!(row(&node).next_due_ms, Some(120_000));
        assert!(!row(&node).paused);
        node.fold(Fact::SchedulePaused { at: 60_000, flow: "f".into(), paused: true });
        assert_eq!((row(&node).next_due_ms, row(&node).active, row(&node).paused), (None, true, true));
        assert!(row(&node).schedule.is_some());
        let page = flow_page(&node.source(), "f").unwrap();
        assert_eq!((page.paused, page.flow), (true, Some(row(&node))));
        node.fold(Fact::SchedulePaused { at: 150_000, flow: "f".into(), paused: false });
        assert_eq!((row(&node).next_due_ms, row(&node).paused), (Some(180_000), false));
        assert!(!flow_page(&node.source(), "f").unwrap().paused);
        node.fold(Fact::FlowDeactivated { at: 150_000, flow: "f".into() });
        assert_eq!((row(&node).next_due_ms, row(&node).active), (None, false));
        node.at = 150_000;
        let day = |n: i64| json!({"at": n * 86_400_000, "logical": n, "interval_start": 0, "interval_end": 0});
        node.publish(flow("dates", &[], json!({"schedule": {"kind": "dates", "runs": [day(0), day(1), day(2)]}})));
        node.publish(flow(
            "cron",
            &[],
            json!({"schedule": {"kind": "cron", "expression": "5 0 * * *", "tz": "UTC",
                                                            "interval": false}}),
        ));
        let flows = node.overview().flows;
        let cron = console::Cron { expression: "5 0 * * *".into(), tz: "UTC".into() };
        assert_eq!(
            (flows[0].schedule.clone().unwrap().kind, flows[0].next_due_ms),
            (Some(schedule::Kind::Cron(cron)), Some(300_000))
        );
        assert_eq!(
            (flows[1].schedule.clone().unwrap().kind, flows[1].next_due_ms),
            (Some(schedule::Kind::Dates(2)), Some(86_400_000))
        );
    }

    #[test]
    fn a_flows_page_gives_its_tasks_edges_and_parameters() {
        let rows = json!({"name": "rows", "from": {"output": {"task": "a", "name": "return"}}});
        let inputs = [rows, input("day", json!({"param": "day"})), input("n", json!({"constant": {"x": [1, "a\0b"]}}))];
        let outputs = json!([{"name": "table", "type": {"kind": "ref"}, "inline": false},
                             {"name": "return", "type": {}, "inline": true}]);
        let b = json!({"inputs": inputs, "outputs": outputs, "after": ["c"], "rule": "all_done", "timeout_ms": 5000,
                       "limits": [{"name": "x", "weight": 2}]});
        // As the compiler describes `day: date`, `tags: list[str] = ["x"]` and `note: str | None = None`.
        let params = json!({
            "day": {"type": {"kind": "date"}},
            "tags": {"type": {"kind": "list", "item": {"kind": "str"}}, "default": ["x"]},
            "note": {"type": {"kind": "optional", "of": {"kind": "str"}}, "default": null},
            "declares-nothing": {"default": 1},
        });
        let tasks = [task("a", json!({})), task("b", b), task("c", json!({"kind": "container"}))];
        let node = Node::new(flow("f", &tasks, json!({"params": params})));
        let page = flow_page(&node.source(), "f").unwrap();
        let edge = |from: &str, order_only| console::Edge { from: from.into(), to: "b".into(), order_only };
        assert_eq!(page.edges, [edge("a", false), edge("c", true)]);
        use input_spec::From;
        let from = |name: &str, from| console::InputSpec { name: name.into(), from: Some(from) };
        let spec = console::TaskSpec {
            id: "b".into(),
            kind: "python".into(),
            entrypoint: "m:b".into(),
            attempts: 3,
            limits: vec![console::LimitUse { name: "x".into(), weight: 2 }],
            timeout_ms: Some(5000),
            rule: "all_done".into(),
            inputs: vec![
                from("rows", From::Output(console::OutputOf { task: "a".into(), name: "return".into() })),
                from("day", From::Param("day".into())),
                from("n", From::ConstantJson(r#"{"x":[1,"a\u0000b"]}"#.into())),
            ],
            outputs: vec![
                console::OutputSpec { name: "table".into(), type_json: r#"{"kind":"ref"}"#.into(), inline: false },
                console::OutputSpec { name: "return".into(), type_json: "{}".into(), inline: true },
            ],
            code_hash: "h".into(),
        };
        assert_eq!(page.tasks[1], spec);
        assert_eq!((page.tasks[2].kind.as_str(), page.tasks[2].code_hash.as_str()), ("container", ""));
        let param = |name: &str, type_json: &str, default: Option<&str>| console::Param {
            name: name.into(),
            type_json: type_json.into(),
            default_json: default.map(Into::into),
        };
        let expected = [
            param("day", r#"{"kind":"date"}"#, None),
            param("note", r#"{"kind":"optional","of":{"kind":"str"}}"#, Some("null")),
            param("tags", r#"{"item":{"kind":"str"},"kind":"list"}"#, Some(r#"["x"]"#)),
        ];
        assert_eq!(page.params, expected);
        assert_eq!(serde_json::from_str::<Json>(&page.params_json).unwrap(), params);
        assert_eq!((page.versions, page.max_active_tasks), (vec!["1".to_owned()], 16));
        assert!(flow_page(&node.source(), "never-published").is_none());
    }

    /// Two versions of a flow, and a run of the first that goes on, or ended, when the second is current.
    pub fn two_versions() -> Node {
        let version = |number: &str, param: &str, constant: i64| {
            let reads = [input("x", json!({"param": param})), input("n", json!({"constant": constant}))];
            let params = json!({param: {"type": {"kind": "int"}, "default": constant}});
            let tasks = [task("a", json!({"inputs": reads})), task(&format!("only_in_{number}"), json!({}))];
            flow("f", &tasks, json!({"version": number, "params": params}))
        };
        let mut node = Node::new(version("1", "old", 1));
        node.start(1);
        node.publish(version("2", "new", 2));
        node
    }

    #[test]
    fn a_runs_page_has_the_tasks_and_parameters_of_its_own_version() {
        let mut node = two_versions();
        let current = flow_page(&node.source(), "f").unwrap();
        assert_eq!((current.tasks[1].id.as_str(), current.params[0].name.as_str()), ("only_in_2", "new"));
        let check = |node: &Node| {
            let page = node.page(1);
            assert!(page.tasks_kept);
            assert!(page.specs.iter().map(|spec| &spec.id).eq(page.tasks.iter().map(|task| &task.id)));
            assert_eq!(page.specs[1].id, "only_in_1");
            let constant = input_spec::From::ConstantJson("1".into());
            assert_eq!(page.specs[0].inputs[1].from, Some(constant));
            let param = console::Param {
                name: "old".into(),
                type_json: r#"{"kind":"int"}"#.into(),
                default_json: Some("1".into()),
            };
            assert_eq!(page.params, [param]);
            // To a reader who has them they are not sent again, and the rest is the same.
            let told = |specs_of: &str| run_page(&node.source(), 1, MOST_SPANS, specs_of).unwrap();
            assert_eq!(told("2"), page, "those of another version are not the run's");
            let known = told("1");
            assert_eq!((known.version.as_str(), known.specs.len(), known.params.len()), ("1", 0, 0));
            assert_eq!(console::RunPage { specs: page.specs.clone(), params: page.params.clone(), ..known }, page);
        };
        check(&node);
        for position in [0, 1] {
            node.run(1, position, "w");
            node.succeed(1, position);
        }
        node.finish(1, RunEnd::Succeeded);
        check(&node);
        // Cancelled before it started, it has no tasks, but what they would have been given is known.
        node.queue(2, "f");
        node.fold(Fact::RunCancelling { at: node.at, run: 2 });
        node.finish(2, RunEnd::Cancelled);
        assert_eq!((node.page(2).tasks.len(), node.page(2).specs.len()), (0, 2));
        // Of a run whose tasks the node let go, nothing.
        for run in 3..=203 {
            node.queue(run, "f");
            node.fold(Fact::RunCancelling { at: node.at, run });
            node.finish(run, RunEnd::Cancelled);
        }
        let page = node.page(1);
        assert_eq!((page.tasks_kept, page.specs.len(), page.params.len()), (false, 0, 0));
    }

    // One task's data.

    #[test]
    fn a_task_that_has_not_succeeded_has_inputs_and_no_outputs() {
        let reads = json!([
            output_of("rows", "a", "rows"),
            output_of("n", "a", "n"),
            input("day", json!({"param": "day"})),
            input("c", json!({"constant": "a\0b"}))
        ]);
        let b = json!({"inputs": reads});
        let tasks = [
            task(
                "a",
                json!({"outputs": [{"name": "rows", "type": {}, "inline": false},
                                                  {"name": "n", "type": {}, "inline": true}]}),
            ),
            task("b", b.clone()),
            task("c", b),
        ];
        let mut node = Node::new(flow("f", &tasks, json!({})));
        let run = |run, params| Fact::RunCreated {
            at: 1,
            run,
            flow: "f".into(),
            version: "1".into(),
            key: format!("k{run}"),
            partition: None,
            generation: 1,
            params,
            trigger: Trigger::Manual,
        };
        node.fold(run(1, json!({"day": "d", "of no task": 1})));
        let before = [("rows", None), ("n", None), ("day", Some(r#""d""#)), ("c", Some(r#""a\u0000b""#))];
        let after = [("rows", Some("s3://b/rows")), ("n", Some("[0.1,null]")), before[2], before[3]];
        let check = |node: &Node, task: &str, what: &str, inputs: &[(&str, Option<&str>)]| {
            let data = held(node, 1, task);
            assert_eq!(values(&data.inputs), inputs, "{what}");
            assert_eq!((data.outputs_recorded, data.outputs.len()), (false, 0), "{what}");
            assert_eq!((data.from_history, data.left_out), (false, 0), "{what}");
        };
        check(&node, "b", "queued", &before);
        node.fold(Fact::RunStarted { at: 1, run: 1 });
        check(&node, "b", "pending", &before);
        node.run(1, 0, "w");
        check(&node, "a", "running", &[]);
        check(&node, "b", "pending while the other runs", &before);
        node.returned(1, 0, vec![stored("rows"), inline("n", json!([0.1, null]))]);
        check(&node, "b", "pending", &after);
        node.run(1, 1, "w");
        check(&node, "b", "running", &after);
        node.fail(1, 1, Some(5), None);
        check(&node, "b", "waiting to retry", &after);
        node.run(1, 1, "w");
        node.fail(1, 1, None, None);
        check(&node, "b", "failed", &after);
        node.fold(Fact::TaskSkipped { at: node.at, run: 1, task: 2, reason: SkipReason::UpstreamFailed });
        check(&node, "c", "skipped", &after);

        let data = held(&node, 1, "a");
        assert!(data.outputs_recorded);
        assert_eq!(values(&data.outputs), after[..2]);
        let Some(datum::Value::Stored(stored)) = &data.outputs[0].value else { panic!("{data:?}") };
        let expected = console::Stored {
            uri: "s3://b/rows".into(),
            version_id: "v1".into(),
            checksum: "sha256:00".into(),
            size: 1 << 40,
            schema_json: r#"{"rows":"a\u0000b"}"#.into(),
        };
        assert_eq!(*stored, expected);
        assert!(matches!(node.data(1, "d"), Held::NoTask));
        assert!(matches!(node.data(2, "a"), Held::Unknown));
        // Of a run that ended the node has no outputs left, so it must not say that there were none.
        node.at = 9;
        node.finish(1, RunEnd::Failed);
        assert!(matches!(node.data(1, "a"), Held::Ended(9)));
    }

    #[test]
    fn a_task_that_returned_nothing_has_its_outputs_recorded() {
        let mut node = Node::new(one(json!({"outputs": []})));
        node.start(1);
        node.run(1, 0, "w");
        node.succeed(1, 0);
        let data = held(&node, 1, "a");
        assert_eq!((data.outputs_recorded, data.outputs.len()), (true, 0));
    }

    #[test]
    fn a_late_success_has_its_outputs_recorded() {
        let mut node = Node::new(one(json!({})));
        node.start(1);
        node.run(1, 0, "w");
        node.fold(Fact::AttemptSuspected { at: node.at, run: 1, task: 0, retry_at: Some(node.at) });
        assert!(!held(&node, 1, "a").outputs_recorded);
        node.returned(1, 0, vec![inline("return", json!("late"))]);
        let data = held(&node, 1, "a");
        assert!(data.outputs_recorded);
        assert_eq!(values(&data.outputs), [("return", Some(r#""late""#))]);
    }

    /// What the console shows against what the leader sends, of a task that runs although one it reads from failed.
    /// Where the console has no value, the agent is sent null: also for a parameter that the run does not have, as one
    /// that was created before the leader recorded defaults with the run, for which no default is made up.
    #[test]
    fn the_inputs_shown_are_those_the_agent_is_sent() {
        use ostro_core::leader::{Effect, Outcome};
        let reads = json!([
            output_of("made", "a", "return"),
            output_of("missing", "b", "return"),
            input("given", json!({"param": "given"})),
            input("default", json!({"param": "default"})),
            input("undeclared", json!({"param": "undeclared"})),
            input("c", json!({"constant": [1]}))
        ]);
        let once = json!({"retry": {"max_attempts": 1, "delay_ms": 0, "backoff": 1.0, "max_delay_ms": 0}});
        let tasks = [task("a", json!({})), task("b", once), task("c", json!({"inputs": reads, "rule": "all_done"}))];
        let params = json!({"given": {"type": {}, "default": 1}, "default": {"type": {}, "default": 2}});
        let mut leader = Leader::take_over(State::default(), 7, 1, 0);
        leader.decide(Input::PutFlow(flow("f", &tasks, json!({"params": params}))), 1);
        let up = Input::AgentUp {
            agent: "w".into(),
            pool: "p".into(),
            capacity: 5,
            build: Default::default(),
            attempts: vec![],
        };
        leader.decide(up, 1);
        let params = json!({"given": null});
        let trigger = Input::Trigger { flow: "f".into(), key: "k".into(), params, existing: None, partition: None };
        let mut out = leader.decide(trigger, 2);
        let failure = Outcome::Failure { retry: false, infra: false, reason: String::new() };
        let success = Outcome::Success { outputs: vec![inline("return", json!("x"))] };
        for (position, outcome) in [(0, success), (1, failure)] {
            let run = *leader.state().runs().keys().next().unwrap();
            let token = leader.state().task(run, position).unwrap().token.unwrap();
            leader.decide(Input::Accepted { agent: "w".into(), token }, 3);
            out = leader.decide(Input::Result { agent: "w".into(), token, outcome }, 3);
        }
        let sent = out.effects.iter().find_map(|effect| match effect {
            Effect::Assign { work, token, .. } => Some((token.run, work)),
            _ => None,
        });
        let (run, work) = sent.unwrap();
        assert_eq!(work.task, "c");
        let recent = Recent::new(leader.state());
        let Held::Data(shown) = task_data(leader.state(), &recent, run, "c") else { panic!() };
        let expected = [
            ("made", Some(r#""x""#)),
            ("missing", None),
            ("given", Some("null")),
            ("default", Some("2")),
            ("undeclared", None),
            ("c", Some("[1]")),
        ];
        assert_eq!(values(&shown.inputs), expected);
        assert_eq!(shown.left_out, 0, "a value that does not exist is not one that was left out");
        let sent = work.inputs.iter().map(|data| {
            let Value::Inline(json) = &data.value else { panic!("{data:?}") };
            (data.name.clone(), json.to_string())
        });
        let shown = expected.map(|(name, value)| (name.to_owned(), value.unwrap_or("null").to_owned()));
        assert_eq!(sent.collect::<Vec<_>>(), shown);
    }

    #[test]
    fn a_tasks_values_stay_under_their_bytes_and_those_left_out_are_counted() {
        let outputs = |many: usize| {
            (0..many).map(|n| json!({"name": format!("o{n}"), "type": {}, "inline": true})).collect::<Vec<_>>()
        };
        let large = |n: usize| json!(format!("{n:x<4000}"));
        let reads: Vec<_> = (0..200).map(|n| output_of(&format!("i{n}"), "a", &format!("o{n}"))).collect();
        let reads = [reads, vec![input("last", json!({"constant": 1})), output_of("none", "c", "return")]].concat();
        let tasks = [
            task("a", json!({"outputs": outputs(200)})),
            task("b", json!({"inputs": reads, "outputs": outputs(400), "after": ["c"], "rule": "all_done"})),
            task("c", json!({})),
        ];
        let mut node = Node::new(flow("f", &tasks, json!({})));
        node.start(1);
        let made = |many: usize| (0..many).map(|n| inline(&format!("o{n}"), large(n))).collect::<Vec<_>>();
        node.run(1, 0, "w");
        node.returned(1, 0, made(200));
        node.run(1, 1, "w");
        let data = held(&node, 1, "b");
        assert_eq!((data.left_out, data.inputs.len()), (0, 202), "800 kB fit");
        node.returned(1, 1, made(400));

        let data = held(&node, 1, "b");
        assert_eq!((data.outputs.len(), data.inputs.len()), (400, 202), "every name is there");
        assert!(data.outputs.iter().all(|output| output.value.is_some()), "a task's outputs come first");
        let there = data.inputs.iter().take_while(|input| input.value.is_some()).count();
        assert!(there > 0 && there < 200, "{there}");
        assert!(data.inputs[there..].iter().all(|input| input.value.is_none()));
        assert_eq!(data.left_out as usize, 200 - there + 1, "without the one that has no value");
        let marked = |data: &[console::Datum]| data.iter().map(|datum| datum.left_out).collect::<Vec<_>>();
        assert!(marked(&data.outputs).iter().all(|left_out| !left_out));
        assert_eq!(marked(&data.inputs), (0..202).map(|n| n >= there && n != 201).collect::<Vec<_>>());
        let all = data.inputs.iter().chain(&data.outputs).filter_map(|datum| datum.value.as_ref());
        let bytes: usize = all.map(datum::Value::encoded_len).sum();
        assert!(bytes <= MOST_VALUE_BYTES && bytes > MOST_VALUE_BYTES - 4100, "{bytes}");
        assert!(data.encoded_len() < MOST_VALUE_BYTES + 20_000, "{}", data.encoded_len());
    }

    #[test]
    fn values_that_take_all_the_room_fit_and_one_byte_more_does_not() {
        // The tag of the value, its length in three bytes, and the quotes.
        let text = MOST_VALUE_BYTES - 1 - 3 - 2;
        for (more, left_out) in [(0, [false, true]), (1, [true, true])] {
            let mut node = Node::new(one(json!({})));
            node.start(1);
            node.run(1, 0, "w");
            node.returned(1, 0, vec![inline("large", json!("x".repeat(text + more))), inline("small", json!(1))]);
            let data = held(&node, 1, "a");
            let bytes = |datum: &console::Datum| datum.value.as_ref().map(datum::Value::encoded_len);
            let expected = [(more == 0).then_some(MOST_VALUE_BYTES), None];
            assert_eq!([bytes(&data.outputs[0]), bytes(&data.outputs[1])], expected);
            assert_eq!([data.outputs[0].left_out, data.outputs[1].left_out], left_out);
            assert_eq!(data.left_out, 1 + more as u32);
        }
    }

    /// What the measurement fills a state with.
    struct Case {
        what: &'static str,
        /// Ready tasks in each unfinished run; with 20, nothing else happened in it.
        ready: u16,
        /// Failures before a success, so that every listed row has more spans than it may carry.
        retried: bool,
        /// Task and agent names of 250 bytes, reasons of 1,000. An agent's name may have no more, a reason neither. A
        /// task's id has no limit of its own; 250 bytes is what other names may have.
        longest: bool,
    }

    /// 5,000 unfinished runs of 20 tasks and 200 that ended, at times and with ids as real ones are.
    fn filled(case: &Case) -> (Node, RunId) {
        const FIRST: RunId = 7 << 32; // as a leader of epoch 7 counts them
        let long = |name: String, most: usize| if case.longest { format!("{name:x<most$}") } else { name };
        let limits = json!({"limits": [{"name": "warehouse-connections", "weight": 1}]});
        let ids = (0..20).map(|n| long(format!("load_the_table_number_{n:02}"), 250));
        let tasks: Vec<_> = ids.map(|id| task(&id, limits.clone())).collect();
        let cron = json!({"schedule": {"kind": "cron", "expression": "5 3 * * *", "tz": "Europe/Moscow",
                                       "interval": false}, "max_active_tasks": 20});
        let mut node = Node::new(flow("f", &tasks, cron.clone()));
        node.at = 1_766_500_000_000;
        for number in 0..500 {
            node.publish(flow(&format!("a_flow_with_a_usual_name_{number:03}"), &tasks, cron.clone()));
        }
        node.limit("warehouse-connections", 1_000_000);
        let agents: Vec<_> = (0..50).map(|n| long(format!("agent-{n:02}.workers.internal"), 250)).collect();
        let reason = long("a reason of usual length ".repeat(4), 1000);
        let succeed = |node: &mut Node, run: RunId, task: u16, on: &str| {
            if case.retried {
                node.run(run, task, on);
                node.fail(run, task, Some(node.at), Some(&reason));
            }
            node.run(run, task, on);
            node.succeed(run, task);
        };
        for run in FIRST..FIRST + 5000 {
            node.at += 1;
            node.start(run);
            let on = |task: u16| agents[(run as usize + usize::from(task)) % 50].as_str();
            if case.ready < 20 {
                for task in 0..8 {
                    succeed(&mut node, run, task, on(task));
                }
                for task in 8..11 {
                    node.run(run, task, on(task));
                }
                node.fail(run, 10, Some(node.at + 60_000), Some(&reason));
            }
            for task in 20 - case.ready..20 {
                node.ready(run, task);
            }
        }
        node.limit("warehouse-connections", 1);
        for run in FIRST + 5000..FIRST + 5200 {
            node.start(run);
            for task in 0..19 {
                succeed(&mut node, run, task, &agents[0]);
            }
            node.run(run, 19, &agents[0]);
            node.fail(run, 19, None, Some(&reason));
            node.finish(run, RunEnd::Failed);
        }
        let connected = |name: &String| proto::AgentInfo { since_ms: node.at, ..agent(name, 1000, None) };
        let connected = agents.iter().map(connected).collect();
        node.knows(connected, &[]);
        (node, FIRST)
    }

    /// The median and the slowest of 21.
    fn time<P>(build: impl Fn() -> P) -> (Duration, Duration) {
        let mut took = [(); 21].map(|()| {
            let start = Instant::now();
            drop(std::hint::black_box(build()));
            start.elapsed()
        });
        took.sort();
        (took[10], took[20])
    }

    /// The gate is for the usual state alone. The other two show the ceiling: the names in the spans, which nothing
    /// bounds but the size of a flow. See `MOST_OVERVIEW_SPANS` for the numbers and the ways out.
    ///
    /// Run in release: `cargo test --release -p ostro-server --locked -- --ignored --nocapture overview_of_5000`.
    #[test]
    #[ignore = "a measurement, for a release build"]
    fn the_overview_of_5000_runs_is_small_and_quick() {
        let usual = Case { what: "(i) 5,000 runs of 20 tasks", ready: 5, retried: false, longest: false };
        let cases = [
            Case { what: "(ii) every row at the cap of spans", retried: true, ..usual },
            Case { what: "(iii) and the longest names and reasons", retried: true, longest: true, ..usual },
            Case { what: "(i), but every task is ready and held back", ready: 20, ..usual },
            usual,
        ];
        let measured = cases.map(|case| {
            let (node, run) = filled(&case);
            let overview = node.overview();
            let bytes = overview.encoded_len();
            let rows = || overview.runs.iter().chain(&overview.ended);
            let spans = rows().map(|row| row.spans.len());
            println!("{}: {bytes} bytes, {:?} to {:?} spans a row", case.what, spans.clone().min(), spans.max());
            assert_eq!((overview.runs.len(), overview.ended.len()), (500, 200));
            let took = time(|| node.overview());
            println!("  median and slowest of 21, the overview: {took:?}");
            // What a node does while it has the blocks from a moment ago.
            let source = node.source();
            println!("  what holds tasks back, alone: {:?}", time(|| Blocks::new(&source)));
            source.blocks();
            println!(
                "  a run's page: {:?} alone, {:?} after",
                time(|| node.page(run)),
                time(|| run_page(&source, run, MOST_SPANS, ""))
            );
            let flow = time(|| flow_page(&node.source(), "f"));
            println!("  its flow's page: {flow:?} alone, {:?} after", time(|| flow_page(&source, "f")));
            println!("  an ended run's page: {:?}", time(|| node.page(run + 5199)));
            (took.1, bytes)
        });
        let [.., usual] = measured;
        assert!(usual.0 < Duration::from_millis(50) && usual.1 < 1024 * 1024, "{usual:?}");
    }
}
