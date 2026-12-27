//! Runs that ended, as the console shows them from the rows of history. They are put together as what a node holds of
//! an ended run, so that the pages of both are built by the same code.

use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use anyhow::Context as _;
use ostro_core::fact::{Data, Fact, RunEnd};
use ostro_core::ir::{self, Flow};
use ostro_core::state::{Run, RunState, State, Task, TaskState};
use ostro_proto::console::{self, FailedBy, Rank, Remark, SpanKind, remark::Why};
use ostro_store::{Blame, EndedRun, MOST_ATTEMPTS, Outcome, PastAttempt, PastOutputs, PastRun, Pinned};
use serde_json::Value as Json;

use crate::standby::{Attempt, Attempts, Recent};
use crate::views::{self, Source};

/// The most bytes of spans a past run's page holds, both copies of each counted. No run's page was measured for size;
/// the largest page the console was measured to make is an overview of 8,554,852 bytes (0015). Of a run history has up
/// to 10,000 attempts to draw, which without a limit can come to several times that.
const SPAN_BYTES: usize = 8 * 1024 * 1024;
/// No less than a span takes besides its names and reason: its times, its numbers and the protocol's own bytes.
const SPAN_REST: usize = 64;

/// A run as a list of ended runs has it: its row in an overview, without spans.
pub fn row(run: EndedRun) -> console::RunRow {
    let failed = run.failed;
    let remark = failed.as_ref().map(|failed| {
        let why = console::Failed {
            reason: failed.reason.clone().unwrap_or_default(),
            attempts: count(failed.attempts),
            latest: failed_by(failed.by).into(),
        };
        Remark { why: Some(Why::Failed(why)) }
    });
    let since = failed.as_ref().map_or(run.ended_at, |failed| failed.ended_at);
    let (task, agent) = failed.map(|failed| (failed.id, failed.agent)).unwrap_or_default();
    let mut row = console::RunRow {
        run: run.run,
        flow: run.flow,
        key: run.key,
        state: views::run_end(run.end).into(),
        created_ms: run.created_at,
        started_ms: run.started_at,
        ended_ms: Some(run.ended_at),
        tasks: count(run.tasks),
        tasks_done: count(run.tasks_done),
        task,
        agent,
        since_ms: Some(since),
        remark,
        rank: Rank::Ended as u32,
        spans: Vec::new(),
    };
    views::shorten(&mut row, run.ended_at); // as a list cuts a long reason; there are no spans to drop
    row
}

/// A run's page as a server showed it when the run ended, without a head, which is of a server and not of a run; and
/// how many attempts it leaves out, those that history did not read and those whose spans do not fit.
pub fn page(past: PastRun) -> anyhow::Result<(console::RunPage, u32)> {
    let PastRun { run: ended, version, partition, generation, trigger, params_json, graph_json, .. } = past;
    let run = ended.run;
    let flow: Flow = serde_json::from_str(&graph_json).context("the graph of its version")?;

    // A run that never started has no tasks. In one that did, a task without a row stayed as it was.
    let pending = Task {
        state: TaskState::Pending,
        attempts: 0,
        user_failures: 0,
        infra_failures: 0,
        token: None,
        agent: None,
        suspected: false,
        ready_at: None,
        retry_at: None,
        outputs: Vec::new(),
        reason: None,
        assigned_at: None,
        started_at: None,
        ended_at: None,
    };
    let mut tasks = vec![pending; ended.started_at.map_or(0, |_| flow.tasks().len())];
    for kept in past.tasks {
        let task = tasks.get_mut(usize::try_from(kept.position)?).context("a task that its version does not have")?;
        task.state = serde_json::from_value(kept.state.into()).context("the state of a task")?;
        task.attempts = count(kept.attempts);
        task.user_failures = count(kept.user_failures);
        task.infra_failures = count(kept.infra_failures);
        task.ended_at = kept.ended_at;
    }

    let over = over_budget(&flow, &tasks, &past.attempts);

    // Attempts that the page has no room for: at first those that history did not read.
    let mut left_out = past.attempts_left_out;

    // What a node remembers of the attempts, and what only history tells of those that failed.
    let mut seen = Attempts::default();
    let mut told = HashMap::new();
    for kept in past.attempts {
        let (position, number) = (u16::try_from(kept.position)?, count(kept.number));
        let drawn = !over.contains(&(kept.position, kept.number));
        let failed = kept.outcome == Some(Outcome::Failed);
        let by = failed_by(kept.failed_by);
        let attempt = Attempt {
            number,
            agent: kept.agent,
            ran: kept.started_at.is_some(),
            started: kept.started_at,
            failed,
            ended: kept.ended_at,
            no_reason: kept.reason.is_none(),
            failed_by: by,
        };
        if failed && drawn {
            told.insert((position, number), (by, kept.reason.clone().unwrap_or_default()));
        }
        let task =
            tasks.get_mut(usize::from(position)).context("an attempt of a task that its version does not have")?;
        // The task's row is of its latest attempt, whether or not that has a span.
        if task.attempts == number {
            (task.assigned_at, task.started_at) = (Some(kept.assigned_at), kept.started_at);
            task.reason = kept.reason;
            seen.latest.insert(position, attempt);
        } else if failed && drawn {
            seen.earlier.push((position, attempt));
        } else if failed {
            left_out += 1;
        }
    }

    let row = Run {
        flow: ended.flow,
        version,
        key: ended.key,
        partition,
        generation: u32::try_from(generation)?,
        params: serde_json::from_str(&params_json).context("its parameters")?,
        trigger: serde_json::from_value(trigger.into()).context("what triggered it")?,
        // As it was just before it ended. Never queued, which would draw a run that never started as one that waits.
        state: if ended.end == RunEnd::Cancelled { RunState::Cancelling } else { RunState::Running },
        created_at: ended.created_at,
        started_at: ended.started_at,
        tasks,
        open: 0,
        active: 0,
        cancel_at: None,
    };
    let mut state = State::default();
    state.fold(&Fact::FlowRegistered { at: 0, flow: flow.clone() })?;
    let recent = Recent::past(run, (ended.end, ended.ended_at), row, seen);
    let source = Source { state: &state, recent: &recent, seq: 0, agents: None, blocks: Arc::default() };
    let mut page = views::run_page(&source, run, MOST_ATTEMPTS as usize, "").context("no page of its rows")?;
    page.head = None;
    for span in spans(&mut page).filter(|span| span.kind() == SpanKind::Failed) {
        let attempt = flow.position(&span.task).map(|position| (position, span.attempt));
        if let Some((by, reason)) = attempt.and_then(|attempt| told.get(&attempt)) {
            (span.failed_by, span.reason) = ((*by).into(), reason.clone());
        }
    }
    // A task's latest attempt is drawn from the task's row, so the span of one that does not fit is taken out here.
    // Only a span that was there counts: an attempt that no agent had accepted when its task was cancelled has none.
    let mut cut = HashSet::new();
    let mut fits = |span: &console::Span| {
        let Some(position) = flow.position(&span.task) else { return true };
        let attempt = (i32::from(position), i64::from(span.attempt));
        let over = over.contains(&attempt);
        if over {
            cut.insert(attempt);
        }
        !over
    };
    page.run.iter_mut().for_each(|row| row.spans.retain(&mut fits));
    page.tasks.iter_mut().for_each(|task| task.spans.retain(&mut fits));
    Ok((page, count(left_out.saturating_add(cut.len() as i64))))
}

/// A task of a run that ended, and the tasks whose outputs its data is made of.
pub struct Asked {
    flow: Flow,
    params: Json,
    pub position: u16,
    /// The task itself, then those it reads from, each once.
    pub positions: Vec<i32>,
}

impl Asked {
    /// Where the task's logs are, of a task with this many attempts.
    pub fn logged(&self, attempts: i64) -> views::Logged {
        let ir = self.flow.ir();
        views::Logged { namespace: ir.namespace.clone(), flow: ir.id.clone(), attempts: count(attempts) }
    }
}

/// `None`: the run's version has no such task.
pub fn asked(pinned: &Pinned, task: &str) -> anyhow::Result<Option<Asked>> {
    let flow: Flow = serde_json::from_str(&pinned.graph_json).context("the graph of its version")?;
    let params = serde_json::from_str(&pinned.params_json).context("its parameters")?;
    let Some((position, spec)) = flow.position(task).and_then(|at| Some((at, flow.task(at)?))) else {
        return Ok(None);
    };
    let read = spec.inputs.iter().filter_map(|input| source(&flow, input));
    let mut seen = BTreeSet::new();
    let positions = std::iter::once(position).chain(read).filter(|&at| seen.insert(at)).map(i32::from).collect();
    Ok(Some(Asked { flow, params, position, positions }))
}

/// The task whose output this is.
fn source(flow: &Flow, input: &ir::Input) -> Option<u16> {
    match &input.from {
        ir::Source::Output { task, .. } => flow.position(task),
        _ => None,
    }
}

/// The task's data as a server showed it when the run ended, but for outputs that history did not keep.
pub fn data(asked: &Asked, kept: &[PastOutputs]) -> anyhow::Result<console::TaskData> {
    let mut returned: HashMap<u16, Vec<Data>> = HashMap::new();
    // Recorded, but more than is read at once. Never the task's own, which come first: a result has a far lower limit.
    let mut unread = HashSet::new();
    for kept in kept {
        let position = u16::try_from(kept.position)?;
        match &kept.outputs_json {
            Some(outputs) => {
                drop(returned.insert(position, serde_json::from_str(outputs).context("what a task returned")?));
            }
            None => drop(unread.insert(position)),
        }
    }
    let returned = |position: u16| returned.get(&position).map(Vec::as_slice);
    let data = views::data_of(&asked.flow, asked.position, &asked.params, returned);
    let mut data = data.context("a task that its version does not have")?;
    let inputs = asked.flow.task(asked.position).map_or(&[][..], |spec| &spec.inputs);
    for (input, datum) in inputs.iter().zip(&mut data.inputs) {
        if source(&asked.flow, input).is_some_and(|from| unread.contains(&from)) {
            datum.left_out = true;
            data.left_out += 1;
        }
    }
    data.from_history = true;
    Ok(data)
}

/// The attempts, by task and number, whose spans do not fit in [`SPAN_BYTES`]. What stays is in the order in which
/// history keeps a run's attempts: the latest of every task before any other, then the latest assigned.
fn over_budget(flow: &Flow, tasks: &[Task], attempts: &[PastAttempt]) -> HashSet<(i32, i64)> {
    let at = |kept: &PastAttempt| usize::try_from(kept.position).unwrap_or(usize::MAX);
    let latest = |kept: &PastAttempt| tasks.get(at(kept)).is_some_and(|task| i64::from(task.attempts) == kept.number);
    // Each span is in the page twice: in the run's row and in its task's.
    let bytes = |kept: &PastAttempt| {
        let id = flow.tasks().get(at(kept)).map_or(0, |spec| spec.id.len());
        2 * (SPAN_REST + id + kept.agent.len() + kept.reason.as_ref().map_or(0, String::len))
    };
    // Of the others only those that failed have a span at all.
    let drawable = attempts.iter().filter(|kept| latest(kept) || kept.outcome == Some(Outcome::Failed));
    let mut order: Vec<_> = drawable.collect();
    order.sort_unstable_by_key(|kept| (!latest(kept), Reverse(kept.assigned_at), kept.position, Reverse(kept.number)));
    let mut left = SPAN_BYTES;
    let over =
        order.into_iter().skip_while(|kept| left.checked_sub(bytes(kept)).inspect(|&rest| left = rest).is_some());
    over.map(|kept| (kept.position, kept.number)).collect()
}

/// Every span of a page: those of the run and those of its tasks, which say the same twice.
fn spans(page: &mut console::RunPage) -> impl Iterator<Item = &mut console::Span> {
    let run = page.run.iter_mut().flat_map(|row| &mut row.spans);
    run.chain(page.tasks.iter_mut().flat_map(|task| &mut task.spans))
}

fn failed_by(by: Option<Blame>) -> FailedBy {
    match by {
        Some(Blame::Task) => FailedBy::Task,
        Some(Blame::Platform) => FailedBy::Platform,
        Some(Blame::Lost) => FailedBy::Lost,
        None => FailedBy::Unknown,
    }
}

/// History counts in Postgres's widest integer, the protocol in a narrower one.
fn count(rows: i64) -> u32 {
    u32::try_from(rows.max(0)).unwrap_or(u32::MAX)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub mod tests {
    use ostro_core::fact::{Cause, Fact, RunEnd, SkipReason, Trigger};
    use ostro_core::model::RunId;
    use ostro_proto::console::{FailedBy, SpanKind};
    use ostro_proto::prost::Message;
    use ostro_store::{History, MOST_OUTPUT_BYTES, PastAttempt, PastTask, Wanted};
    use serde_json::json;

    use super::*;
    use crate::node::tests::Scratch;
    use crate::views::Held;
    use crate::views::tests::{Node, flow, inline, input, output_of, stored, task, two_versions, values};

    /// History that holds the node's journal.
    pub async fn kept(node: &Node, name: &str) -> Option<(Scratch, History)> {
        let scratch = Scratch::new(name).await?;
        let history = History::new(&scratch.url, 0).unwrap();
        history.projector().await.unwrap().unwrap().apply(&node.facts).await.unwrap();
        Some((scratch, history))
    }

    fn failed(node: &mut Node, run: RunId, task: u16, cause: Cause, retry: bool, reason: Option<&str>) {
        let (at, retry_at, reason) = (node.at, retry.then_some(node.at), reason.map(Into::into));
        node.fold(Fact::TaskFailed { at, run, task, cause, retry_at, reason });
    }

    fn lost(node: &mut Node, run: RunId, task: u16, retry: bool) {
        let (at, retry_at) = (node.at, retry.then_some(node.at));
        node.fold(Fact::AttemptSuspected { at, run, task, retry_at });
    }

    fn skip(node: &mut Node, run: RunId, task: u16, reason: SkipReason) {
        node.fold(Fact::TaskSkipped { at: node.at, run, task, reason });
    }

    /// The run is cancelled: the tasks in `stopping` have an attempt that its agent is told to stop.
    fn cancel(node: &mut Node, run: RunId, stopping: &[u16], cancelled: &[u16]) {
        node.fold(Fact::RunCancelling { at: node.at, run });
        for &task in stopping {
            node.fold(Fact::TaskCancelling { at: node.at, run, task });
        }
        node.at += 5;
        for &task in cancelled {
            node.fold(Fact::TaskCancelled { at: node.at, run, task });
        }
        node.finish(run, RunEnd::Cancelled);
    }

    /// Runs that ended in each way a run and its tasks can, with both features on. Flow `f` is `a`, then `b`, then `c`;
    /// flow `g` is `x` and `y` side by side.
    fn ended() -> (Node, Vec<RunId>) {
        let after = |up: &str| json!({"after": [up]});
        let mut node =
            Node::new(flow("f", &[task("a", json!({})), task("b", after("a")), task("c", after("b"))], json!({})));
        node.publish(flow("g", &[task("x", json!({})), task("y", json!({}))], json!({})));
        node.tell_causes();

        // Succeeds after a failure of its own and one of the platform.
        node.start(1);
        node.at = 10;
        node.run(1, 0, "w");
        node.at = 20;
        node.fail(1, 0, Some(20), Some("ValueError: x"));
        node.at = 30;
        node.run(1, 0, "v");
        node.succeed(1, 0);
        node.run(1, 1, "w");
        node.at = 40;
        failed(&mut node, 1, 1, Cause::Infra, true, Some("its agent restarted under it"));
        node.run(1, 1, "w");
        node.succeed(1, 1);
        node.run(1, 2, "w");
        node.at = 50;
        node.succeed(1, 2);
        node.finish(1, RunEnd::Succeeded);

        // Fails for good, with a reason longer than a list shows, and takes the tasks after it along.
        let long = format!("a{}", "\u{e9}".repeat(300));
        node.start(2);
        node.run(2, 0, "w");
        node.fail(2, 0, Some(node.at), Some(&long));
        node.run(2, 0, "w");
        node.at = 60;
        node.fail(2, 0, None, Some(&long));
        skip(&mut node, 2, 1, SkipReason::UpstreamFailed);
        skip(&mut node, 2, 2, SkipReason::UpstreamFailed);
        node.finish(2, RunEnd::Failed);

        // An attempt given up as lost succeeds late; another is followed by one that succeeds; a branch is not taken.
        node.start(3);
        node.run(3, 0, "w");
        node.at = 70;
        lost(&mut node, 3, 0, true);
        node.ready(3, 0);
        node.at = 75;
        node.succeed(3, 0);
        node.run(3, 1, "w");
        node.at = 80;
        lost(&mut node, 3, 1, true);
        node.run(3, 1, "v");
        node.at = 85;
        node.succeed(3, 1);
        skip(&mut node, 3, 2, SkipReason::NotTaken);
        node.finish(3, RunEnd::Succeeded);

        // Cancelled while running, after an assignment that was abandoned.
        node.start(4);
        node.ready(4, 0);
        node.assign(4, 0, "v");
        node.fold(Fact::AssignmentAbandoned { at: node.at, run: 4, task: 0 });
        node.assign(4, 0, "w");
        node.at = 90;
        node.fold(Fact::TaskRunning { at: node.at, run: 4, task: 0 });
        node.at = 95;
        cancel(&mut node, 4, &[0], &[1, 2, 0]);

        // Cancelled while assigned.
        node.start(5);
        node.ready(5, 0);
        node.assign(5, 0, "w");
        cancel(&mut node, 5, &[0], &[1, 2, 0]);

        // Cancelled while waiting to try again.
        node.start(6);
        node.run(6, 0, "w");
        node.fail(6, 0, Some(1_000), Some("ValueError: y"));
        node.at = 110;
        cancel(&mut node, 6, &[], &[0, 1, 2]);

        // Cancelled while queued.
        node.queue(7, "f");
        node.at = 120;
        cancel(&mut node, 7, &[], &[]);

        // Two tasks fail for good: the one that failed first speaks for the run, though it is not the first of the flow.
        node.queue(8, "g");
        node.fold(Fact::RunStarted { at: node.at, run: 8 });
        node.run(8, 0, "w");
        node.run(8, 1, "v");
        node.at = 130;
        node.fail(8, 1, None, Some("first"));
        node.at = 140;
        node.fail(8, 0, None, Some("second"));
        node.finish(8, RunEnd::Failed);

        // A last failure that gave no reason, after one that did; and a last attempt that was lost.
        node.queue(9, "g");
        node.fold(Fact::RunStarted { at: node.at, run: 9 });
        node.run(9, 0, "w");
        node.fail(9, 0, Some(node.at), Some("an earlier one"));
        node.run(9, 0, "w");
        node.at = 150;
        node.fail(9, 0, None, None);
        node.run(9, 1, "w");
        node.at = 160;
        lost(&mut node, 9, 1, false);
        node.finish(9, RunEnd::Failed);

        // One of a schedule, with a partition and parameters, which keep their text.
        let (at, params) = (node.at, json!({"day": "2026-01-01", "rate": 0.1, "rows": 9_007_199_254_740_993_i64}));
        node.fold(Fact::RunCreated {
            at,
            run: 10,
            flow: "g".into(),
            version: "1".into(),
            key: "nightly".into(),
            partition: Some("2026-01-01".into()),
            generation: 2,
            params,
            trigger: Trigger::Schedule,
        });
        node.fold(Fact::RunStarted { at, run: 10 });
        node.run(10, 0, "w");
        failed(&mut node, 10, 0, Cause::Infra, true, None);
        node.run(10, 0, "w");
        node.succeed(10, 0);
        node.run(10, 1, "w");
        node.at = 170;
        node.succeed(10, 1);
        node.finish(10, RunEnd::Succeeded);

        (node, (1..=10).collect())
    }

    #[tokio::test]
    async fn a_past_runs_page_is_the_one_a_server_showed_at_its_end() {
        let (node, runs) = ended();
        let Some((scratch, history)) = kept(&node, "past_page").await else { return };
        for run in runs {
            let (_, past) = history.past(run).await.unwrap();
            let mut shown = page(past.unwrap()).unwrap().0;
            // What only history tells.
            spans(&mut shown).for_each(|span| (span.failed_by, span.reason) = (0, String::new()));
            let mut live = node.page(run);
            live.head = None;
            assert_eq!(shown, live, "run {run}");
        }
        scratch.drop().await;
    }

    #[tokio::test]
    async fn a_past_page_has_the_tasks_and_parameters_of_the_runs_own_version() {
        let mut node = two_versions();
        for position in [0, 1] {
            node.run(1, position, "w");
            node.succeed(1, position);
        }
        node.finish(1, RunEnd::Succeeded);
        let Some((scratch, history)) = kept(&node, "past_version").await else { return };
        let shown = page(history.past(1).await.unwrap().1.unwrap()).unwrap().0;
        assert!(shown.specs.iter().map(|spec| spec.id.as_str()).eq(["a", "only_in_1"]));
        assert_eq!(shown.params[0].name, "old");
        scratch.drop().await;
    }

    async fn data_of(history: &History, run: RunId, task: &str) -> console::TaskData {
        let pinned = history.pinned(run).await.unwrap().1.unwrap();
        let asked = asked(&pinned, task).unwrap().unwrap();
        let kept = history.outputs(run, &asked.positions).await.unwrap();
        data(&asked, &kept).unwrap()
    }

    const EVERY: [&str; 6] = ["late", "nothing", "fails", "skipped", "reads", "cancelled"];

    /// One run with a task that returned late, one that returned nothing, one that failed, one skipped, one that ran
    /// after all of them and one that was cancelled. The last two read from the others.
    fn returning() -> Node {
        let reads = json!([
            output_of("table", "late", "rows"),
            output_of("again", "late", "rows"),
            output_of("zero", "late", "zero"),
            output_of("missing", "fails", "return"),
            output_of("not made", "skipped", "return"),
            input("day", json!({"param": "x"})),
            input("c", json!({"constant": {"a\0": 0.1}})),
        ]);
        let made = json!([{"name": "zero", "type": {}, "inline": true}, {"name": "rows", "type": {}, "inline": false}]);
        let tasks = [
            task("late", json!({"outputs": made})),
            task("nothing", json!({"outputs": []})),
            task("fails", json!({})),
            task("skipped", json!({"after": ["fails"]})),
            task("reads", json!({"inputs": reads, "after": ["nothing"], "rule": "all_done"})),
            task("cancelled", json!({"inputs": reads, "after": ["reads"]})),
        ];
        let mut node = Node::new(flow("f", &tasks, json!({})));
        node.start(1);
        node.run(1, 0, "w");
        lost(&mut node, 1, 0, true);
        node.ready(1, 0);
        node.returned(1, 0, vec![inline("zero", json!("a\0b")), stored("rows")]);
        node.run(1, 1, "w");
        node.succeed(1, 1);
        node.run(1, 2, "w");
        node.fail(1, 2, None, None);
        skip(&mut node, 1, 3, SkipReason::UpstreamFailed);
        node.run(1, 4, "w");
        node.returned(1, 4, vec![inline("return", json!([1]))]);
        node.fold(Fact::RunCancelling { at: node.at, run: 1 });
        node.fold(Fact::TaskCancelled { at: node.at, run: 1, task: 5 });
        node
    }

    #[tokio::test]
    async fn a_past_tasks_data_is_what_a_server_showed_while_it_had_the_run() {
        let mut node = returning();
        let live = EVERY.map(|task| match node.data(1, task) {
            Held::Data(data) => data,
            other => panic!("{other:?}"),
        });
        node.finish(1, RunEnd::Cancelled);
        let Some((scratch, history)) = kept(&node, "past_data").await else { return };
        for (task, live) in EVERY.into_iter().zip(&live) {
            let shown = data_of(&history, 1, task).await;
            assert_eq!(shown, console::TaskData { from_history: true, ..live.clone() }, "{task}");
        }
        assert_eq!(live.each_ref().map(|data| data.outputs_recorded), [true, true, false, false, true, false]);
        let made = [("zero", Some(r#""a\u0000b""#)), ("rows", Some("s3://b/rows"))];
        assert_eq!(values(&live[0].outputs), made);
        let given = [
            ("table", made[1].1),
            ("again", made[1].1),
            ("zero", made[0].1),
            ("missing", None),
            ("not made", None),
            ("day", None),
            ("c", Some(r#"{"a\u0000":0.1}"#)),
        ];
        assert_eq!(values(&live[4].inputs), given);

        // More than is read at once: what was not read is counted, each input once.
        let db = sqlx::PgPool::connect(&scratch.url).await.unwrap();
        let sql = "update history.task set outputs_json = outputs_json || repeat(' ', $1) where id = 'late'";
        sqlx::query(sql).bind(MOST_OUTPUT_BYTES as i32).execute(&db).await.unwrap();
        let shown = data_of(&history, 1, "reads").await;
        assert_eq!((shown.left_out, shown.outputs_recorded), (3, true));
        let marked: Vec<_> = shown.inputs.iter().map(|input| input.left_out).collect();
        assert_eq!(marked, [true, true, true, false, false, false, false]);
        assert_eq!(values(&shown.inputs)[..3], [("table", None), ("again", None), ("zero", None)]);

        // As history kept it before it had the column.
        sqlx::query("update history.task set outputs_json = null").execute(&db).await.unwrap();
        let shown = data_of(&history, 1, "reads").await;
        assert_eq!((shown.left_out, shown.outputs_recorded, shown.outputs.len()), (0, false, 0));
        assert!(shown.inputs.iter().all(|input| !input.left_out));
        assert_eq!(values(&shown.inputs)[..3], [("table", None), ("again", None), ("zero", None)]);
        assert_eq!(page(history.past(1).await.unwrap().1.unwrap()).unwrap().0.tasks.len(), 6);
        scratch.drop().await;
    }

    #[tokio::test]
    async fn a_listed_run_reads_as_the_overview_lists_it() {
        let (node, runs) = ended();
        let Some((scratch, history)) = kept(&node, "past_row").await else { return };
        let (_, listed) = history.ended(&Wanted { most: 100, ..Wanted::default() }).await.unwrap();
        let mut listed: Vec<_> = listed.into_iter().map(row).collect();
        let mut live = node.overview().ended;
        live.iter_mut().for_each(|row| row.spans.clear());
        listed.sort_unstable_by_key(|row| row.run);
        live.sort_unstable_by_key(|row| row.run);
        assert_eq!(listed.iter().map(|row| row.run).collect::<Vec<_>>(), runs);
        assert_eq!(listed, live);
        scratch.drop().await;
    }

    #[tokio::test]
    async fn every_attempt_is_there_with_its_cause_and_reason() {
        let many = json!({"retry": {"max_attempts": 1000, "delay_ms": 0, "backoff": 1.0, "max_delay_ms": 0}});
        let mut node = Node::new(flow("f", &[task("a", many)], json!({})));
        node.tell_causes();
        node.start(1);
        let mut told = Vec::new();
        for number in 1..=250_u32 {
            node.at += 1;
            node.run(1, 0, "w");
            let (retry, reason) = (number < 250, format!("failure {number}"));
            let by = match number % 3 {
                0 => {
                    failed(&mut node, 1, 0, Cause::Infra, retry, Some(&reason));
                    FailedBy::Platform
                }
                1 => {
                    failed(&mut node, 1, 0, Cause::User, retry, Some(&reason));
                    FailedBy::Task
                }
                _ => {
                    lost(&mut node, 1, 0, retry);
                    FailedBy::Lost
                }
            };
            told.push((number, by, if by == FailedBy::Lost { String::new() } else { reason }));
        }
        node.finish(1, RunEnd::Failed);
        let Some((scratch, history)) = kept(&node, "past_attempts").await else { return };

        let past = history.past(1).await.unwrap().1.unwrap();
        assert_eq!(past.attempts_left_out, 0);
        let shown = page(past).unwrap().0;
        for spans in [&shown.run.as_ref().unwrap().spans, &shown.tasks[0].spans] {
            assert!(spans.iter().all(|span| span.kind() == SpanKind::Failed), "{spans:?}");
            let shown: Vec<_> =
                spans.iter().map(|span| (span.attempt, span.failed_by(), span.reason.clone())).collect();
            assert_eq!(shown, told);
        }
        assert_eq!(node.page(1).tasks[0].spans.len(), 200, "a server keeps the latest");
        scratch.drop().await;
    }

    /// A run of history made by hand. Every task failed for good, task `n` after `attempts[n]` attempts, each with
    /// `reason`. The higher its number the later an attempt was assigned, and of one number the further on its task.
    fn long_run(ids: &[String], attempts: &[i64], agent: &str, reason: &str) -> PastRun {
        let tasks: Vec<_> = ids.iter().map(|id| task(id, json!({}))).collect();
        let graph = flow("f", &tasks, json!({}));
        let run = EndedRun {
            run: 1,
            flow: "f".into(),
            key: "k".into(),
            end: RunEnd::Failed,
            created_at: 0,
            started_at: Some(0),
            ended_at: 1 << 40,
            tasks: ids.len() as i64,
            tasks_done: ids.len() as i64,
            failed: None,
        };
        let kept = (0..).zip(attempts).map(|(position, &attempts)| PastTask {
            position,
            state: "failed".into(),
            attempts,
            user_failures: attempts,
            infra_failures: 0,
            ended_at: Some(1 << 40),
        });
        let made = (0..).zip(attempts).flat_map(|(position, &attempts)| {
            (1..=attempts).map(move |number| {
                let at = number * 100_000 + i64::from(position);
                PastAttempt {
                    position,
                    number,
                    agent: agent.into(),
                    assigned_at: at,
                    started_at: Some(at),
                    ended_at: Some(at + 1),
                    outcome: Some(Outcome::Failed),
                    failed_by: Some(Blame::Task),
                    reason: Some(reason.into()),
                }
            })
        });
        PastRun {
            run,
            version: graph.ir().version.clone(),
            partition: None,
            generation: 0,
            trigger: "manual".into(),
            params_json: "{}".into(),
            graph_json: serde_json::to_string(graph.ir()).unwrap(),
            tasks: kept.collect(),
            attempts: made.collect(),
            attempts_left_out: 0,
        }
    }

    /// Of both copies of every span of a page, as they are sent.
    fn span_bytes(page: &console::RunPage) -> usize {
        let run = page.run.iter().flat_map(|row| &row.spans);
        run.chain(page.tasks.iter().flat_map(|task| &task.spans)).map(Message::encoded_len).sum()
    }

    #[test]
    fn a_past_page_holds_every_tasks_latest_attempt_and_no_more_spans_than_its_bytes() {
        let ids = ["a", "b", "c"].map(String::from);
        // The one attempt of `c` is the longest assigned of all but two.
        let mut past = long_run(&ids, &[4000, 4000, 1], "w", &"r".repeat(1000));
        past.attempts_left_out = 7; // over what history reads at once
        let (shown, left_out) = page(past).unwrap();

        let bytes = span_bytes(&shown);
        assert!(bytes <= SPAN_BYTES, "{bytes}");
        assert!(bytes > SPAN_BYTES / 10 * 9, "cut further than it had to be: {bytes}");
        let drawn = |task: usize| shown.tasks[task].spans.iter().map(|span| span.attempt).collect::<Vec<_>>();
        assert_eq!(drawn(2), [1], "a task's latest attempt stays before any other attempt");
        for task in [0, 1] {
            let numbers = drawn(task);
            assert!(numbers.iter().copied().eq(4001 - numbers.len() as u32..=4000), "not the latest assigned");
        }
        assert!(drawn(0).len().abs_diff(drawn(1).len()) <= 1, "not the latest assigned");
        let spans = shown.run.as_ref().unwrap().spans.len();
        assert_eq!(spans, drawn(0).len() + drawn(1).len() + 1);
        assert_eq!(left_out as usize, 8001 - spans + 7);
    }

    /// Of the attempts that were read, the count is of spans that there is no room for. An attempt that no agent had
    /// accepted when its task was cancelled never had one.
    #[test]
    fn a_latest_attempt_that_never_had_a_span_is_not_counted_as_left_out() {
        let ids = ["never_accepted", "ran"].map(String::from);
        let mut past = long_run(&ids, &[1, 1], "w", "");
        past.tasks.iter_mut().for_each(|task| task.state = "cancelled".into());
        for attempt in &mut past.attempts {
            (attempt.outcome, attempt.failed_by, attempt.reason) = (None, None, None);
        }
        past.attempts[0].started_at = None;
        let drawn = |page: &console::RunPage| page.tasks.iter().map(|task| task.spans.len()).collect::<Vec<_>>();
        let (shown, left_out) = page(past.clone()).unwrap();
        assert_eq!((drawn(&shown), left_out), (vec![0, 1], 0));
        // The one assigned later now leaves no room, for itself or for the one before it.
        past.attempts[1].reason = Some("r".repeat(SPAN_BYTES));
        let (shown, left_out) = page(past).unwrap();
        assert_eq!((drawn(&shown), left_out), (vec![0, 0], 1));
    }

    /// More tasks than the bytes hold one attempt of each. Those assigned last are drawn, and a task without its span
    /// still says how it ended.
    #[test]
    fn a_past_page_too_small_for_every_latest_attempt_leaves_out_the_longest_assigned() {
        let ids: Vec<String> = (0..4000).map(|number| format!("{number:0>250}")).collect();
        let past = long_run(&ids, &[1; 4000], &"w".repeat(250), &"r".repeat(1000));
        let (shown, left_out) = page(past).unwrap();

        let bytes = span_bytes(&shown);
        assert!(bytes <= SPAN_BYTES, "{bytes}");
        let drawn = shown.run.as_ref().unwrap().spans.len();
        assert!(drawn > 0 && drawn < 4000, "{drawn}");
        assert_eq!(left_out as usize, 4000 - drawn);
        assert_eq!(shown.tasks.len(), 4000);
        for (position, task) in shown.tasks.iter().enumerate() {
            assert_eq!(task.state(), console::TaskState::Failed);
            assert_eq!((task.attempt, task.agent.len(), task.remark.is_some()), (1, 250, true));
            assert_eq!(task.spans.len(), usize::from(position >= 4000 - drawn), "task {position}");
        }
    }
}
