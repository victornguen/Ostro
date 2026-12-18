//! DAG versions and when their runs are created: on schedule, or by hand. A queued run is started here as well,
//! as soon as the DAG is below its limit.

use std::collections::BTreeSet;
use std::sync::Arc;

use jiff::Timestamp;

use super::runs::Run;
use super::timers::Timer;
use super::{Core, SCHEDULED};
use crate::graph::Dag;
use crate::model::{Change, DagRow, Ms, RunId, RunKind, RunRow, RunState, TaskKey, TaskRow};
use crate::schedule::Schedule;

#[derive(Debug)]
pub(super) struct DagEntry {
    pub(super) row: DagRow,
    pub(super) dag: Arc<Dag>,
    pub(super) queued: BTreeSet<RunId>,
    pub(super) running: BTreeSet<RunId>,
}

impl Core {
    pub(super) fn put_dag(&mut self, dag: Arc<Dag>, now: Ms) {
        let dag_id = dag.graph.dag_id.clone();
        let known = self.dags.get(&dag_id);
        if known.is_some_and(|entry| entry.row.version == dag.version) {
            return;
        }
        let row = DagRow {
            dag_id: dag_id.clone(),
            version: dag.version.clone(),
            paused: known.is_some_and(|entry| entry.row.paused),
            next_run_at: next_run_of(known, &dag, now),
        };
        self.out.changes.push(Change::Version(dag.clone()));
        self.disarm(&dag_id);
        match self.dags.get_mut(&dag_id) {
            Some(entry) => {
                entry.dag = dag;
                entry.row = row.clone();
            }
            None => {
                let entry = DagEntry { row: row.clone(), dag, queued: BTreeSet::new(), running: BTreeSet::new() };
                self.dags.insert(dag_id.clone(), entry);
            }
        }
        self.out.changes.push(Change::Dag(row));
        self.promote(&dag_id, now);
        self.arm(&dag_id);
    }

    /// As in Airflow: a paused DAG gets no new runs and starts no queued run and no task. What runs goes on, and
    /// its results are taken as usual.
    pub(super) fn pause_dag(&mut self, dag_id: &str, paused: bool, now: Ms) {
        self.disarm(dag_id);
        let Some(entry) = self.dags.get_mut(dag_id) else { return };
        entry.row.paused = paused;
        self.out.changes.push(Change::Dag(entry.row.clone()));
        for run in entry.running.clone() {
            self.balance(run);
        }
        self.promote(dag_id, now);
        self.arm(dag_id);
    }

    /// When the DAG's next run may be created, or None while something else has to happen first.
    fn due(&self, dag_id: &str) -> Option<Ms> {
        let entry = self.dags.get(dag_id)?;
        let unfinished = entry.queued.len() + entry.running.len();
        let allowed = !entry.row.paused && unfinished < entry.dag.graph.max_active_runs as usize;
        entry.row.next_run_at.filter(|_| allowed)
    }

    pub(super) fn arm(&mut self, dag_id: &str) {
        if let Some(at) = self.due(dag_id) {
            self.timers.insert((at, Timer::Dag(dag_id.to_owned())));
        }
    }

    pub(super) fn disarm(&mut self, dag_id: &str) {
        if let Some(at) = self.due(dag_id) {
            self.timers.remove(&(at, Timer::Dag(dag_id.to_owned())));
        }
    }

    pub(super) fn create_due_run(&mut self, dag_id: &str, now: Ms) {
        if self.due(dag_id).is_none_or(|at| at > now) {
            return;
        }
        self.disarm(dag_id);
        let Some(id) = self.issue() else { return self.arm(dag_id) };
        let Some(entry) = self.dags.get_mut(dag_id) else { return };
        let (Some(schedule), Some(planned)) = (&entry.dag.graph.schedule, entry.row.next_run_at) else { return };
        // Without catchup only the latest missed run is made up for.
        let latest = if entry.dag.graph.catchup { None } else { schedule.at_or_before(now) };
        let due = latest.map_or(planned, |latest| latest.max(planned));
        let slot = schedule.slot(due);
        entry.row.next_run_at =
            schedule.after(due).filter(|&next| entry.dag.graph.end_ms.is_none_or(|end| next <= end));
        self.out.changes.push(Change::Dag(entry.row.clone()));
        if entry.dag.graph.end_ms.is_none_or(|end| due <= end) {
            let row = RunRow {
                id,
                dag_id: dag_id.to_owned(),
                version: entry.row.version.clone(),
                run_key: format!("{SCHEDULED}{}", iso(due)),
                kind: RunKind::Scheduled,
                state: RunState::Queued,
                logical_at: Some(slot.logical),
                interval_start: Some(slot.interval_start),
                interval_end: Some(slot.interval_end),
                run_after: due,
                created_at: now,
                started_at: None,
                finished_at: None,
                conf: serde_json::json!({}),
            };
            self.create_run(row, now);
        }
        self.arm(dag_id);
    }

    pub(super) fn trigger(
        &mut self,
        dag_id: &str,
        run_key: String,
        logical_at: Option<Ms>,
        conf: serde_json::Value,
        now: Ms,
    ) {
        if run_key.starts_with(SCHEDULED) || self.has_active_run(dag_id, &run_key) {
            return;
        }
        let Some(entry) = self.dags.get(dag_id) else { return };
        let version = entry.row.version.clone();
        let Some(id) = self.issue() else { return };
        let row = RunRow {
            id,
            dag_id: dag_id.to_owned(),
            version,
            run_key,
            kind: RunKind::Manual,
            state: RunState::Queued,
            logical_at,
            interval_start: logical_at,
            interval_end: logical_at,
            run_after: logical_at.unwrap_or(now),
            created_at: now,
            started_at: None,
            finished_at: None,
            conf,
        };
        self.disarm(dag_id);
        self.create_run(row, now);
        self.arm(dag_id);
    }

    /// The caller re-arms the DAG's timer: creating a run may reach `max_active_runs`.
    fn create_run(&mut self, row: RunRow, now: Ms) {
        let dag_id = row.dag_id.clone();
        let Some(entry) = self.dags.get_mut(&dag_id) else { return };
        entry.queued.insert(row.id);
        self.out.created = Some(row.id);
        self.out.changes.push(Change::Run(row.clone()));
        self.runs.insert(row.id, Run::new(row, entry.dag.clone()));
        self.promote(&dag_id, now);
    }

    /// Starts queued runs while the DAG is below its limit.
    pub(super) fn promote(&mut self, dag_id: &str, now: Ms) {
        while let Some(entry) = self.dags.get_mut(dag_id) {
            if entry.row.paused || entry.running.len() >= entry.dag.graph.max_active_runs as usize {
                return;
            }
            let Some(id) = entry.queued.pop_first() else { return };
            entry.running.insert(id);
            let Some(run) = self.runs.get_mut(&id) else { return };
            run.row.state = RunState::Running;
            run.row.started_at = Some(now);
            self.out.changes.push(Change::Run(run.row.clone()));
            let count = run.dag.graph.tasks.len() as u16;
            for task in 0..count {
                self.insert(TaskRow::new(TaskKey { run: id, task, map: -1 }));
            }
            self.advance(id, (0..count).collect(), now);
        }
    }
}

/// The next run date of a version that replaces `known`, or of the first version of a DAG.
///
/// Changing the schedule of a known DAG starts from now; it never recreates runs of the past. New start and end
/// dates apply to the runs that are not created yet.
fn next_run_of(known: Option<&DagEntry>, dag: &Dag, now: Ms) -> Option<Ms> {
    let Some(entry) = known else { return first_run(dag, now) };
    let schedule = dag.graph.schedule.as_ref();
    let next = if entry.dag.graph.schedule == dag.graph.schedule {
        entry.row.next_run_at
    } else {
        schedule.and_then(|schedule| schedule.after(now))
    };
    let first = match (schedule, dag.graph.start_ms) {
        (Some(schedule), Some(start)) => first_after(schedule, start),
        _ => next,
    };
    next.zip(first).map(|(next, first)| next.max(first)).filter(|&at| before_end(dag, at))
}

fn first_run(dag: &Dag, now: Ms) -> Option<Ms> {
    let schedule = dag.graph.schedule.as_ref()?;
    let mut first = first_after(schedule, dag.graph.start_ms.unwrap_or(now))?;
    if !dag.graph.catchup {
        first = first.max(schedule.at_or_before(now).unwrap_or(first));
    }
    Some(first).filter(|&at| before_end(dag, at))
}

/// The first run whose interval begins at or after `start`.
fn first_after(schedule: &Schedule, start: Ms) -> Option<Ms> {
    let first = schedule.after(start - 1)?;
    if schedule.slot(first).logical < start { schedule.after(first) } else { Some(first) }
}

fn before_end(dag: &Dag, at: Ms) -> bool {
    dag.graph.end_ms.is_none_or(|end| at <= end)
}

/// As Airflow writes it in run ids: `2026-01-01T00:00:00+00:00`, with microseconds only if there are any.
fn iso(at: Ms) -> String {
    let whole = Timestamp::from_second(at.div_euclid(1000)).map(|at| at.to_string()).unwrap_or_default();
    let fraction = match at.rem_euclid(1000) {
        0 => String::new(),
        ms => format!(".{ms:03}000"),
    };
    format!("{}{fraction}+00:00", whole.trim_suffix('Z'))
}
