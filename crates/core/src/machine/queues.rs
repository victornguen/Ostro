//! Task rows and what is derived from them: how many tasks of a run are unfinished, busy or running, how many slots
//! each pool has in use, which ready tasks wait in which queue. Also the handing of ready tasks to workers.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

use super::Core;
use super::timers::Timer;
use crate::graph::Task;
use crate::model::{Change, Effect, Ms, RunId, Start, TaskKey, TaskRow, TaskState};

#[derive(Debug, Default)]
pub(super) struct Pool {
    /// None while tasks name a pool that nobody has created: they wait.
    pub(super) slots: Option<u32>,
    pub(super) used: u32,
}

/// Where a ready task stands in its queue: highest priority first, then the longest waiting.
///
/// The derived order compares the fields as they are declared, so it is the order of the tuple
/// `(Reverse<i64>, Ms, TaskKey)` that this struct replaced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Place {
    priority: Reverse<i64>,
    ready_at: Ms,
    key: TaskKey,
}

impl Place {
    fn new(task: &Task, row: &TaskRow) -> Self {
        Self { priority: Reverse(task.priority), ready_at: row.ready_at.unwrap_or_default(), key: row.key }
    }
}

/// Ready tasks wait per pool and worker group.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Queue {
    pool: String,
    group: String,
}

pub(super) type Queues = BTreeMap<Queue, BTreeSet<Place>>;

/// A run with room for n more tasks offers its n best ready tasks to each pool's queue and holds back the others. So
/// a full pool never keeps the run's tasks in another pool waiting, and whatever is best may always go first.
#[derive(Debug, Default, Clone, PartialEq)]
pub(super) struct Lane {
    offered: BTreeSet<Place>,
    held: BTreeSet<Place>,
}

impl Lane {
    /// More is offered than the run has room for, or something held back is better than something offered.
    fn unbalanced(&self, room: usize) -> bool {
        self.offered.len() > room || self.held.first().is_some_and(|best| Some(best) < self.offered.last())
    }
}

impl Core {
    pub(super) fn insert(&mut self, row: TaskRow) {
        let run_id = row.key.run;
        self.enter(&row);
        self.out.changes.push(Change::Task(row.clone()));
        if let Some(run) = self.runs.get_mut(&run_id) {
            run.tasks.insert((row.key.task, row.key.map), row);
        }
        self.balance(run_id);
    }

    /// The only way a task row changes.
    pub(super) fn update(&mut self, key: TaskKey, change: impl FnOnce(&mut TaskRow)) {
        let Some(mut row) = self.row(key).cloned() else { return };
        self.leave(&row);
        change(&mut row);
        self.enter(&row);
        self.out.changes.push(Change::Task(row.clone()));
        if let Some(run) = self.runs.get_mut(&key.run) {
            run.tasks.insert((key.task, key.map), row);
        }
        self.balance(key.run);
    }

    pub(super) fn row(&self, key: TaskKey) -> Option<&TaskRow> {
        self.runs.get(&key.run)?.tasks.get(&(key.task, key.map))
    }

    /// Adds a row to the indexes its state belongs to.
    pub(super) fn enter(&mut self, row: &TaskRow) {
        let Some(run) = self.runs.get_mut(&row.key.run) else { return };
        let dag = run.dag.clone();
        let task = dag.task(row.key.task);
        run.unfinished += usize::from(!row.state.is_final());
        run.busy += usize::from(!row.state.is_final() && row.state != TaskState::Waiting);
        match row.state {
            TaskState::Ready => {
                run.lanes.entry(task.pool.clone()).or_default().held.insert(Place::new(task, row));
            }
            TaskState::Running => {
                run.running += 1;
                self.pools.entry(task.pool.clone()).or_default().used += task.pool_slots;
                if let (Some(worker), Some(attempt)) = (&row.worker, row.attempt) {
                    self.with_worker(worker, |w| {
                        w.running.insert(attempt, row.key);
                    });
                }
            }
            TaskState::Sleeping => {
                self.timers.insert((row.wake_at.unwrap_or_default(), Timer::Task(row.key)));
            }
            _ => {}
        }
    }

    /// Removes a row from the indexes its state belonged to. Mirrors [`Core::enter`].
    fn leave(&mut self, row: &TaskRow) {
        let Some(run) = self.runs.get_mut(&row.key.run) else { return };
        let dag = run.dag.clone();
        let task = dag.task(row.key.task);
        run.unfinished -= usize::from(!row.state.is_final());
        run.busy -= usize::from(!row.state.is_final() && row.state != TaskState::Waiting);
        match row.state {
            TaskState::Ready => {
                let place = Place::new(task, row);
                if let Some(lane) = run.lanes.get_mut(&task.pool)
                    && !lane.held.remove(&place)
                    && lane.offered.remove(&place)
                {
                    let queue = Queue { pool: task.pool.clone(), group: dag.graph.worker_group.clone() };
                    unqueue(&mut self.queues, queue, &place);
                }
            }
            TaskState::Running => {
                run.running -= 1;
                if let Some(pool) = self.pools.get_mut(&task.pool) {
                    pool.used -= task.pool_slots;
                }
                if let (Some(worker), Some(attempt)) = (&row.worker, row.attempt) {
                    self.with_worker(worker, |w| {
                        w.running.remove(&attempt);
                    });
                }
            }
            TaskState::Sleeping => {
                self.timers.remove(&(row.wake_at.unwrap_or_default(), Timer::Task(row.key)));
            }
            _ => {}
        }
    }

    /// Restores what [`Lane`] promises after tasks became ready, started or finished.
    pub(super) fn balance(&mut self, run_id: RunId) {
        let Some(run) = self.runs.get_mut(&run_id) else { return };
        // A paused DAG offers nothing, so its tasks cannot stand in front of others in a queue either.
        let paused = self.dags.get(&run.row.dag_id).is_some_and(|entry| entry.row.paused);
        let room = if paused { 0 } else { (run.dag.graph.max_active_tasks as usize).saturating_sub(run.running) };
        for (pool, lane) in &mut run.lanes {
            let queue = || Queue { pool: pool.clone(), group: run.dag.graph.worker_group.clone() };
            while lane.unbalanced(room) {
                let Some(place) = lane.offered.pop_last() else { break };
                unqueue(&mut self.queues, queue(), &place);
                lane.held.insert(place);
                if lane.offered.len() < room
                    && let Some(place) = lane.held.pop_first()
                {
                    self.queues.entry(queue()).or_default().insert(place);
                    lane.offered.insert(place);
                }
            }
            while lane.offered.len() < room {
                let Some(place) = lane.held.pop_first() else { break };
                self.queues.entry(queue()).or_default().insert(place);
                lane.offered.insert(place);
            }
        }
        run.lanes.retain(|_, lane| !lane.offered.is_empty() || !lane.held.is_empty());
    }

    /// Gives ready tasks to workers. Only the first task of each queue is looked at: if it does not fit, nothing
    /// behind it may overtake, so a task that needs many slots cannot starve.
    // ponytail: scans every non-empty (pool, group) queue per start; index them by first place if there are hundreds.
    pub(super) fn dispatch(&mut self) {
        loop {
            let fits = |(queue, places): (&Queue, &BTreeSet<Place>)| {
                let place = *places.first()?;
                let task = self.runs.get(&place.key.run)?.dag.task(place.key.task);
                let pool = self.pools.get(&queue.pool)?;
                let room = pool.slots?.checked_sub(pool.used).is_some_and(|free| task.pool_slots <= free);
                let worker = &self.idle.get(&queue.group)?.last()?.1;
                room.then(|| (place, worker.clone()))
            };
            let Some((place, worker)) = self.queues.iter().filter_map(fits).min() else { return };
            // Starting a task removes its place from the queues. A place that no ready row has would be picked again
            // and again: the indexes disagree with the rows, and a task left waiting is better than a hang.
            let ready_at = Some(place.ready_at);
            if self.row(place.key).is_none_or(|row| row.state != TaskState::Ready || row.ready_at != ready_at) {
                return;
            }
            let Some(attempt) = self.issue() else { return };
            self.update(place.key, |row| {
                row.state = TaskState::Running;
                row.attempt = Some(attempt);
                row.worker = Some(worker.clone());
                row.started_at = None;
            });
            self.send_start(place.key, &worker);
        }
    }

    pub(super) fn send_start(&mut self, key: TaskKey, worker: &str) {
        let (Some(run), Some(to)) = (self.runs.get(&key.run), self.workers.get(worker)) else { return };
        let Some(row) = run.tasks.get(&(key.task, key.map)) else { return };
        let Some(attempt) = row.attempt else { return };
        let task = run.dag.task(key.task);
        let start = Start {
            key,
            attempt,
            heard: to.seq,
            task_id: task.id.clone(),
            file: run.dag.graph.file.clone(),
            mode: task.mode,
            try_number: row.try_number,
            max_tries: task.retries,
            reschedules: row.reschedules,
            try_started_at: row.try_started_at,
            run: run.row.clone(),
        };
        self.out.effects.push(Effect::Start { worker: worker.to_owned(), start: Box::new(start) });
    }
}

fn unqueue(queues: &mut Queues, queue: Queue, place: &Place) {
    if let Some(places) = queues.get_mut(&queue) {
        places.remove(place);
        if places.is_empty() {
            queues.remove(&queue);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machine::tests::{core, trigger, worker_up};

    #[test]
    fn a_place_orders_by_priority_then_waiting_time_then_key() {
        let at = |priority, ready_at, task| Place {
            priority: Reverse(priority),
            ready_at,
            key: TaskKey { run: 1, task, map: -1 },
        };
        let mut places = [at(1, 5, 0), at(2, 9, 1), at(2, 3, 2), at(2, 3, 1)];
        places.sort();
        let order = places.map(|place| (place.priority.0, place.ready_at, place.key.task));
        // The highest priority first; among equals the longest waiting; among those the lowest key.
        assert_eq!(order, [(2, 3, 1), (2, 3, 2), (2, 9, 1), (1, 5, 0)]);
    }

    #[test]
    #[expect(clippy::disallowed_methods, reason = "a regression must fail the test, not hang the suite")]
    fn dispatch_ends_even_if_a_queue_holds_a_place_that_no_ready_row_has() {
        let mut core = core();
        trigger(&mut core);
        let run = *core.runs.keys().next().unwrap();
        // b is Waiting, so nothing ever removes this place: the indexes disagree with the rows.
        let stale = Place { priority: Reverse(1), ready_at: 0, key: TaskKey { run, task: 1, map: -1 } };
        core.queues.entry(Queue { pool: "p".into(), group: "default".into() }).or_default().insert(stale);
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || done.send(worker_up(&mut core)));
        let output = finished.recv_timeout(std::time::Duration::from_secs(10)).expect("dispatch returned");
        let b = |effect: &&Effect| matches!(effect, Effect::Start { start, .. } if start.key.task == 1);
        assert!(!output.effects.iter().any(|effect| b(&effect)), "a waiting task was started: {:?}", output.effects);
    }
}
