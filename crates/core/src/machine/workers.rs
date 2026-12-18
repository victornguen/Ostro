//! Workers: how long each one has to live without a sign of life, and which attempts it runs.

use std::collections::BTreeMap;

use super::Core;
use super::timers::Timer;
use crate::model::{AttemptId, Effect, Ms, TaskKey, WorkerId};

#[derive(Debug)]
pub(super) struct Worker {
    group: String,
    capacity: u32,
    pub(super) connected: bool,
    pub(super) seq: u64,
    pub(super) deadline: Ms,
    pub(super) running: BTreeMap<AttemptId, TaskKey>,
}

impl Worker {
    /// A worker nobody has heard from yet: not connected, no capacity.
    pub(super) fn silent(group: String, deadline: Ms) -> Self {
        Self { group, capacity: 0, connected: false, seq: 0, deadline, running: BTreeMap::new() }
    }

    fn free(&self) -> u32 {
        let busy = u32::try_from(self.running.len()).unwrap_or(u32::MAX);
        if self.connected { self.capacity.saturating_sub(busy) } else { 0 }
    }
}

impl Core {
    /// Keeps the list of workers with room in step with any change to a worker.
    pub(super) fn with_worker(&mut self, id: &str, change: impl FnOnce(&mut Worker)) {
        let Some(worker) = self.workers.get_mut(id) else { return };
        let before = (worker.group.clone(), worker.free());
        change(worker);
        let after = (worker.group.clone(), worker.free());
        if before == after {
            return;
        }
        for ((group, free), add) in [(before, false), (after, true)] {
            if free == 0 {
                continue;
            }
            let idle = self.idle.entry(group).or_default();
            if add {
                idle.insert((free, id.to_owned()));
            } else {
                idle.remove(&(free, id.to_owned()));
            }
        }
    }

    pub(super) fn worker_up(
        &mut self,
        id: WorkerId,
        group: String,
        capacity: u32,
        seq: u64,
        known: &[AttemptId],
        now: Ms,
    ) {
        let last = self.workers.get(&id).map(|worker| worker.seq);
        self.workers.entry(id.clone()).or_insert_with(|| Worker::silent(group.clone(), now));
        // An overtaken message renews nothing, but its list still counts: it may be the only one that shows a lost
        // start. Acting on an old list is harmless, because ids are never reused and agents ignore repeated starts.
        if last.is_none_or(|last| seq > last) {
            self.hear(&id, seq, now);
        }
        self.with_worker(&id, |worker| {
            worker.group = group;
            worker.capacity = capacity;
            worker.connected = true;
        });
        let Some(worker) = self.workers.get(&id) else { return };
        let running = worker.running.clone();
        for &attempt in known.iter().filter(|attempt| !running.contains_key(attempt)) {
            self.out.effects.push(Effect::Stop { worker: id.clone(), attempt });
        }
        // The start was lost on the way. The agent ignores it if it has seen it after all.
        for (_, &key) in running.iter().filter(|(attempt, _)| !known.contains(attempt)) {
            self.send_start(key, &id);
        }
    }

    pub(super) fn heartbeat(&mut self, worker: WorkerId, seq: u64, now: Ms) {
        match self.workers.get(&worker) {
            Some(known) if seq <= known.seq => return, // a repeated or overtaken message proves nothing new
            Some(known) => {
                let connected = known.connected;
                self.hear(&worker, seq, now);
                if connected {
                    return;
                }
            }
            None => {}
        }
        // Alive, but this core does not know its capacity or what it runs: typical right after a takeover.
        self.out.effects.push(Effect::Reconnect { worker });
    }

    /// Renews the worker's lease from a heartbeat the core has not seen before.
    fn hear(&mut self, id: &str, seq: u64, now: Ms) {
        let deadline = now + self.config.lease_ms;
        let Some(worker) = self.workers.get_mut(id) else { return };
        self.timers.remove(&(worker.deadline, Timer::Worker(id.to_owned())));
        worker.seq = seq;
        worker.deadline = deadline;
        self.out.effects.push(Effect::Heard { worker: id.to_owned(), seq });
        self.timers.insert((deadline, Timer::Worker(id.to_owned())));
    }

    pub(super) fn worker_gone(&mut self, id: &str, now: Ms) {
        self.with_worker(id, |worker| worker.connected = false);
        let Some(worker) = self.workers.get(id) else { return };
        self.timers.remove(&(worker.deadline, Timer::Worker(id.to_owned())));
        for key in worker.running.values().copied().collect::<Vec<_>>() {
            self.lose(key, now);
        }
        self.workers.remove(id);
    }
}
