//! What happens to the world from outside: the workload, the faults, and the calm after them.

use ostro_core::fact::Feature;
use ostro_core::leader::Input;
use serde_json::json;

use super::{Act, CALM_CAPACITY, LIMITS, MINUTE, NODES, SECOND, START, World, flows};

impl World {
    pub(super) fn work(&mut self) {
        if self.calm {
            return;
        }
        let next = self.rng.range(1, 2 * self.plan.work_every);
        self.after(next, Act::Work);
        let Some(node) = self.leader() else { return };
        // What the workload wants, again: inputs that change nothing make no facts.
        for (at, feature) in [
            (self.plan.feature_at, Feature::FailureCause),
            (self.plan.times_at, Feature::AttemptTimes),
            (self.plan.pause_at, Feature::SchedulePause),
        ] {
            if at.is_some_and(|at| self.now >= START + at) {
                self.feed(node, Input::EnableFeature { name: feature.name().into() });
            }
        }
        for flow in self.flows.clone() {
            self.feed(node, Input::PutFlow(flow));
        }
        for (name, capacity) in self.limits.clone() {
            self.set_limit(node, name, capacity);
        }
        let flow = self.rng.range(0, self.flows.len() as i64 - 1) as usize;
        match self.rng.range(0, 99) {
            0..=49 => {
                let key = format!("k{}", self.rng.range(0, 7));
                let params = json!({"x": self.rng.range(0, 3)});
                // A client that repeats its request at once.
                let times = if self.rng.chance(30) { 2 } else { 1 };
                for _ in 0..times {
                    self.trigger(node, flow, &key, &params);
                }
            }
            50..=64 => {
                let live: Vec<i64> = self.mirror.runs().keys().copied().collect();
                if !live.is_empty() {
                    let run = live[self.rng.range(0, live.len() as i64 - 1) as usize];
                    self.feed(node, Input::Cancel { run });
                }
            }
            65..=79 => {
                let name = LIMITS[self.rng.range(0, 1) as usize].to_owned();
                let capacity = self.rng.range(0, 5) as u32;
                self.limits.insert(name.clone(), capacity);
                self.set_limit(node, name, capacity);
            }
            80..=89 => {
                self.versions += 1;
                let packed = self.plan.packed && flows::packed(flow, self.versions);
                self.flows[flow] = flows::next_version(&mut self.rng, &self.flows[flow], self.versions, packed);
                self.feed(node, Input::PutFlow(self.flows[flow].clone()));
            }
            90..=94 => {
                let id = self.flows[flow].id().to_owned();
                self.feed(node, Input::Deactivate { flow: id });
            }
            // Mostly the other way round than it is, so that a pause ends; sometimes what it may be already. Sent
            // before the feature is enabled too, which refuses it. Draws nothing, so the draws after it stay as they
            // were.
            roll => {
                let id = self.flows[flow].id().to_owned();
                let paused = match roll {
                    98 => true,
                    99 => false,
                    _ => self.mirror.flows().get(&id).is_none_or(|entry| !entry.paused),
                };
                self.feed(node, Input::SetPaused { flow: id, paused });
            }
        }
    }

    /// Not before the limit is there to set. The calm creates it if nothing did before.
    fn set_limit(&mut self, node: usize, name: String, capacity: u32) {
        let missing = !self.calm && self.plan.limit_at.is_some_and(|at| self.now < START + at);
        if !(missing && name == LIMITS[1]) {
            self.feed(node, Input::SetLimit { name, capacity });
        }
    }

    fn trigger(&mut self, node: usize, flow: usize, key: &str, params: &serde_json::Value) {
        let id = self.flows[flow].id().to_owned();
        // A key the leader no longer remembers is looked up in the store.
        let existing = if self.knows_key(node, &id, key) { None } else { self.db.run_of(&id, key) };
        let input = Input::Trigger { flow: id, key: key.to_owned(), params: params.clone(), existing, partition: None };
        self.feed(node, input);
    }

    /// Stops the faults, lets the limits fit every task and the schedules end, until no run is left.
    pub(super) fn calm(&mut self) {
        if !self.calm {
            self.calm = true;
            for capacity in self.limits.values_mut() {
                *capacity = CALM_CAPACITY;
            }
        }
        if self.mirror.runs().is_empty() && self.mirror.flows().values().all(|flow| !flow.active) {
            self.done = true;
            return;
        }
        // A failover may lose these inputs as it may lose any other.
        self.after(2 * SECOND, Act::Calm);
        let Some(node) = self.leader() else { return };
        for (name, capacity) in self.limits.clone() {
            self.set_limit(node, name, capacity);
        }
        for flow in self.flows.clone() {
            self.feed(node, Input::Deactivate { flow: flow.id().to_owned() });
        }
    }

    pub(super) fn fault(&mut self) {
        if self.calm {
            return;
        }
        if let Some((_, lasts)) = self.plan.outage {
            for node in 0..NODES {
                self.crash_node(node, lasts);
            }
            return;
        }
        let every = self.plan.fault_every.unwrap_or(MINUTE);
        let next = self.rng.range(1, 2 * every);
        self.after(next, Act::Fault);
        let agent = self.rng.range(0, self.agents.len() as i64 - 1) as usize;
        let leader = self.db.holder.filter(|&node| self.nodes[node].leads());
        match self.rng.range(0, 21) {
            0..=2 => {
                if let Some(node) = leader {
                    let down = self.rng.range(1, 120) * SECOND;
                    self.crash_node(node, down);
                }
            }
            // It wakes up and goes on as if nothing had happened.
            3..=5 => {
                if let Some(node) = leader {
                    self.nodes[node].frozen_until = self.now + self.rng.range(1, 600) * SECOND;
                }
            }
            6 => {
                let down = self.rng.range(10, 180) * SECOND;
                for node in 0..NODES {
                    self.crash_node(node, down);
                }
            }
            7 | 8 => {
                if let Some(node) = leader {
                    self.hand_off(node);
                }
            }
            9 => {
                let node = self.rng.range(0, NODES as i64 - 1) as usize;
                let down = self.rng.range(1, 120) * SECOND;
                self.crash_node(node, down);
            }
            10..=12 => self.crash_agent(agent),
            13 | 14 => {
                let lasts = self.rng.range(1, 600) * SECOND;
                self.freeze_agent(agent, lasts);
            }
            // Acknowledgements of renewals crawl, then nothing the agent sends gets through while the late
            // acknowledgements still arrive: an agent that counted its lease from an acknowledgement's arrival instead
            // of its renewal's sending would run on past the core's margin.
            20 | 21 => {
                let agent = self.busiest_agent();
                self.agents[agent].slow_acks_until = self.now + self.rng.range(2, 5) * MINUTE;
                let mute = self.rng.range(60, 180) * SECOND;
                let lasts = self.rng.range(5, 20) * MINUTE;
                self.after(mute, Act::Mute { agent, lasts });
            }
            _ => {
                let lasts =
                    if self.rng.chance(40) { self.rng.range(1, 20) * MINUTE } else { self.rng.range(1, 90) * SECOND };
                self.cut_agent(agent, lasts);
            }
        }
    }
}
