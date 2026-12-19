//! Agents connecting and going away. Agents are not journaled: after a takeover each announces itself again,
//! with every attempt it has, and the leader reconciles that list with the journal.

use std::collections::BTreeSet;

use super::{Agent, Effect, Leader, Phase};
use crate::fact::{Fact, Token};
use crate::model::RunId;
use crate::state::TaskState;

impl Leader {
    pub(super) fn agent_up(&mut self, agent: String, pool: String, capacity: u32, attempts: &[(Token, Phase)]) {
        self.agents.insert(agent.clone(), Agent { pool, capacity, connected: true });
        let mut reported = BTreeSet::new();
        for &(token, phase) in attempts {
            let current = self.state.task(token.run, token.task).filter(|entry| {
                entry.token == Some(token) && entry.agent.as_deref() == Some(&agent) && entry.state.holds()
            });
            let current = current.map(|entry| entry.state);
            match current {
                Some(TaskState::Cancelling) => self.effect(Effect::Kill { agent: agent.clone(), token }),
                Some(_) => {}
                // A prepared attempt never ran: abandoning it is enough.
                None if phase == Phase::Prepared => self.effect(Effect::Abandon { agent: agent.clone(), token }),
                None => self.effect(Effect::Kill { agent: agent.clone(), token }),
            }
            if current.is_some() {
                reported.insert((token.run, token.task));
            }
        }
        let held = self.state.held_by().get(&agent).cloned().unwrap_or_default();
        for (run, task) in held.difference(&reported).copied() {
            let Some(entry) = self.state.task(run, task) else { continue };
            match (entry.state, entry.token) {
                // The assignment may have been lost on the way.
                (TaskState::Assigned, Some(token)) => self.send_assign(agent.clone(), token),
                _ => self.lost(run, task),
            }
        }
    }

    pub(super) fn agent_gone(&mut self, agent: &str) {
        self.agents.remove(agent);
        let held = self.state.held_by().get(agent).cloned().unwrap_or_default();
        for (run, task) in held {
            self.lost(run, task);
        }
    }

    /// The attempt is confirmed gone with its worker.
    fn lost(&mut self, run: RunId, task: u16) {
        let Some(state) = self.state.task(run, task).map(|entry| entry.state) else { return };
        self.deadlines.remove(&(run, task));
        match state {
            TaskState::Assigned => self.emit(Fact::AssignmentAbandoned { at: self.now, run, task }),
            TaskState::Running => self.infra_failure(run, task),
            TaskState::Cancelling => {
                self.emit(Fact::TaskCancelled { at: self.now, run, task });
                self.settled(run, task);
            }
            _ => {}
        }
    }
}
