//! Agents connecting and going away. Agents are not journaled: after a takeover each announces itself again,
//! with every attempt it has, and the leader reconciles that list with the journal.

use std::collections::BTreeSet;

use super::{Agent, Carry, Effect, Leader, Phase};
use crate::fact::{Fact, Token};
use crate::state::TaskState;

impl Leader {
    pub(super) fn agent_up(&mut self, agent: String, pool: String, capacity: u32, attempts: &[(Token, Phase)]) {
        self.agents.insert(agent.clone(), Agent { pool, capacity, connected: true, since: self.now });
        let mut reported = BTreeSet::new();
        for &(token, phase) in attempts {
            let current = self.state.task(token.run, token.task).filter(|entry| {
                entry.token == Some(token) && entry.agent.as_deref() == Some(&agent) && entry.state.holds()
            });
            let current = current.map(|entry| entry.state);
            match current {
                Some(TaskState::Cancelling) => self.effect(Effect::Kill { agent: agent.clone(), token }),
                // Started, though the journal lost its start: its code may run, so it keeps its slot for a lease
                // from now and then ends as an abandoned assignment.
                Some(TaskState::Assigned) if phase != Phase::Prepared => {
                    self.effect(Effect::Kill { agent: agent.clone(), token });
                    self.set_lease(token.run, token.task, self.now);
                }
                Some(_) => {}
                // A prepared attempt never ran: abandoning it is enough.
                None if phase == Phase::Prepared => self.effect(Effect::Abandon { agent: agent.clone(), token }),
                None => self.effect(Effect::Kill { agent: agent.clone(), token }),
            }
            if current.is_some() {
                reported.insert((token.run, token.task));
            }
        }
        // Left out of the list proves nothing: the list may be older than the attempt, or a copy. Only a confirmed
        // death or the attempt's own deadline ends it.
        let held = self.state.held_by().get(&agent).cloned().unwrap_or_default();
        for (run, task) in held.difference(&reported).copied() {
            let Some(entry) = self.state.task(run, task) else { continue };
            let Some(token) = entry.token else { continue };
            match entry.state {
                // The assignment may have been lost on the way.
                TaskState::Assigned => self.send_assign(agent.clone(), token),
                TaskState::Cancelling => self.effect(Effect::Kill { agent: agent.clone(), token }),
                _ => {}
            }
        }
    }

    pub(super) fn agent_gone(&mut self, agent: &str) {
        self.agents.remove(agent);
        let held = self.state.held_by().get(agent).cloned().unwrap_or_default();
        for (run, task) in held {
            let Some(token) = self.state.task(run, task).and_then(|entry| entry.token) else { continue };
            if self.room() {
                self.lost(token);
            } else {
                self.carry.push_back(Carry::Lost(token));
            }
        }
    }

    /// The attempt is confirmed gone with its worker.
    pub(super) fn lost(&mut self, token: Token) {
        let (run, task) = (token.run, token.task);
        let Some(entry) = self.state.task(run, task).filter(|entry| entry.token == Some(token)) else { return };
        let state = entry.state;
        self.deadlines.remove(&(run, task));
        match state {
            TaskState::Assigned => self.emit(Fact::AssignmentAbandoned { at: self.now, run, task }),
            TaskState::Running => {
                self.infra_failure(run, task, String::new());
                self.settled(run, task);
            }
            TaskState::Cancelling => {
                self.emit(Fact::TaskCancelled { at: self.now, run, task });
                self.settled(run, task);
            }
            _ => {}
        }
    }
}
