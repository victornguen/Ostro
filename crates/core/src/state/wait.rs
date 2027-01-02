//! Why a ready task is not handed out. Dispatch itself decides by [`State::block`], so what a view shows is what held
//! the task back, not a second opinion.

use std::collections::{BTreeMap, BTreeSet};

use super::{Limit, State};
use crate::ir::LimitUse;
use crate::model::RunId;

/// What keeps a ready task from being handed out while an agent of its pool has room.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Block {
    /// The run has `max_active_tasks` holding slots.
    RunFull {
        active: u32,
        most: u32,
    },
    /// No connected agent of the task's pool has this feature, which the task needs. Two names joined by ` and ` where
    /// each is had by an agent and both by none.
    FeatureMissing {
        feature: String,
    },
    /// Nobody created the limit.
    LimitMissing {
        limit: String,
    },
    /// The task never fits this capacity.
    LimitTooSmall {
        limit: String,
        capacity: u32,
        weight: u32,
    },
    LimitFull {
        limit: String,
        held: u32,
        capacity: u32,
        weight: u32,
    },
    /// Enough is free, but a task ahead of this one in the pass reserved the limit.
    LimitKept {
        limit: String,
    },
}

/// What is known of the agents that may take a task: those of its pool that have what it needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Room {
    /// The leader could not be asked.
    Unknown,
    /// None is connected with room.
    Full,
    /// Agents of the pool are connected, and none of them has what the task needs.
    Lacking,
    /// One is connected with room.
    Free,
}

/// What a walk of [`State::blocks`] handed out so far, which the state does not count.
#[derive(Default)]
struct Given<'a> {
    /// Tasks by run.
    active: BTreeMap<RunId, u32>,
    /// Weight by limit.
    held: BTreeMap<&'a str, u32>,
}

impl State {
    /// What keeps this ready task from being handed out, if anything: the first reason, with the limits in the
    /// task's order. `reserved` holds the limits that tasks ahead of it in the pass wait for. Every limit this task
    /// lacks room in joins them, so that no task behind it takes that limit and a heavy task is not starved by a
    /// stream of light ones. `None` too for a task the state does not have.
    pub fn block(&self, run: RunId, task: u16, reserved: &mut BTreeSet<String>) -> Option<Block> {
        self.judge(run, task, reserved, &Given::default())
    }

    /// [`State::block`] as if `given` were counted in the state.
    fn judge(&self, run: RunId, task: u16, reserved: &mut BTreeSet<String>, given: &Given<'_>) -> Option<Block> {
        let (flow, row) = (self.flow_of(run)?, self.run(run)?);
        let limits = &flow.task(task)?.limits;
        let most = flow.ir().max_active_tasks;
        let active = row.active.saturating_add(given.active.get(&run).copied().unwrap_or(0));
        if active >= most {
            return Some(Block::RunFull { active, most });
        }
        // A limit nobody created makes the task wait, without holding up others: it reserves nothing.
        if let Some(missing) = limits.iter().find(|limit| !self.limits.contains_key(&limit.name)) {
            return Some(Block::LimitMissing { limit: missing.name.clone() });
        }
        let mut first = None;
        for LimitUse { name, weight } in limits {
            let Some(&Limit { capacity, held }) = self.limits.get(name) else { continue };
            let held = held.saturating_add(given.held.get(name.as_str()).copied().unwrap_or(0));
            let full = capacity.saturating_sub(held) < *weight;
            let kept = reserved.contains(name);
            if !full && !kept {
                continue;
            }
            // A task that can never fit reserves nothing, or it would block the limit for good.
            if !kept && *weight <= capacity {
                reserved.insert(name.clone());
            }
            first.get_or_insert_with(|| {
                let (limit, weight) = (name.clone(), *weight);
                if weight > capacity {
                    Block::LimitTooSmall { limit, capacity, weight }
                } else if full {
                    Block::LimitFull { limit, held, capacity, weight }
                } else {
                    Block::LimitKept { limit }
                }
            });
        }
        first
    }

    /// What a dispatch pass over this state would hold back. `room` tells of the agents that a pool has for the tasks
    /// that need these features, or need none.
    ///
    /// Tasks with room are judged as dispatch judges them, as if the agents had room for all of them, with one set of
    /// reservations for the pass. What the pass hands out on its way takes its slots from the tasks behind it. Dispatch
    /// passes over the others: they reserve nothing, and only what the state alone says holds them back, never
    /// [`Block::LimitKept`]. A feature that no agent has comes before that: no limit that gets free helps such a task.
    pub fn blocks(&self, room: impl Fn(&str, &'static [&'static str]) -> Room) -> BTreeMap<(RunId, u16), Block> {
        let mut given = Given::default();
        let mut reserved = BTreeSet::new();
        let mut blocks = BTreeMap::new();
        for (pool, queue) in &self.ready {
            for &(_, run, task) in queue {
                let needs = self.flow_of(run).map_or(&[][..], |flow| flow.needs(task));
                let lacking = |needs| room(pool, needs) == Room::Lacking;
                let room = room(pool, needs);
                let block = match room {
                    Room::Lacking if !needs.is_empty() => {
                        let one = needs.iter().find(|feature| lacking(std::slice::from_ref(*feature)));
                        let feature = one.map_or_else(|| needs.join(" and "), |&feature| feature.to_owned());
                        Some(Block::FeatureMissing { feature })
                    }
                    Room::Free => self.judge(run, task, &mut reserved, &given),
                    _ => self.block(run, task, &mut BTreeSet::new()),
                };
                match block {
                    Some(block) => drop(blocks.insert((run, task), block)),
                    None if room == Room::Free => self.give(run, task, &mut given),
                    None => {}
                }
            }
        }
        blocks
    }

    /// Counts the slots this task takes once it is handed out.
    fn give<'a>(&'a self, run: RunId, task: u16, given: &mut Given<'a>) {
        *given.active.entry(run).or_default() += 1;
        for limit in self.flow_of(run).and_then(|flow| flow.task(task)).map_or(&[][..], |spec| &spec.limits) {
            let held = given.held.entry(&limit.name).or_default();
            *held = held.saturating_add(limit.weight);
        }
    }
}
