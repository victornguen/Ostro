//! Why a ready task is not handed out. Dispatch itself decides by [`State::block`], so what a view shows is what held
//! the task back, not a second opinion.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use super::{Limit, State, TaskState};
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

impl State {
    /// What keeps this ready task from being handed out, if anything: the first reason, with the limits in the
    /// task's order. `reserved` holds the limits that tasks ahead of it in the pass wait for. Every limit this task
    /// lacks room in joins them, so that no task behind it takes that limit and a heavy task is not starved by a
    /// stream of light ones. `None` too for a task the state does not have.
    pub fn block(&self, run: RunId, task: u16, reserved: &mut BTreeSet<String>) -> Option<Block> {
        let (flow, row) = (self.flow_of(run)?, self.run(run)?);
        let limits = &flow.task(task)?.limits;
        let most = flow.ir().max_active_tasks;
        if row.active >= most {
            return Some(Block::RunFull { active: row.active, most });
        }
        // A limit nobody created makes the task wait, without holding up others: it reserves nothing.
        if let Some(missing) = limits.iter().find(|limit| !self.limits.contains_key(&limit.name)) {
            return Some(Block::LimitMissing { limit: missing.name.clone() });
        }
        let mut first = None;
        for LimitUse { name, weight } in limits {
            let Some(&Limit { capacity, held }) = self.limits.get(name) else { continue };
            let full = capacity.saturating_sub(held) < *weight;
            if !full && !reserved.contains(name) {
                continue;
            }
            let (limit, weight) = (name.clone(), *weight);
            // A task that can never fit reserves nothing, or it would block the limit for good.
            if weight <= capacity {
                reserved.insert(name.clone());
            }
            first.get_or_insert(if weight > capacity {
                Block::LimitTooSmall { limit, capacity, weight }
            } else if full {
                Block::LimitFull { limit, held, capacity, weight }
            } else {
                Block::LimitKept { limit }
            });
        }
        first
    }

    /// What a dispatch pass over this state would hold back. `room` says whether a pool has a connected agent with
    /// room, `None` when that is not known.
    ///
    /// A pool with room is walked as dispatch walks it, as if its agents had room for all of it, with one set of
    /// reservations for the pass. What the pass hands out on its way takes its slots from the tasks behind it. A pool
    /// without room, or of which nothing is known, is not walked by dispatch: its tasks reserve nothing, and only
    /// what the state alone says holds them back, never [`Block::LimitKept`].
    pub fn blocks(&self, room: impl Fn(&str) -> Option<bool>) -> BTreeMap<(RunId, u16), Block> {
        // Copied only when something fits, which is never so right after a pass.
        let mut state = Cow::Borrowed(self);
        let mut reserved = BTreeSet::new();
        let mut blocks = BTreeMap::new();
        for (pool, queue) in &self.ready {
            let walked = room(pool) == Some(true);
            for &(_, run, task) in queue {
                let block = if walked {
                    state.block(run, task, &mut reserved)
                } else {
                    self.block(run, task, &mut BTreeSet::new())
                };
                match block {
                    Some(block) => drop(blocks.insert((run, task), block)),
                    None if walked => state.to_mut().set_task(run, task, |t| t.state = TaskState::Assigned),
                    None => {}
                }
            }
        }
        blocks
    }
}
