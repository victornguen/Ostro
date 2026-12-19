//! Every index the state keeps, counted again from the task and run entries alone. The leader and a replica
//! maintain those indexes with the same code, so comparing them with each other cannot find a miscount; this can.

use std::collections::{BTreeMap, BTreeSet};

use ostro_core::model::RunId;
use ostro_core::state::{Place, RunState, State};

#[derive(Debug, Default, PartialEq)]
pub struct Derived {
    /// Weight held per known limit.
    pub held: BTreeMap<String, u32>,
    /// `(open, active)` per run.
    pub runs: BTreeMap<RunId, (u32, u32)>,
    pub ready: BTreeMap<String, BTreeSet<Place>>,
    pub held_by: BTreeMap<String, BTreeSet<(RunId, u16)>>,
    pub queued: BTreeMap<String, BTreeSet<RunId>>,
    pub running: BTreeMap<String, BTreeSet<RunId>>,
}

pub fn recount(state: &State) -> Derived {
    let mut derived = Derived::default();
    for name in state.limits().keys() {
        derived.held.insert(name.clone(), 0);
    }
    for name in state.flows().keys() {
        derived.queued.insert(name.clone(), BTreeSet::new());
        derived.running.insert(name.clone(), BTreeSet::new());
    }
    for (&id, run) in state.runs() {
        let flow = state.flow_of(id).unwrap();
        match run.state {
            RunState::Queued => drop(derived.queued.get_mut(&run.flow).unwrap().insert(id)),
            // A queued run that was cancelled never started and counts nowhere.
            _ if run.started_at.is_some() => drop(derived.running.get_mut(&run.flow).unwrap().insert(id)),
            _ => {}
        }
        let (mut open, mut active) = (0, 0);
        for (position, task) in (0u16..).zip(&run.tasks) {
            open += u32::from(!task.state.is_final());
            if task.state == ostro_core::state::TaskState::Ready {
                let place = (task.ready_at.unwrap(), id, position);
                derived.ready.entry(flow.ir().pool.clone()).or_default().insert(place);
            }
            if !task.state.holds() {
                continue;
            }
            active += 1;
            for limit in &flow.task(position).unwrap().limits {
                if let Some(held) = derived.held.get_mut(&limit.name) {
                    *held += limit.weight;
                }
            }
            derived.held_by.entry(task.agent.clone().unwrap()).or_default().insert((id, position));
        }
        derived.runs.insert(id, (open, active));
    }
    derived
}

/// The stored indexes equal the recount.
pub fn check(state: &State) -> Derived {
    let derived = recount(state);
    let stored = Derived {
        held: state.limits().iter().map(|(name, limit)| (name.clone(), limit.held)).collect(),
        runs: state.runs().iter().map(|(&id, run)| (id, (run.open, run.active))).collect(),
        ready: state.ready().clone(),
        held_by: state.held_by().clone(),
        queued: state.flows().iter().map(|(name, entry)| (name.clone(), entry.queued.clone())).collect(),
        running: state.flows().iter().map(|(name, entry)| (name.clone(), entry.running.clone())).collect(),
    };
    assert_eq!(stored, derived, "a stored index differs from its recount");
    for (&id, run) in state.runs() {
        assert_eq!(state.flows()[&run.flow].keys.get(&run.key), Some(&id), "run {id} does not hold its key");
    }
    for (_, flow, key) in state.finished_keys() {
        let run = state.flows()[flow].keys[key];
        assert!(state.run(run).is_none(), "the key {key} of a finished run belongs to run {run}, which is live");
    }
    for (name, entry) in state.flows() {
        let live = state.runs().values().filter(|run| &run.flow == name).count();
        let finished = state.finished_keys().iter().filter(|(_, flow, _)| flow == name).count();
        assert_eq!(entry.keys.len(), live + finished, "flow {name} keeps keys of no run");
    }
    derived
}
