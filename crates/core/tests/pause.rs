//! Pausing a flow's schedule and resuming it.
#![allow(clippy::unwrap_used)]

mod bench;

use bench::*;
use ostro_core::fact::{Fact, Feature, RunEnd, Trigger};
use ostro_core::ir::Flow;
use ostro_core::leader::{Input, Refusal, Reply};
use ostro_core::schedule::Schedule;
use ostro_core::state::State;
use serde_json::{Value as Json, json};

/// Flow `f`, due every `every` from `T0`, which makes up for a thousand hours unless `extra` says otherwise.
fn due_every(every: i64, version: &str, extra: Json) -> Flow {
    let base = json!({"version": version, "schedule": Schedule::Every { ms: every, anchor: T0, interval: false },
                      "catch_up": {"all": {"window_ms": 1000 * HOUR}}, "max_active_runs": 100});
    flow(vec![task("a", json!({}))], merge(base, &extra))
}

fn hourly(version: &str) -> Flow {
    due_every(HOUR, version, json!({}))
}

fn set(paused: bool) -> Input {
    Input::SetPaused { flow: "f".into(), paused }
}

/// With the feature enabled.
fn with(flow: Flow) -> Bench {
    let mut bench = Bench::with(flow);
    bench.send(Input::EnableFeature { name: "schedule-pause".into() });
    bench
}

fn paused(bench: &Bench) -> bool {
    bench.leader.state().flows()["f"].paused
}

/// The keys of the runs the schedule created, and how many due times it handled.
fn scheduled(bench: &Bench) -> (Vec<&str>, usize) {
    let keys = bench.journal.iter().filter_map(|fact| match fact {
        Fact::RunCreated { key, trigger: Trigger::Schedule, .. } => Some(key.as_str()),
        _ => None,
    });
    (keys.collect(), bench.journal.iter().filter(|fact| matches!(fact, Fact::Fired { .. })).count())
}

#[test]
fn a_pause_is_refused_while_its_feature_is_off() {
    let mut bench = Bench::with(hourly("1"));
    for paused in [true, false] {
        assert_eq!(bench.send(set(paused)).reply, Reply::Refused(Refusal::FeatureOff(Feature::SchedulePause)));
        assert!(bench.out.facts.is_empty(), "{:?}", bench.out.facts);
    }
    bench.wait_until(T0 + HOUR);
    assert_eq!(scheduled(&bench).0, ["2026-01-01T01:00:00Z"], "the schedule goes on");
}

#[test]
fn a_flow_nobody_published_cannot_be_paused() {
    let mut bench = Bench::new();
    bench.send(Input::EnableFeature { name: "schedule-pause".into() });
    assert_eq!(bench.send(set(true)).reply, Reply::Refused(Refusal::UnknownFlow));
    assert!(bench.out.facts.is_empty());
}

#[test]
fn a_paused_schedule_creates_nothing_and_goes_on_with_the_first_due_time_after_the_resume() {
    for catch_up in [json!({"all": {"window_ms": 1000 * HOUR}}), json!("latest"), json!("none")] {
        let mut bench = with(due_every(HOUR, "1", json!({"catch_up": catch_up})));
        bench.wait_until(T0 + HOUR + 30 * MINUTE);
        assert_eq!(bench.send(set(true)).reply, Reply::Done);
        assert_eq!(bench.facts(), ["schedule_paused"]);
        let before = (vec!["2026-01-01T01:00:00Z"], 1);
        bench.wait_until(T0 + 5 * HOUR + 30 * MINUTE);
        assert_eq!(scheduled(&bench), before, "{catch_up}: while paused");
        assert_eq!(bench.send(set(false)).reply, Reply::Done);
        assert_eq!(bench.facts(), ["schedule_paused"], "{catch_up}: nothing is made up for at the resume");
        bench.wait_until(T0 + 6 * HOUR - 1);
        assert_eq!(scheduled(&bench), before, "{catch_up}: before the next due time");
        bench.wait_until(T0 + 7 * HOUR);
        let after = vec!["2026-01-01T01:00:00Z", "2026-01-01T06:00:00Z", "2026-01-01T07:00:00Z"];
        assert_eq!(scheduled(&bench), (after, 3), "{catch_up}: after the resume");
    }
}

/// A due time belongs to the pause up to the instant of the resume, that instant included.
#[test]
fn a_resume_at_a_due_time_does_not_make_up_for_that_one() {
    let mut bench = with(hourly("1"));
    bench.send(set(true));
    bench.wait_until(T0 + 2 * HOUR);
    bench.send(set(false));
    bench.wait_until(T0 + 3 * HOUR);
    assert_eq!(scheduled(&bench), (vec!["2026-01-01T03:00:00Z"], 1));
}

/// A pause takes effect when it is decided. A leader that catches up needs several decisions, and what is left of the
/// backlog then is never created: not while paused, and not by the resume.
#[test]
fn a_pause_during_a_catch_up_stops_the_rest_of_it_for_good() {
    for ticks in 0..3 {
        let mut bench = with(due_every(MINUTE, "1", json!({})));
        bench.now = T0 + 10 * HOUR + 30 * SECOND; // 600 due times are waiting
        for _ in 0..ticks {
            bench.send(Input::Tick);
        }
        let created = scheduled(&bench).0.len();
        assert!(if ticks == 0 { created == 0 } else { (1..600).contains(&created) }, "{created} after {ticks} ticks");
        bench.send(set(true));
        assert!(paused(&bench));
        bench.wait_until(T0 + 11 * HOUR + 30 * SECOND);
        assert_eq!(scheduled(&bench).0.len(), created, "paused after {ticks} ticks");
        bench.send(set(false));
        bench.wait_until(T0 + 11 * HOUR + MINUTE - 1);
        assert_eq!(scheduled(&bench).0.len(), created, "resumed after {ticks} ticks");
        bench.wait_until(T0 + 11 * HOUR + MINUTE);
        let keys = scheduled(&bench).0;
        assert_eq!((keys.len(), keys[created]), (created + 1, "2026-01-01T11:01:00Z"), "after {ticks} ticks");
    }
}

/// Both orders at one due time: with the wakeup taken first its run is created; with the pause decided first it is not,
/// and the resume does not make up for it.
#[test]
fn a_pause_at_a_due_time_comes_after_its_run_if_the_wakeup_was_taken() {
    let mut bench = with(hourly("1"));
    bench.wait_until(T0 + HOUR);
    bench.send(set(true));
    assert_eq!(scheduled(&bench), (vec!["2026-01-01T01:00:00Z"], 1));
    let mut bench = with(hourly("1"));
    bench.now = T0 + HOUR;
    bench.send(set(true));
    bench.wait_until(T0 + HOUR + 1);
    bench.send(set(false));
    bench.wait_until(T0 + 2 * HOUR);
    assert_eq!(scheduled(&bench), (vec!["2026-01-01T02:00:00Z"], 1));
}

#[test]
fn publishing_a_flow_again_leaves_it_paused() {
    let mut bench = with(hourly("1"));
    bench.send(set(true));
    for (n, version) in [hourly("1"), hourly("2"), due_every(MINUTE, "3", json!({}))].into_iter().enumerate() {
        let current = version.version().to_owned();
        bench.send(Input::PutFlow(version));
        assert_eq!(bench.leader.state().flows()["f"].current, Some(current));
        assert!(paused(&bench), "after publishing {n}");
        bench.wait_until(bench.now + 3 * HOUR);
        assert_eq!(scheduled(&bench), (vec![], 0), "after publishing {n}");
    }
    bench.wait_until(T0 + 10 * HOUR + 30 * SECOND);
    bench.send(set(false));
    bench.wait_until(bench.now + MINUTE);
    assert_eq!(scheduled(&bench), (vec!["2026-01-01T10:01:00Z"], 1), "by the latest version's schedule");
}

#[test]
fn a_pause_and_the_flows_activity_do_not_touch_each_other() {
    let mut bench = with(hourly("1"));
    bench.send(set(true));
    bench.send(Input::Deactivate { flow: "f".into() });
    assert!(paused(&bench));
    bench.send(Input::PutFlow(hourly("1")));
    assert!(paused(&bench) && bench.leader.state().flows()["f"].active);
    bench.wait_until(T0 + 3 * HOUR);
    assert_eq!(scheduled(&bench), (vec![], 0));

    // Resumed while it is inactive, it creates runs only once it is active again; and paused then, not even so.
    bench.send(Input::Deactivate { flow: "f".into() });
    assert_eq!(bench.send(set(false)).reply, Reply::Done);
    bench.wait_until(T0 + 5 * HOUR);
    assert_eq!(scheduled(&bench), (vec![], 0));
    assert_eq!(bench.send(set(true)).reply, Reply::Done);
    bench.send(Input::PutFlow(hourly("1")));
    bench.wait_until(T0 + 7 * HOUR);
    assert_eq!(scheduled(&bench), (vec![], 0));
    bench.send(set(false));
    bench.wait_until(T0 + 8 * HOUR);
    assert_eq!(scheduled(&bench), (vec!["2026-01-01T08:00:00Z"], 1));
}

#[test]
fn everything_but_the_schedule_goes_on_while_paused() {
    let retried = json!({"retry": {"max_attempts": 2, "delay_ms": HOUR, "backoff": 1.0, "max_delay_ms": HOUR}});
    let schedule = Schedule::Every { ms: HOUR, anchor: T0, interval: false };
    let mut bench = with(flow(vec![task("a", retried)], json!({"schedule": schedule, "max_active_runs": 1})));
    let running = bench.trigger("running");
    let queued = bench.trigger("queued");
    bench.start("a");
    bench.send(set(true));
    let (agent, token) = bench.token("a");
    bench.send(Input::Result { agent, token, outcome: failed() });
    bench.wait_until(T0 + 2 * HOUR);
    bench.run("a", ok()); // the retry
    assert_eq!(bench.end(running), Some(RunEnd::Succeeded));
    bench.run("a", ok()); // the queued one started
    assert_eq!(bench.end(queued), Some(RunEnd::Succeeded));
    let manual = bench.trigger("while paused");
    bench.run("a", ok());
    assert_eq!(bench.end(manual), Some(RunEnd::Succeeded));
    assert_eq!(scheduled(&bench), (vec![], 0));
}

#[test]
fn asking_for_the_state_it_is_in_records_nothing() {
    let mut bench = with(hourly("1"));
    for (paused, facts) in [(false, 0), (true, 1), (true, 0), (false, 1), (false, 0)] {
        assert_eq!(bench.send(set(paused)).reply, Reply::Done);
        assert_eq!(bench.out.facts.len(), facts, "{paused}");
    }
}

#[test]
fn a_fact_that_changes_no_pause_or_names_no_flow_is_not_folded() {
    let fact = |paused| Fact::SchedulePaused { at: T0, flow: "f".into(), paused };
    let mut state = State::default();
    assert!(state.fold(&fact(true)).is_err(), "an unknown flow");
    state.fold(&Fact::FlowRegistered { at: T0, flow: hourly("1") }).unwrap();
    for paused in [false, true] {
        let before = state.clone();
        assert!(state.fold(&fact(paused)).is_err(), "{paused} again");
        assert_eq!(state, before);
        state.fold(&fact(!paused)).unwrap();
    }
}

#[test]
fn a_new_leader_keeps_a_pause_and_goes_on_after_a_resume() {
    let mut bench = with(hourly("1"));
    bench.send(set(true));
    bench.wait_until(T0 + 2 * HOUR + 30 * MINUTE);
    bench.take_over_by_fold();
    bench.send(Input::Tick);
    bench.wait_until(T0 + 4 * HOUR + 30 * MINUTE);
    assert_eq!(scheduled(&bench), (vec![], 0));
    bench.send(set(false));
    bench.now = T0 + 6 * HOUR + 30 * MINUTE;
    bench.take_over_from_snapshot();
    bench.wait_until(bench.now);
    let missed = vec!["2026-01-01T05:00:00Z", "2026-01-01T06:00:00Z"];
    assert_eq!(scheduled(&bench), (missed, 2), "the time without a leader is made up for, the pause is not");
}
