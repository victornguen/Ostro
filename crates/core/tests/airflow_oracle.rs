//! The ported rules against answers recorded from Airflow's own code (`python/oracle`).

use ostro_core::schedule::Schedule;
use ostro_core::trigger::{TriggerRule, Upstream, Verdict};

#[test]
fn trigger_rules_decide_what_airflow_decides() {
    type Case = (TriggerRule, usize, Vec<Option<String>>, Verdict);
    let cases: Vec<Case> = serde_json::from_str(include_str!("fixtures/trigger_rules.json")).unwrap();
    assert!(cases.len() > 700);
    let mut wrong = Vec::new();
    for (rule, setups, states, expected) in cases {
        let count = |from: &[Option<String>], name: &str| from.iter().filter(|s| s.as_deref() == Some(name)).count();
        let up = Upstream {
            total: states.len(),
            success: count(&states, "success"),
            failed: count(&states, "failed"),
            skipped: count(&states, "skipped"),
            upstream_failed: count(&states, "upstream_failed"),
            setups,
            setups_success: count(&states[..setups], "success"),
            setups_skipped: count(&states[..setups], "skipped"),
        };
        let got = rule.decide(up);
        if got != expected {
            wrong.push(format!("{rule:?} setups={setups} {states:?}: airflow {expected:?}, ours {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
}

#[test]
fn cron_fires_when_airflow_fires() {
    type Case = (String, String, i64, Vec<i64>, i64);
    let cases: Vec<Case> = serde_json::from_str(include_str!("fixtures/cron.json")).unwrap();
    assert!(cases.len() > 2000);
    let mut wrong = Vec::new();
    for (expression, tz, start, following, previous) in cases {
        let schedule = Schedule::Cron { expression, tz, interval: false };
        let mut at = start;
        let got: Vec<i64> = following.iter().map_while(|_| schedule.after(at).inspect(|&next| at = next)).collect();
        let before = schedule.at_or_before(start - 1);
        if got != following || before != Some(previous) {
            wrong.push(format!(
                "{schedule:?} from {start}: airflow {following:?} after {previous}, ours {got:?} after {before:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
}
