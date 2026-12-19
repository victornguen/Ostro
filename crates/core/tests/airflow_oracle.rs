//! The ported cron rules against answers recorded from Airflow's own code (`python/oracle`).

use ostro_core::schedule::Schedule;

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
