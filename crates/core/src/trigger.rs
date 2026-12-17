//! Airflow's trigger rules. Ported from `TriggerRuleDep` in Apache Airflow 3.4.1 (Apache-2.0) and checked
//! against answers recorded from it: `tests/fixtures/trigger_rules.json`.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerRule {
    #[default]
    AllSuccess,
    AllFailed,
    AllDone,
    AllDoneMinOneSuccess,
    AllDoneSetupSuccess,
    AllSkipped,
    OneSuccess,
    OneFailed,
    OneDone,
    NoneFailed,
    NoneFailedMinOneSuccess,
    NoneSkipped,
    Always,
}

/// How many direct upstream task instances are in each final state.
#[derive(Debug, Clone, Copy, Default)]
pub struct Upstream {
    pub total: usize,
    pub success: usize,
    pub failed: usize,
    pub skipped: usize,
    pub upstream_failed: usize,
    pub setups: usize,
    pub setups_success: usize,
    pub setups_skipped: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Wait,
    Run,
    Skip,
    UpstreamFailed,
}

impl TriggerRule {
    pub fn decide(self, up: Upstream) -> Verdict {
        use Verdict::{Run, Skip, UpstreamFailed, Wait};
        if up.total == 0 || self == Self::Always {
            return Run;
        }
        let broken = up.failed + up.upstream_failed;
        let done = up.success + up.skipped + broken == up.total;
        let when = |ready: bool| if ready { Run } else { Wait };
        match self {
            Self::Always => Run,
            Self::AllSuccess if broken > 0 => UpstreamFailed,
            Self::AllSuccess if up.skipped > 0 => Skip,
            Self::AllSuccess => when(up.success == up.total),
            Self::AllFailed if up.success + up.skipped > 0 => Skip,
            Self::AllFailed => when(broken == up.total),
            Self::AllDone => when(done),
            Self::AllDoneMinOneSuccess if up.skipped > 0 => Skip,
            Self::AllDoneMinOneSuccess if done && up.success == 0 => UpstreamFailed,
            Self::AllDoneMinOneSuccess => when(done),
            Self::AllDoneSetupSuccess if done && up.setups > 0 && up.setups_skipped >= up.setups => Skip,
            Self::AllDoneSetupSuccess if done && up.setups > 0 && up.setups_success == 0 => UpstreamFailed,
            Self::AllDoneSetupSuccess => when(done),
            Self::AllSkipped if up.success + broken > 0 => Skip,
            Self::AllSkipped => when(up.skipped == up.total),
            Self::OneSuccess if up.success > 0 => Run,
            Self::OneSuccess if done && up.skipped == up.total => Skip,
            Self::OneSuccess if done => UpstreamFailed,
            Self::OneSuccess => Wait,
            Self::OneFailed if broken > 0 => Run,
            Self::OneFailed if done => Skip,
            Self::OneFailed => Wait,
            Self::OneDone if up.success + up.failed > 0 => Run,
            Self::OneDone if done => Skip,
            Self::OneDone => Wait,
            Self::NoneFailed if broken > 0 => UpstreamFailed,
            Self::NoneFailed => when(done),
            Self::NoneFailedMinOneSuccess if broken > 0 => UpstreamFailed,
            Self::NoneFailedMinOneSuccess if up.skipped == up.total => Skip,
            Self::NoneFailedMinOneSuccess => when(done),
            Self::NoneSkipped if up.skipped > 0 => Skip,
            Self::NoneSkipped => when(done),
        }
    }
}
