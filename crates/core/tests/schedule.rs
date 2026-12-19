//! What `Schedule` accepts, and the bounds of the calendar it works in.

use ostro_core::schedule::{Planned, Schedule, TIMES};

const HOUR: i64 = 3_600_000;
/// 2026-01-01T00:00:00Z
const T0: i64 = 1_767_225_600_000;

fn planned(at: i64) -> Planned {
    Planned { at, logical: at - HOUR, interval_start: at - HOUR, interval_end: at }
}

#[test]
fn a_custom_timetable_is_followed_in_order_and_refused_out_of_order() {
    let runs = vec![planned(T0 + HOUR), planned(T0 + 5 * HOUR)];
    let schedule = Schedule::Dates { runs: runs.clone() };
    assert_eq!(schedule.after(T0 + HOUR), Some(T0 + 5 * HOUR));
    assert_eq!(schedule.after(T0 + 5 * HOUR), None);
    assert_eq!(schedule.at_or_before(T0 + HOUR - 1), None, "before the first date");
    assert_eq!(schedule.at_or_before(T0 + HOUR), Some(T0 + HOUR), "at a date");
    assert_eq!(schedule.at_or_before(T0 + 4 * HOUR), Some(T0 + HOUR), "between two dates");
    assert_eq!(schedule.at_or_before(T0 + 9 * HOUR), Some(T0 + 5 * HOUR), "after the last");
    assert!(Schedule::Dates { runs: runs.into_iter().rev().collect() }.validate().is_err());
}

#[test]
fn a_schedule_cannot_leave_the_calendar() {
    let every = |ms, anchor| Schedule::Every { ms, anchor, interval: true };
    assert!(every(i64::MAX, 0).validate().is_err());
    assert!(every(1000, i64::MIN).validate().is_err());
    assert!(Schedule::Dates { runs: vec![planned(i64::MAX)] }.validate().is_err());
    let yearly = Schedule::Cron { expression: "0 0 1 1 *".into(), tz: "UTC".into(), interval: false };
    assert_eq!(yearly.after(*TIMES.end()), None, "dates end before the calendar does");
}
