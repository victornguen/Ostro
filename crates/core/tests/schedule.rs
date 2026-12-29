//! What `Schedule` accepts, and the bounds of the calendar it works in.

use jiff::civil::Date;
use jiff::tz::TimeZone;
use jiff::{Timestamp, ToSpan};
use ostro_core::leader::scheduled_key;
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

fn cron(expression: &str, tz: &str) -> Schedule {
    Schedule::Cron { expression: expression.into(), tz: tz.into(), interval: false }
}

/// The partition that `text` names.
fn named(schedule: &Schedule, text: &str) -> Result<String, String> {
    schedule.due(text).map(scheduled_key)
}

#[test]
fn a_date_names_its_only_due_time_in_the_schedules_zone() {
    let day = "2026-12-17";
    let daily = Schedule::Every { ms: 24 * HOUR, anchor: T0 + 3 * HOUR, interval: false };
    let dates = Schedule::Dates { runs: vec![planned(T0), planned(T0 + 26 * HOUR)] };
    for (schedule, day, at) in [
        (cron("0 0 * * *", "Europe/Amsterdam"), day, "2026-12-16T23:00:00Z"),
        (cron("0 22 * * *", "America/New_York"), day, "2026-12-18T03:00:00Z"),
        (cron("0 6 * * *", "UTC"), day, "2026-12-17T06:00:00Z"),
        (daily, day, "2026-12-17T03:00:00Z"),
        (dates.clone(), "2026-01-01", "2026-01-01T00:00:00Z"),
        (dates, "2026-01-02", "2026-01-02T02:00:00Z"),
    ] {
        assert_eq!(named(&schedule, day), Ok(at.into()), "{schedule:?}");
        assert_eq!(named(&schedule, at), Ok(at.into()), "the time itself names the same run");
    }
}

#[test]
fn a_date_with_no_or_several_due_times_is_refused() {
    let refused = |schedule: &Schedule, day: &str, why: &str| assert_eq!(schedule.due(day), Err(why.into()));
    let mondays = cron("0 3 * * mon", "Europe/Amsterdam");
    let next = "no run is due on 2026-12-17 in Europe/Amsterdam; the next is due at 2026-12-21T02:00:00Z";
    refused(&mondays, "2026-12-17", next);
    let dates = Schedule::Dates { runs: vec![planned(T0)] };
    refused(&dates, "2025-12-31", "no run is due on 2025-12-31 in UTC; the next is due at 2026-01-01T00:00:00Z");
    refused(&dates, "2026-01-02", "no run is due on 2026-01-02 in UTC, nor later");

    let thrice = cron("0 6,12,18 * * *", "UTC");
    let several = "3 runs are due on 2026-12-17 in UTC: name one, such as 2026-12-17T06:00:00Z";
    refused(&thrice, "2026-12-17", several);
    assert_eq!(named(&thrice, "2026-12-17T06:00:00Z"), Ok("2026-12-17T06:00:00Z".into()), "what the words offer works");
}

#[test]
fn a_time_that_is_not_due_is_refused() {
    let schedule = cron("0 6 * * *", "UTC");
    for due in ["2026-12-17T06:00:00Z", "2026-12-17T06:00:00.000Z", "2026-12-17T09:00:00+03:00"] {
        assert_eq!(named(&schedule, due), Ok("2026-12-17T06:00:00Z".into()), "{due}");
    }
    // The last three are nearer to a due time than the milliseconds that times are kept in.
    for (text, next) in [
        ("2026-12-17T05:59:59.999Z", "2026-12-17T06:00:00Z"),
        ("2026-12-17T06:00:00.001Z", "2026-12-18T06:00:00Z"),
        ("2026-12-17T06:00:00+03:00", "2026-12-17T06:00:00Z"),
        ("2026-12-17T06:00:00.0001Z", "2026-12-18T06:00:00Z"),
        ("2026-12-17T05:59:59.9999Z", "2026-12-17T06:00:00Z"),
        ("1969-12-17T05:59:59.9999Z", "1969-12-17T06:00:00Z"),
    ] {
        assert_eq!(schedule.due(text), Err(format!("no run is due at {text}; the next is due at {next}")));
    }
    let over = Schedule::Dates { runs: vec![planned(T0)] };
    assert_eq!(over.due("2026-12-17T06:00:00Z"), Err("no run is due at 2026-12-17T06:00:00Z, nor later".into()));
}

#[test]
fn text_that_is_neither_a_date_nor_a_time_is_refused() {
    let schedule = cron("0 6 * * *", "UTC");
    // A time without its offset must not pass for the date it begins with.
    for text in
        ["", "today", "2026-12-17T06:00:00", "2026-12-17T06:00", "2026-12-17 06:00:00", "2026-12-32", "2026-02-29"]
            .into_iter()
            .chain([
                " 2026-12-17",
                "2026-12-17 ",
                "20261217",
                "2026-12",
                "17.12.2026",
                "1766000000",
                "2026-12-17T25:00:00Z",
            ])
    {
        let why = "is neither a date such as 2026-12-17 nor a time with its offset such as 2026-12-17T06:00:00Z";
        assert_eq!(schedule.due(text), Err(format!("`{text}` {why}")));
    }
}

#[test]
fn the_first_and_last_days_of_the_calendar_have_their_runs_and_no_day_beyond_does() {
    let (first, last) = ("0001-01-01", "9998-12-31");
    let midnight = cron("0 0 * * *", "UTC");
    assert_eq!(midnight.due(first), Ok(*TIMES.start()));
    assert_eq!(midnight.due("0001-01-01T00:00:00Z"), Ok(*TIMES.start()));
    let late = cron("59 23 * * *", "UTC");
    assert_eq!(late.due(last), Ok(*TIMES.end() - 59_999));
    assert_eq!(late.due("9998-12-31T23:59:00Z"), Ok(*TIMES.end() - 59_999));
    // The calendar ends in UTC. In a zone behind it, the evening of the last day is past the end; in one ahead of it,
    // the morning of the first is before the start.
    let evening = cron("0 22 * * *", "America/New_York");
    assert!(evening.due(first).is_ok());
    assert_eq!(evening.due(last), Err("no run is due on 9998-12-31 in America/New_York, nor later".into()));
    let morning = cron("0 3 * * *", "Asia/Kolkata");
    assert!(morning.due(first).is_err_and(|why| why.starts_with("no run is due on 0001-01-01 in Asia/Kolkata; ")));
    assert!(morning.due(last).is_ok());

    let every = Schedule::Every { ms: 24 * HOUR, anchor: T0, interval: false };
    for schedule in [midnight, evening, morning, every, Schedule::Dates { runs: vec![planned(T0)] }] {
        for beyond in ["-009999-01-01", "-009999-01-02", "0000-12-30", "9999-01-02", "9999-12-30", "9999-12-31"] {
            assert!(schedule.due(beyond).is_err_and(|why| why.starts_with("no run is due on ")), "{beyond}");
        }
        for beyond in
            ["-009999-01-02T02:00:00Z", "0000-12-31T00:00:00Z", "9999-01-01T00:00:00Z", "9999-12-30T21:00:00Z"]
        {
            assert!(schedule.due(beyond).is_err_and(|why| why.starts_with("no run is due at ")), "{beyond}");
        }
    }
}

/// Each day around a change of the clocks names exactly the times that a schedule running through them fires at.
/// Among them days without a midnight, a day that ends twice, one that was skipped, and a shift of half an hour.
#[test]
fn a_day_has_the_times_a_running_schedule_fires_at_when_the_clocks_change() {
    for (tz, change) in [
        ("America/New_York", "2026-03-08"),
        ("America/New_York", "2026-11-01"),
        ("Australia/Lord_Howe", "2026-04-05"),
        ("Australia/Lord_Howe", "2026-10-04"),
        ("America/Sao_Paulo", "2018-11-04"),
        ("America/Sao_Paulo", "2019-02-17"),
        ("America/St_Johns", "2006-10-29"),
        ("America/Nuuk", "2024-03-30"),
        ("Pacific/Apia", "2011-12-30"),
    ] {
        let zone = TimeZone::get(tz).unwrap();
        let change: Date = change.parse().unwrap();
        for expression in ["0 0 * * *", "30 1 * * *", "30 2 * * *", "30 23 * * *", "*/15 2 * * *", "0,1 0,23 * * *"]
            .into_iter()
            .chain(["15 1-3 * * *", "0 * * * *", "*/30 * * * *"])
        {
            let schedule = cron(expression, tz);
            // From days before, as a leader's cursor would.
            let from = zone.to_timestamp(change.checked_sub(4.days()).unwrap().at(12, 0, 0, 0)).unwrap();
            let fired: Vec<Timestamp> =
                std::iter::successors(schedule.after(from.as_millisecond()), |&at| schedule.after(at))
                    .map(|at| Timestamp::from_millisecond(at).unwrap())
                    .take_while(|&at| zone.to_datetime(at).date() < change.checked_add(3.days()).unwrap())
                    .collect();
            for day in -2..=2 {
                let day = change.checked_add(day.days()).unwrap();
                let on: Vec<Timestamp> =
                    fired.iter().copied().filter(|&at| zone.to_datetime(at).date() == day).collect();
                let case = format!("`{expression}` in {tz} on {day}: {on:?}");
                match (on.as_slice(), schedule.due(&day.to_string())) {
                    ([one], found) => assert_eq!(found, Ok(one.as_millisecond()), "{case}"),
                    ([], Err(why)) => assert!(why.starts_with("no run is due on "), "{case}: {why}"),
                    (many, Err(why)) => {
                        assert!(
                            why.starts_with(&format!("{} runs are due on {day} in {tz}: ", many.len())),
                            "{case}: {why}"
                        )
                    }
                    (_, found) => panic!("{case}: {found:?}"),
                }
                // One of each day is enough to hold a time to the same as its date.
                if let Some(at) = on.last() {
                    assert_eq!(schedule.due(&at.to_string()), Ok(at.as_millisecond()), "{case}");
                }
            }
        }
    }
}
