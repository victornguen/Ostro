//! When scheduled runs are due. Cron follows Airflow's rules for daylight saving changes, ported from
//! `airflow/timetables/_cron.py` in Apache Airflow 3.4.1 (Apache-2.0) and checked against answers recorded from
//! it: `tests/fixtures/cron.json`.

use std::ops::RangeInclusive;

use jiff::civil::{Date, DateTime};
use jiff::tz::{AmbiguousOffset, TimeZone};
use jiff::{Timestamp, ToSpan};
use serde::{Deserialize, Serialize};

use crate::model::Ms;

/// The years 1 to 9998, which both the database and the calendar can handle.
pub const TIMES: RangeInclusive<Ms> = -62_135_596_800_000..=253_370_764_799_999;
const LONGEST_INTERVAL: Ms = 10 * 366 * 24 * 3_600_000;
/// No region shifts its clocks by more than this.
const MAX_SHIFT_HOURS: i64 = 2;
/// February 29 may be eight years away (1896 to 1904, 2096 to 2104). A cron without a tick in this time has none.
const HORIZON_DAYS: usize = 8 * 366 + 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", deny_unknown_fields)]
pub enum Schedule {
    Cron {
        expression: String,
        tz: String,
        /// The run covers the period that ends when it starts, as in Airflow's data interval timetables.
        interval: bool,
    },
    /// Every `ms` milliseconds, counted from `anchor`.
    Every { ms: i64, anchor: Ms, interval: bool },
    /// Runs computed in advance from a custom timetable.
    Dates { runs: Vec<Planned> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Planned {
    pub at: Ms,
    pub logical: Ms,
    pub interval_start: Ms,
    pub interval_end: Ms,
}

/// One scheduled run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slot {
    pub logical: Ms,
    pub interval_start: Ms,
    pub interval_end: Ms,
}

impl Schedule {
    pub fn validate(&self) -> Result<(), String> {
        match self {
            Self::Cron { expression, tz, .. } => parse(expression, tz).map(|_| ()),
            Self::Every { ms, .. } if !(1000..=LONGEST_INTERVAL).contains(ms) => {
                Err("an interval must be between one second and ten years".into())
            }
            Self::Every { anchor, .. } if !TIMES.contains(anchor) => Err("the first date is out of range".into()),
            Self::Every { .. } => Ok(()),
            Self::Dates { runs }
                if !runs
                    .iter()
                    .flat_map(|run| [run.at, run.logical, run.interval_start, run.interval_end])
                    .all(|at| TIMES.contains(&at)) =>
            {
                Err("a date is out of range".into())
            }
            // `logical` too: two runs of a DAG never share one.
            Self::Dates { runs } if runs.is_sorted_by(|a, b| a.at < b.at && a.logical < b.logical) => Ok(()),
            Self::Dates { .. } => Err("dates must be in ascending order without repeats".into()),
        }
    }

    /// The first due time strictly after `at`.
    pub fn after(&self, at: Ms) -> Option<Ms> {
        let next = match self {
            Self::Cron { expression, tz, .. } => {
                let (cron, tz) = parse(expression, tz).ok()?;
                next(&cron, &tz, every_hour(expression), Timestamp::from_millisecond(at).ok()?)
            }
            Self::Every { ms, anchor, .. } => Some(anchor + ((at - anchor).div_euclid(*ms) + 1) * ms),
            Self::Dates { runs } => runs.iter().map(|run| run.at).find(|&date| date > at),
        };
        next.filter(|next| TIMES.contains(next))
    }

    /// The last due time at or before `at`.
    pub fn at_or_before(&self, at: Ms) -> Option<Ms> {
        match self {
            Self::Cron { expression, tz, .. } => {
                let (cron, tz) = parse(expression, tz).ok()?;
                previous(&cron, &tz, every_hour(expression), Timestamp::from_millisecond(at + 1).ok()?)
            }
            Self::Every { ms, anchor, .. } => Some(anchor + (at - anchor).div_euclid(*ms) * ms),
            Self::Dates { runs } => runs.iter().map(|run| run.at).rfind(|&date| date <= at),
        }
    }

    /// What a run that became due at `due` covers.
    pub fn slot(&self, due: Ms) -> Slot {
        if let Self::Dates { runs } = self
            && let Some(run) = runs.iter().find(|run| run.at == due)
        {
            return Slot { logical: run.logical, interval_start: run.interval_start, interval_end: run.interval_end };
        }
        let interval = matches!(self, Self::Cron { interval: true, .. } | Self::Every { interval: true, .. });
        let start = if interval { self.at_or_before(due - 1).unwrap_or(due) } else { due };
        Slot { logical: start, interval_start: start, interval_end: due }
    }
}

fn parse(expression: &str, tz: &str) -> Result<(Cron, TimeZone), String> {
    let cron = Cron::parse(expression).map_err(|e| format!("cron `{expression}`: {e}"))?;
    Ok((cron, TimeZone::get(tz).map_err(|_| format!("unknown time zone `{tz}`"))?))
}

fn every_hour(expression: &str) -> bool {
    matches!(expression.split_whitespace().nth(1), Some("*" | "*/1"))
}

/// Five fields as sets of bits.
#[derive(Debug)]
struct Cron {
    minutes: u64,
    hours: u64,
    days: u64,
    last_day: bool,
    months: u64,
    /// Sunday is bit 0.
    weekdays: u64,
    /// `5#3`: the third Friday.
    nth_weekdays: Vec<(i8, i8)>,
    /// With both a day and a weekday given, either is enough.
    either_day: bool,
}

impl Cron {
    fn parse(expression: &str) -> Result<Self, String> {
        const MONTHS: &str = "jan feb mar apr may jun jul aug sep oct nov dec";
        const DAYS: &str = "sun mon tue wed thu fri sat";
        let expression = expression.to_lowercase();
        let fields: Vec<&str> = expression.split_whitespace().collect();
        let &[minutes, hours, days, months, weekdays] = fields.as_slice() else {
            return Err("expected five fields".into());
        };
        let (mut nth_weekdays, mut plain) = (Vec::new(), Vec::new());
        for part in weekdays.split(',') {
            match part.split_once('#') {
                Some((day, nth)) => nth_weekdays.push((number(day, 0, 7, DAYS)? % 7, number(nth, 1, 5, "")?)),
                None => plain.push(part),
            }
        }
        let (plain_days, last_day) = match days.split(',').filter(|&day| day != "l").collect::<Vec<_>>() {
            rest if rest.len() == days.split(',').count() => (rest, false),
            rest => (rest, true),
        };
        let weekdays_set = if plain.is_empty() { 0 } else { field(&plain.join(","), 0, 7, DAYS)? };
        Ok(Self {
            minutes: field(minutes, 0, 59, "")?,
            hours: field(hours, 0, 23, "")?,
            days: if plain_days.is_empty() { 0 } else { field(&plain_days.join(","), 1, 31, "")? },
            last_day,
            months: field(months, 1, 12, MONTHS)?,
            weekdays: (weekdays_set | weekdays_set >> 7) & 0x7f,
            nth_weekdays,
            either_day: days != "*" && weekdays != "*",
        })
    }

    fn runs_on(&self, date: Date) -> bool {
        let weekday = date.weekday().to_sunday_zero_offset();
        let day = self.days >> date.day() & 1 == 1 || self.last_day && date == date.last_of_month();
        let weekday =
            self.weekdays >> weekday & 1 == 1 || self.nth_weekdays.contains(&(weekday, (date.day() - 1) / 7 + 1));
        let right_day = if self.either_day { day || weekday } else { day && weekday };
        right_day && self.months >> date.month() & 1 == 1
    }

    /// Cron works on the wall clock; ticks are placed in the time zone afterwards.
    fn ticks(&self, wall: DateTime, forward: bool) -> impl Iterator<Item = DateTime> + '_ {
        let mut times: Vec<(i8, i8)> = (0..24i8)
            .filter(|hour| self.hours >> hour & 1 == 1)
            .flat_map(|hour| (0..60i8).filter(|m| self.minutes >> m & 1 == 1).map(move |minute| (hour, minute)))
            .collect();
        if !forward {
            times.reverse();
        }
        let days = wall.date().series(if forward { 1.day() } else { -1.day() }).take(HORIZON_DAYS);
        days.filter(|&date| self.runs_on(date))
            .flat_map(move |date| times.clone().into_iter().map(move |(hour, minute)| date.at(hour, minute, 0, 0)))
            .filter(move |&tick| if forward { tick > wall } else { tick < wall })
    }
}

/// `*`, `5`, `1-5`, `22-2`, `*/15`, `10-30/5`, `5/10` and lists of them, with names for months and weekdays.
fn field(text: &str, low: i8, high: i8, names: &str) -> Result<u64, String> {
    let top = if names.contains("sun") { high - 1 } else { high }; // Sunday is both 0 and 7
    let mut set = 0;
    for part in text.split(',') {
        let (range, step) = match part.split_once('/') {
            Some((range, step)) => (range, number(step, 1, i8::MAX, "")?),
            None => (part, 1),
        };
        let (from, to) = match range.split_once('-') {
            _ if range == "*" => (low, top),
            Some((from, to)) => (number(from, low, high, names)?, number(to, low, high, names)?),
            None if part.contains('/') => (number(range, low, high, names)?, high),
            None => (number(range, low, high, names)?, number(range, low, high, names)?),
        };
        let values: Vec<i8> = if from > to { (from..=top).chain(low..=to).collect() } else { (from..=to).collect() };
        set |= values.into_iter().step_by(step as usize).fold(0u64, |set, value| set | 1 << value);
    }
    Ok(set)
}

fn number(text: &str, low: i8, high: i8, names: &str) -> Result<i8, String> {
    let named = names.split_whitespace().zip(low..).find(|(name, _)| *name == text).map(|(_, value)| value);
    let value = named.or_else(|| text.bytes().all(|b| b.is_ascii_digit()).then(|| text.parse().ok()).flatten());
    value.filter(|value| (low..=high).contains(value)).ok_or_else(|| format!("`{text}` is not understood"))
}

fn next(cron: &Cron, tz: &TimeZone, every_hour: bool, current: Timestamp) -> Option<Ms> {
    let wall = tz.to_datetime(current);
    if !every_hour {
        let mut placed = cron.ticks(wall, true).filter_map(|tick| place(tz, tick));
        return placed.find(|&at| at > current).map(Timestamp::as_millisecond);
    }
    // A tick shortly before `wall` may happen a second time after the clocks went back.
    let (from, to) = (wall.checked_sub(MAX_SHIFT_HOURS.hours()).ok()?, wall.checked_add(MAX_SHIFT_HOURS.hours()).ok()?);
    let mut best: Option<Timestamp> = None;
    for tick in cron.ticks(from.checked_sub(1.millisecond()).ok()?, true) {
        if best.is_some() && tick > to {
            break;
        }
        best = occurrences(tz, tick).into_iter().flatten().filter(|&at| at > current).chain(best).min();
    }
    best.map(Timestamp::as_millisecond)
}

fn previous(cron: &Cron, tz: &TimeZone, every_hour: bool, current: Timestamp) -> Option<Ms> {
    let wall = tz.to_datetime(current);
    if !every_hour {
        let mut placed = cron.ticks(wall, false).filter_map(|tick| place(tz, tick));
        return placed.find(|&at| at < current).map(Timestamp::as_millisecond);
    }
    let (from, to) = (wall.checked_sub(MAX_SHIFT_HOURS.hours()).ok()?, wall.checked_add(MAX_SHIFT_HOURS.hours()).ok()?);
    let mut best: Option<Timestamp> = None;
    for tick in cron.ticks(to.checked_add(1.millisecond()).ok()?, false) {
        if best.is_some() && tick < from {
            break;
        }
        best = occurrences(tz, tick).into_iter().flatten().filter(|&at| at < current).chain(best).max();
    }
    best.map(Timestamp::as_millisecond)
}

/// Every instant with this wall-clock time: none inside a gap, two inside a fold.
fn occurrences(tz: &TimeZone, wall: DateTime) -> [Option<Timestamp>; 2] {
    match tz.to_ambiguous_timestamp(wall).offset() {
        AmbiguousOffset::Gap { .. } => [None, None],
        AmbiguousOffset::Unambiguous { offset } => [offset.to_timestamp(wall).ok(), None],
        AmbiguousOffset::Fold { before, after } => [before.to_timestamp(wall).ok(), after.to_timestamp(wall).ok()],
    }
}

/// A single instant for a wall-clock time: the later one inside a fold, shifted forward inside a gap.
fn place(tz: &TimeZone, wall: DateTime) -> Option<Timestamp> {
    tz.to_ambiguous_timestamp(wall).later().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wrong_schedules_are_refused() {
        let check = |expression: &str, tz: &str| {
            Schedule::Cron { expression: expression.into(), tz: tz.into(), interval: false }.validate()
        };
        for wrong in ["", "* * * *", "* * * * * *", "60 * * * *", "* 24 * * *", "* * 0 * *", "* * * 13 *", "* * * * 8"]
            .into_iter()
            .chain(["*/0 * * * *", "a * * * *", "+5 * * * *", "1- * * * *", ", * * * *", "* * * * 5#6", "@daily"])
        {
            assert!(check(wrong, "UTC").is_err(), "{wrong} was accepted");
        }
        assert!(check("* * * * *", "Europe/Nowhere").is_err());
        assert_eq!(check("0 0 31 2 *", "UTC"), Ok(()));
        let never = Schedule::Cron { expression: "0 0 31 2 *".into(), tz: "UTC".into(), interval: false };
        assert_eq!(never.after(0), None, "there is no February 31, and the search ends");
    }
}
