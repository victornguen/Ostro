//! The values that tasks take and give beyond plain serde types: by reference, rows, dates and decimals.

use std::cell::RefCell;
use std::fmt::{self, Write as _};
use std::fs::File;
use std::io::{BufRead as _, BufReader};
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use serde::de::{Deserialize, DeserializeOwned, Deserializer, Error as _, SeqAccess, Visitor};
use serde::ser::{Serialize, Serializer};

use crate::Error;
use crate::describe::{describe, fits};

// Names that only the describer in `describe.rs` acts on; to JSON each of these is what it holds.
pub(crate) const REF: &str = "$ostro::Ref";
pub(crate) const TABLE: &str = "$ostro::Table";
pub(crate) const DATE: &str = "$ostro::Date";
pub(crate) const DATETIME: &str = "$ostro::DateTime";
pub(crate) const DECIMAL: &str = "$ostro::Decimal";

/// A value by reference: it lives in storage, and only its reference travels from task to task. It is `Ref[T]` of the
/// Python SDK. The value is read whole before the task's function runs; for rows write `Ref<Table<Row>>`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Ref<T>(pub T);

impl<T> std::ops::Deref for Ref<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> From<T> for Ref<T> {
    fn from(value: T) -> Self {
        Self(value)
    }
}

/// Reads what a newtype holds: its name only tells the describer what it is.
struct Newtype<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de>> Visitor<'de> for Newtype<T> {
    type Value = T;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a value")
    }

    fn visit_newtype_struct<D: Deserializer<'de>>(self, from: D) -> Result<T, D::Error> {
        T::deserialize(from)
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Ref<T> {
    fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        from.deserialize_newtype_struct(REF, Newtype(PhantomData)).map(Self)
    }
}

/// The first row of the attempt's inputs that could not be read.
pub(crate) type Spoiled = Arc<OnceLock<String>>;

thread_local! {
    static SPOILED: RefCell<Spoiled> = RefCell::default();
}

/// Has the tables that `read` makes report a row they cannot read to `spoiled`.
pub(crate) fn watched<R>(spoiled: &Spoiled, read: impl FnOnce() -> R) -> R {
    let before = SPOILED.replace(spoiled.clone());
    let made = read();
    SPOILED.set(before);
    made
}

/// Rows of `T`, a struct, kept in storage as JSON lines. Write it as `Ref<Table<T>>`: a table travels only by
/// reference.
///
/// A task that is given one iterates it, once: the rows are read as they are asked for and never all in memory. A row
/// that cannot be read fails the task, whatever its function does about the error.
pub struct Table<T>(Rows<T>);

enum Rows<T> {
    /// What a task is given.
    Stored { file: PathBuf, spoiled: Spoiled },
    /// What a task gives.
    Made(Box<dyn Iterator<Item = Result<T, Error>>>),
}

impl<T> fmt::Debug for Table<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Rows::Stored { file, .. } => write!(f, "Table({})", file.display()),
            Rows::Made(_) => f.write_str("Table(..)"),
        }
    }
}

impl<T: 'static> Table<T> {
    /// The rows of an iterator, taken one at a time as they are written.
    pub fn new<I: IntoIterator<Item = T>>(rows: I) -> Self
    where
        I::IntoIter: 'static,
    {
        Self(Rows::Made(Box::new(rows.into_iter().map(Ok))))
    }

    /// As `new`, for rows that may fail to be made, such as rows made of another table's. The first failure fails the
    /// task.
    pub fn try_new<I, E>(rows: I) -> Self
    where
        I: IntoIterator<Item = Result<T, E>>,
        I::IntoIter: 'static,
        E: fmt::Display,
    {
        Self(Rows::Made(Box::new(rows.into_iter().map(|row| row.map_err(|error| Error(format!("{error:#}")))))))
    }
}

impl<T: DeserializeOwned + 'static> IntoIterator for Table<T> {
    type Item = Result<T, Error>;
    type IntoIter = Box<dyn Iterator<Item = Result<T, Error>>>;

    fn into_iter(self) -> Self::IntoIter {
        match self.0 {
            Rows::Made(rows) => rows,
            Rows::Stored { file, spoiled } => Box::new(stored(&file).inspect(move |row| {
                if let Err(why) = row {
                    // The first one is kept.
                    let _ = spoiled.set(why.to_string());
                }
            })),
        }
    }
}

impl<T: DeserializeOwned + 'static> IntoIterator for Ref<Table<T>> {
    type Item = Result<T, Error>;
    type IntoIter = Box<dyn Iterator<Item = Result<T, Error>>>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

/// The rows of a file of JSON lines, up to the first that cannot be read.
fn stored<T: DeserializeOwned>(file: &Path) -> impl Iterator<Item = Result<T, Error>> + use<T> {
    let name = file.file_name().unwrap_or_default().to_string_lossy().into_owned();
    let mut reader = Some(File::open(file).map(BufReader::new));
    let (mut line, mut number) = (String::new(), 0_u64);
    std::iter::from_fn(move || {
        let row = match reader.as_mut()? {
            Err(error) => Err(Error(format!("input `{name}` cannot be opened: {error}"))),
            Ok(reader) => {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) => return None,
                    Ok(_) => serde_json::from_str(&line)
                        .map_err(|error| Error(format!("input `{name}`, row {number}: {}", unfit::<T>(&line, &error)))),
                    Err(error) => Err(Error(format!("input `{name}`, row {number}: {error}"))),
                }
            }
        };
        number += 1;
        if row.is_err() {
            reader = None;
        }
        Some(row)
    })
}

/// Why a row is not a `T`, in the words used for any other value, and without the column a reader of one line gives.
fn unfit<T: DeserializeOwned>(line: &str, error: &serde_json::Error) -> String {
    let told = describe::<T>().ok().zip(serde_json::from_str(line).ok()).and_then(|(row, value)| fits(&row, &value));
    told.unwrap_or_else(|| {
        let error = error.to_string();
        error.rsplit_once(" at line ").map_or(error.as_str(), |(why, _)| why).to_owned()
    })
}

/// A table is read from the path of its file; a list, which the describer gives, is taken as the rows.
struct Path_<T>(PhantomData<T>);

impl<'de, T: DeserializeOwned + 'static> Visitor<'de> for Path_<T> {
    type Value = Table<T>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a table")
    }

    fn visit_newtype_struct<D: Deserializer<'de>>(self, from: D) -> Result<Table<T>, D::Error> {
        from.deserialize_any(self)
    }

    fn visit_str<E: serde::de::Error>(self, file: &str) -> Result<Table<T>, E> {
        Ok(Table(Rows::Stored { file: file.into(), spoiled: SPOILED.with_borrow(Clone::clone) }))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut rows: A) -> Result<Table<T>, A::Error> {
        let mut all = Vec::new();
        while let Some(row) = rows.next_element::<T>().map_err(A::Error::custom)? {
            all.push(row);
        }
        Ok(Table::new(all))
    }
}

impl<'de, T: DeserializeOwned + 'static> Deserialize<'de> for Table<T> {
    fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        from.deserialize_newtype_struct(TABLE, Path_(PhantomData))
    }
}

/// Why `text` is not a `date`, a `datetime` or a `decimal` as Python writes one, which is all that a Python task reads.
pub(crate) fn misformed(kind: &str, text: &str) -> Option<String> {
    let holds = match kind {
        "date" => is_date(text),
        "datetime" => is_datetime(text),
        _ => is_decimal(text),
    };
    (!holds).then(|| format!("expected a {kind} as {}, got '{text}'", example(kind)))
}

/// A text of the form of `kind`.
pub(crate) fn example(kind: &str) -> &'static str {
    match kind {
        "date" => "2026-12-31",
        "datetime" => "2026-12-31T06:00:00+00:00",
        _ => "9.50",
    }
}

/// Whether `text` has a digit wherever `shape` has `0`, and otherwise the same letter.
fn shaped(text: &str, shape: &str) -> bool {
    let like = |(byte, wanted): (u8, u8)| if wanted == b'0' { byte.is_ascii_digit() } else { byte == wanted };
    text.len() == shape.len() && text.bytes().zip(shape.bytes()).all(like)
}

/// A date as `isoformat()` writes one.
fn is_date(text: &str) -> bool {
    if !shaped(text, "0000-00-00") {
        return false;
    }
    let number = |from: usize, to: usize| text[from..to].parse::<u16>().unwrap_or_default();
    let (year, month, day) = (number(0, 4), number(5, 7), number(8, 10));
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        2 => 28 + u16::from(leap),
        4 | 6 | 9 | 11 => 30,
        1..=12 => 31,
        _ => 0,
    };
    year >= 1 && (1..=days).contains(&day)
}

/// A date and time as `isoformat()` writes one: microseconds only when there are some; an offset under a day, `+00:00`
/// and not `Z` or `-00:00`, with seconds only when there are some.
fn is_datetime(text: &str) -> bool {
    // Hours, minutes and seconds, `05:30` or `05:30:15`.
    let clock = |text: &str| {
        (shaped(text, "00:00") || shaped(text, "00:00:00"))
            && text.split(':').zip([23, 59, 59]).all(|(part, most)| part.parse::<u8>().is_ok_and(|part| part <= most))
    };
    let Some((date, rest)) = text.split_once('T') else { return false };
    let Some((time, mut rest)) = rest.split_at_checked(8) else { return false };
    if let Some(fraction) = rest.get(..7).filter(|part| part.starts_with('.')) {
        if !shaped(&fraction[1..], "000000") || fraction == ".000000" {
            return false;
        }
        rest = &rest[7..];
    }
    let offset = rest.is_empty()
        || (rest.starts_with(['+', '-'])
            && clock(&rest[1..])
            && !(rest.len() == 9 && rest.ends_with(":00"))
            && rest != "-00:00");
    is_date(date) && time.len() == 8 && clock(time) && offset
}

/// A decimal as `str()` of Python's `Decimal` writes one.
fn is_decimal(text: &str) -> bool {
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    if let Some(payload) = unsigned.strip_prefix("NaN").or_else(|| unsigned.strip_prefix("sNaN")) {
        return payload.is_empty() || (digits(payload) && !payload.starts_with('0'));
    }
    if unsigned == "Infinity" {
        return true;
    }
    // A finite number is taken apart, written again as `str()` writes it, and compared.
    let (number, exponent) = match unsigned.split_once('E') {
        Some((number, exponent)) if exponent.starts_with(['+', '-']) => match exponent.parse::<i64>() {
            Ok(exponent) => (number, i128::from(exponent)),
            Err(_) => return false,
        },
        Some(_) => return false,
        None => (unsigned, 0),
    };
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    if !digits(whole) || (number.contains('.') && !digits(fraction)) {
        return false;
    }
    let all = format!("{whole}{fraction}");
    let coefficient = match all.trim_start_matches('0') {
        "" => "0",
        coefficient => coefficient,
    };
    let exponent = exponent - fraction.len() as i128;
    // The digits left of the point, and where it is written: after the first digit if there is an exponent to write.
    let left = exponent + coefficient.len() as i128;
    let point = if exponent <= 0 && left > -6 { left } else { 1 };
    let mut written = match usize::try_from(point) {
        Ok(point) if point >= coefficient.len() => coefficient.to_owned(),
        Ok(point) if point > 0 => format!("{}.{}", &coefficient[..point], &coefficient[point..]),
        // At most five zeros: `left` is above -6 here.
        _ => format!("0.{}{coefficient}", "0".repeat(usize::try_from(-point).unwrap_or_default())),
    };
    if left != point {
        let _ = write!(written, "E{:+}", left - point);
    }
    written == unsigned
}

macro_rules! text {
    ($(#[$doc:meta])* $name:ident, $mark:ident, $kind:literal) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
        pub struct $name(pub String);

        impl From<&str> for $name {
            fn from(text: &str) -> Self {
                Self(text.to_owned())
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, to: S) -> Result<S::Ok, S::Error> {
                match misformed($kind, &self.0) {
                    Some(why) => Err(serde::ser::Error::custom(why)),
                    None => to.serialize_newtype_struct($mark, &self.0),
                }
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
                let text = from.deserialize_newtype_struct($mark, Newtype::<String>(PhantomData))?;
                match misformed($kind, &text) {
                    Some(why) => Err(serde::de::Error::custom(why)),
                    None => Ok(Self(text)),
                }
            }
        }
    };
}

text!(
    /// A date as ISO 8601 writes it, `2026-12-31`: `date` of the Python SDK. Like `DateTime` and `Decimal`, it holds any
    /// text, but only the form Python writes can be written for another task or read from one.
    Date,
    DATE,
    "date"
);
text!(
    /// A date and time as Python's `isoformat()` writes it, `2026-12-31T06:00:00+00:00` (not `Z`): `datetime` of the
    /// Python SDK.
    DateTime,
    DATETIME,
    "datetime"
);
text!(
    /// A decimal number as text, `9.50`, as Python's `str(Decimal)` writes it: `decimal` of the Python SDK.
    Decimal,
    DECIMAL,
    "decimal"
);
