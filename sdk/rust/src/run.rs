//! A task's side of the contract for command tasks, number 1: what the program is given as files and variables, and
//! what it answers with a manifest and its exit status.

use std::any::Any;
use std::cell::RefCell;
use std::fs::{self, File};
use std::io::{BufWriter, ErrorKind, Write as _};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};

use crate::describe::{Port, fits, mismatch, render, written};
use crate::lossless;
use crate::task::Signature;
use crate::types::{Ref, Table};

const CONTRACT: &str = "1";
/// A larger value travels by reference.
const LONGEST_VALUE: usize = 4096;
pub(crate) const OUTPUT: &str = "return";
const MANIFEST: &str = "manifest.json";

/// What a running task may know of its own attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Context {
    /// Counts from 1 and rises with each retry.
    pub attempt: u32,
    /// The same for every attempt of this task in this run, so that a write to the outside can be safe to repeat.
    pub idempotency_key: String,
    /// The time the run's schedule was due, if it has one.
    pub partition: Option<String>,
}

thread_local! {
    /// Set while the test helper runs a task on this thread.
    static TESTED: RefCell<Option<Context>> = const { RefCell::new(None) };
}

/// The context of the running task, or `None` outside one.
///
/// Under [`Task::test`](crate::Task::test) it is seen on the thread the task runs on and not on threads the task starts:
/// read it first and pass it on.
pub fn context() -> Option<Context> {
    TESTED.with_borrow(Clone::clone).or_else(|| attempt(variable).ok())
}

pub(crate) fn variable(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

/// The context from the variables a worker sets, read with `var`. `ostro task` runs nothing without it, so that a task
/// is never left to think it is outside an attempt.
pub(crate) fn attempt(var: impl Fn(&str) -> Option<String>) -> Result<Context, String> {
    let set = |name: &str| var(name).ok_or_else(|| format!("{name} is not set"));
    Ok(Context {
        attempt: set("OSTRO_ATTEMPT")?.parse().map_err(|_| "OSTRO_ATTEMPT is not a number")?,
        idempotency_key: set("OSTRO_IDEMPOTENCY_KEY")?,
        partition: var("OSTRO_PARTITION"),
    })
}

pub(crate) fn tested<R>(context: Context, run: impl FnOnce() -> R) -> R {
    let before = TESTED.replace(Some(context));
    let done = run();
    TESTED.set(before);
    done
}

/// Why this program cannot run a task under the worker that started it.
pub(crate) fn refused_contract() -> Option<String> {
    match std::env::var_os("OSTRO_CONTRACT") {
        Some(number) if number == CONTRACT => None,
        Some(number) => Some(format!(
            "this program speaks contract {CONTRACT} of command tasks, and the worker says OSTRO_CONTRACT={}: build it \
             with an SDK that speaks the worker's",
            number.to_string_lossy()
        )),
        None => Some("OSTRO_CONTRACT is not set: `ostro task` is how a worker runs a task".into()),
    }
}

/// What a task's function did not return: its panic, as a reason.
pub(crate) fn caught<R>(run: impl FnOnce() -> Result<R, String>) -> Result<R, String> {
    catch_unwind(AssertUnwindSafe(run)).unwrap_or_else(|panic: Box<dyn Any + Send>| {
        let said = panic.downcast_ref::<&str>().map(|said| (*said).to_owned());
        let said = said.or_else(|| panic.downcast_ref::<String>().cloned());
        Err(format!("the task panicked: {}", said.unwrap_or_default()))
    })
}

/// The argument of a task's function, from the files in `inside`.
pub(crate) fn inputs(signature: &Signature, inside: &Path) -> Result<Value, String> {
    let Some(inputs) = &signature.inputs else { return Ok(Value::Null) };
    let mut given = Map::new();
    for (name, port) in inputs {
        let value = input(inside, name, port).map_err(|why| format!("input `{name}`{why}"))?;
        given.insert((*name).to_owned(), value);
    }
    Ok(Value::Object(given))
}

/// One input, or the rest of a sentence about why it cannot be had. A table's value is the path of its file.
fn input(inside: &Path, name: &str, port: &Port) -> Result<Value, String> {
    let value = match fs::read(inside.join(format!("{name}.ref.json"))) {
        Ok(reference) => {
            if port.inline {
                return Err(" is passed by reference, but its field is not Ref<..>".into());
            }
            stored_as(&port.ty, &reference)?;
            let file = inside.join(name);
            if port.ty["kind"] == "table" {
                return file.to_str().map(Value::from).ok_or_else(|| ": its path is not UTF-8".into());
            }
            read(&file).map_err(|error| format!(": {error}"))?
        }
        Err(error) if error.kind() == ErrorKind::NotFound => match read(&inside.join(format!("{name}.json"))) {
            Ok(value) if !port.inline && value.is_null() => {
                return Err(
                    " is empty: the task before it gave nothing, and a Ref<..> input cannot be an Option".into()
                );
            }
            Ok(_) if !port.inline => return Err(" is declared Ref<..> but came inline".into()),
            Ok(value) => value,
            Err(error) if error.kind() == ErrorKind::NotFound => return Err(": it is not in $OSTRO_IN".into()),
            Err(error) => return Err(format!(": {error}")),
        },
        Err(error) => return Err(format!(": {error}")),
    };
    match fits(&port.ty, &value) {
        Some(why) => Err(format!(": {why}")),
        None => Ok(value),
    }
}

/// Whether what was stored may be read as `ty`: structurally, as the compile step checks an edge.
fn stored_as(ty: &Value, reference: &[u8]) -> Result<(), String> {
    let reference: Value = serde_json::from_slice(reference).map_err(|_| ": its reference does not parse")?;
    let (codec, writer) = (&reference["schema"]["codec"], &reference["schema"]["type"]);
    let table = writer["kind"] == "table";
    match codec.as_str() {
        Some("jsonl") if table => {}
        Some("json") if !table => {}
        Some("json" | "jsonl") | None => return Err(": its stored schema does not parse".into()),
        Some(other) => return Err(format!(" is stored as `{other}`, a codec this program cannot read")),
    }
    let why = mismatch(ty, writer).or_else(|| {
        ((ty["kind"] == "table") != table).then(|| format!("expected {}, got {}", render(ty), render(writer)))
    });
    why.map_or(Ok(()), |why| Err(format!(" was stored as a type its field does not accept: {why}")))
}

fn read(file: &Path) -> std::io::Result<Value> {
    Ok(serde_json::from_slice(&fs::read(file)?)?)
}

/// Text of JSON that holds a value of type `ty`, and says all that the value said.
fn text<T: Serialize>(what: &str, ty: &Value, value: &T) -> Result<String, String> {
    let text = lossless::to_string(value).map_err(|why| format!("{what}: {why}"))?;
    let parsed = serde_json::from_str(&text).map_err(|error| format!("{what} is not JSON: {error}"))?;
    match fits(ty, &parsed) {
        Some(why) => Err(format!("{what} does not fit {}: {why}", render(ty))),
        None => Ok(text),
    }
}

fn manifest(out: &Path, entry: &str) -> Result<(), String> {
    let manifest = format!(r#"{{"outputs":{{"{OUTPUT}":{entry}}}}}"#);
    fs::write(out.join(MANIFEST), manifest).map_err(|error| format!("cannot write the manifest: {error}"))
}

/// The manifest's entry for the output, as written by `manifest`.
fn entry(out: &Path) -> Result<Value, String> {
    let mut manifest = read(&out.join(MANIFEST)).map_err(|error| format!("cannot read the manifest: {error}"))?;
    Ok(manifest["outputs"][OUTPUT].take())
}

mod sealed {
    use std::path::Path;

    use crate::describe::Port;

    pub trait Sealed: Sized {
        /// Writes the output and its manifest under `out`.
        fn write(self, port: Option<&Port>, out: &Path) -> Result<(), String>;
        /// The output a task wrote under `out`, for the test helper.
        fn read(out: &Path) -> Result<Self, String>;
    }
}

/// What a task may return: any serde type with a description (inline, at most 4,096 bytes of JSON), `()` for nothing,
/// `Ref<T>` or `Ref<Table<Row>>`.
pub trait Output: DeserializeOwned + sealed::Sealed + 'static {}

impl<T: DeserializeOwned + sealed::Sealed + 'static> Output for T {}

impl<T: Serialize + DeserializeOwned> sealed::Sealed for T {
    fn write(self, port: Option<&Port>, out: &Path) -> Result<(), String> {
        // `()`: a task that declares no output needs no manifest.
        let Some(port) = port else { return Ok(()) };
        let text = text("the return value", &port.ty, &self)?;
        if text.len() > LONGEST_VALUE {
            return Err(format!(
                "the return value is {} bytes of JSON, more than the {LONGEST_VALUE} a value may have inline: declare \
                 it Ref<..> to pass it through storage",
                text.len()
            ));
        }
        manifest(out, &format!(r#"{{"value":{text}}}"#))
    }

    fn read(out: &Path) -> Result<Self, String> {
        let value = if out.join(MANIFEST).exists() { entry(out)?["value"].take() } else { Value::Null };
        serde_json::from_value(value).map_err(|error| error.to_string())
    }
}

/// A value by reference in a file: whole as JSON, or rows as JSON lines.
pub trait Stored: DeserializeOwned {
    const CODEC: &'static str;
    fn store(self, ty: &Value, file: &Path) -> Result<(), String>;
    fn load(file: &Path) -> Result<Self, String>;
}

impl<T: Serialize + DeserializeOwned> Stored for T {
    const CODEC: &'static str = "json";

    fn store(self, ty: &Value, file: &Path) -> Result<(), String> {
        fs::write(file, text("the return value", ty, &self)?).map_err(|error| format!("cannot write it: {error}"))
    }

    fn load(file: &Path) -> Result<Self, String> {
        let bytes = fs::read(file).map_err(|error| error.to_string())?;
        serde_json::from_slice(&bytes).map_err(|error| error.to_string())
    }
}

impl<T: Serialize + DeserializeOwned + 'static> Stored for Table<T> {
    const CODEC: &'static str = "jsonl";

    fn store(self, ty: &Value, file: &Path) -> Result<(), String> {
        let row = json!({"kind": "record", "fields": ty["columns"]});
        let failed = |error: std::io::Error| format!("cannot write the rows: {error}");
        let mut file = BufWriter::new(File::create(file).map_err(failed)?);
        for (number, item) in self.into_iter().enumerate() {
            let what = format!("the return value: row {number}");
            let line = text(&what, &row, &item.map_err(|error| error.to_string())?)?;
            writeln!(file, "{line}").map_err(failed)?;
        }
        file.flush().map_err(failed)
    }

    fn load(file: &Path) -> Result<Self, String> {
        let text = fs::read_to_string(file).map_err(|error| error.to_string())?;
        let rows: Result<Vec<T>, _> = text.lines().map(serde_json::from_str).collect();
        Ok(Table::new(rows.map_err(|error| error.to_string())?))
    }
}

impl<T: Stored + 'static> sealed::Sealed for Ref<T> {
    fn write(self, port: Option<&Port>, out: &Path) -> Result<(), String> {
        let Some(port) = port else { return Ok(()) };
        self.0.store(&port.ty, &out.join(OUTPUT))?;
        let schema = format!(r#"{{"codec":"{}","type":{}}}"#, T::CODEC, written(&port.ty));
        manifest(out, &format!(r#"{{"file":"{OUTPUT}","schema":{schema}}}"#))
    }

    fn read(out: &Path) -> Result<Self, String> {
        let entry = entry(out)?;
        let file = entry["file"].as_str().ok_or("the manifest names no file")?;
        T::load(&out.join(file)).map(Ref)
    }
}
