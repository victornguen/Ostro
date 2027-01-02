//! The secrets that a task declares (0037): where the agent reads them, for one attempt at a time and into memory only,
//! and what hides them again in everything of the attempt that leaves this machine.
//!
//! Nothing here keeps a value for the next attempt, and no reason or log line quotes one, nor what a program printed.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, Read as _};
use std::os::fd::AsFd as _;
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::process::Command;
use tokio::sync::{Semaphore, oneshot};
use tokio::time::{sleep, timeout};
use tracing::{error, warn};

use crate::code::apart;
use crate::procs;
use crate::runner::for_others;

/// The setting that chooses where secrets come from.
pub const SETTING: &str = "OSTRO_SECRETS";
pub const DIRECTORY: &str = "OSTRO_SECRETS_DIR";
pub const PROGRAM: &str = "OSTRO_SECRETS_EXEC";
/// What a variable with a secret starts with. None of the three settings does.
pub const VARIABLE: &str = "OSTRO_SECRET_";
/// The longest value, in bytes. All of a task's values are in one line to its process.
pub const LONGEST: usize = 64 * 1024;
/// What the program may take, and may answer.
const PROGRAM_TIME: Duration = Duration::from_secs(10);
const PROGRAM_ANSWER: usize = 1024 * 1024;
/// Before a store that was away is asked a second time; then twice as long each time, up to `LONGEST_PAUSE`.
const FIRST_PAUSE: Duration = Duration::from_millis(250);
/// So that a program that takes its time is still asked near the end of the preparing deadline.
const LONGEST_PAUSE: Duration = Duration::from_secs(1);
/// So many attempts read their secrets from files or the program at once. Each holds at most 4 descriptors: the
/// program's two pipes, what its end is waited for with and, once it has ended, its output's pipe once more.
pub const READS: usize = 8;
pub const FILES_PER_READ: usize = 4;
/// A shorter value, in characters, is not looked for in logs, reasons and outputs: too much else would be taken for it.
pub const LEAST: usize = 6;
pub const HIDDEN: &str = "***";

/// Why an attempt is not given its secrets.
#[derive(Debug, PartialEq)]
struct Denied {
    reason: String,
    /// The store could not be asked: another try may find it there. Otherwise it was, and another try finds the same.
    away: bool,
}

/// Why the store was away when it was last asked for an attempt, for whoever stops waiting for it.
pub type Last = Mutex<Option<String>>;

fn gone(reason: String) -> Denied {
    Denied { reason, away: false }
}

fn away(reason: String) -> Denied {
    Denied { reason, away: true }
}

pub type Texts = BTreeMap<String, String>;

enum Source {
    Env,
    Files(PathBuf),
    Program(PathBuf),
}

pub struct Store {
    source: Source,
    /// With `env`: the first secret that each variable was used for, `None` once two were.
    variables: Mutex<HashMap<String, Option<(String, String)>>>,
    places: Semaphore,
    /// Of whose short values the agent's log has said that they are not looked for.
    short: Mutex<HashSet<(String, String)>>,
}

impl Store {
    /// As the settings say; `None` without `OSTRO_SECRETS`.
    pub fn from(get: impl Fn(&str) -> Option<OsString>) -> Result<Option<Self>, String> {
        let get = |name: &str| get(name).filter(|value| !value.is_empty());
        let chosen = get(SETTING);
        let chosen = chosen.as_deref().map(|value| value.to_str().unwrap_or("?"));
        for (setting, of) in [(DIRECTORY, "file"), (PROGRAM, "exec")] {
            if get(setting).is_some() && chosen != Some(of) {
                return Err(format!("{setting} is for {SETTING}={of}: set that too, or leave {setting} unset"));
            }
        }
        let path = |setting: &str, of: &str| {
            let path = get(setting).map(PathBuf::from).filter(|path| path.is_absolute());
            path.ok_or_else(|| format!("{SETTING}={of} needs {setting}, an absolute path"))
        };
        let source = match chosen {
            None => return Ok(None),
            Some("env") => Source::Env,
            Some("file") => {
                let path = path(DIRECTORY, "file")?;
                if !path.is_dir() {
                    return Err(format!("{DIRECTORY}: {} is not a directory", path.display()));
                }
                Source::Files(path)
            }
            Some("exec") => {
                let path = path(PROGRAM, "exec")?;
                if !path.is_file() {
                    return Err(format!("{PROGRAM}: {} is not a file", path.display()));
                }
                Source::Program(path)
            }
            Some(other) => return Err(format!("{SETTING} is `env`, `file`, `exec` or not set, not `{other}`")),
        };
        Ok(Some(Self { source, variables: Mutex::default(), places: Semaphore::new(READS), short: Mutex::default() }))
    }

    /// Said once at start.
    pub fn about(&self) -> String {
        match &self.source {
            Source::Env => format!("from variables of this agent, {VARIABLE}<NAMESPACE>__<NAME>"),
            Source::Files(directory) => format!("from the files of {}", directory.display()),
            Source::Program(program) => format!("from the program {}", program.display()),
        }
    }

    /// The process that started this agent shows the secrets: it was given them too, and is of the same user, so every
    /// task can read its environment as this does. Only Linux has such files.
    pub fn shown_by_parent(&self) -> bool {
        matches!(self.source, Source::Env)
            && std::fs::read(format!("/proc/{}/environ", std::os::unix::process::parent_id()))
                .is_ok_and(|environment| has_variable(&environment))
    }

    /// All of `names` in `namespace`, or why the task cannot have them. A store that is away is asked again and again,
    /// and `last` says why it was. `None` once `cancelled` is, or its other end is dropped: what was started for it is
    /// gone by then.
    pub async fn read(
        &self,
        namespace: &str,
        names: &[String],
        mut cancelled: oneshot::Receiver<()>,
        last: &Last,
    ) -> Option<Result<Texts, String>> {
        let mut pause = FIRST_PAUSE;
        loop {
            match self.try_read(namespace, names, &mut cancelled).await? {
                Ok(texts) => return Some(Ok(texts)),
                Err(Denied { reason, away: false }) => return Some(Err(reason)),
                Err(Denied { reason, .. }) => *last.lock().unwrap_or_else(PoisonError::into_inner) = Some(reason),
            }
            tokio::select! {
                () = sleep(pause) => pause = (pause * 2).min(LONGEST_PAUSE),
                _ = &mut cancelled => return None,
            }
        }
    }

    /// At most `READS` at once read files or run the program; the others wait.
    async fn try_read(
        &self,
        namespace: &str,
        names: &[String],
        cancelled: &mut oneshot::Receiver<()>,
    ) -> Option<Result<Texts, Denied>> {
        if let Source::Env = self.source {
            return Some(self.read_env(namespace, names, |variable| std::env::var_os(variable)));
        }
        let _place = tokio::select! {
            place = self.places.acquire() => place,
            _ = &mut *cancelled => return None,
        };
        match &self.source {
            Source::Env => None,
            Source::Files(directory) => {
                let (directory, space, names) = (directory.clone(), namespace.to_owned(), names.to_vec());
                // A disk may hang: the thread is left to it, and the attempt's deadline goes on.
                tokio::select! {
                    read = apart("secrets", move || from_files(&directory, &space, &names)) => {
                        Some(read.unwrap_or_else(|error| Err(away(format!("cannot read secrets: {}", error.kind())))))
                    }
                    _ = cancelled => None,
                }
            }
            Source::Program(program) => from_program(program, namespace, names, cancelled).await,
        }
    }

    /// `get` is the agent's environment.
    fn read_env(
        &self,
        namespace: &str,
        names: &[String],
        get: impl Fn(&str) -> Option<OsString>,
    ) -> Result<Texts, Denied> {
        let meet = |variable: &str, name: &str| {
            gone(format!(
                "the variable {variable} of the agent is meant for more than one secret, {} among them, so it is given \
                 to no task ({SETTING}=env): rename one of them, or keep them in another store",
                one(namespace, name)
            ))
        };
        let mut texts = Texts::new();
        for name in names {
            let variable = variable(namespace, name).ok_or_else(|| {
                gone(format!(
                    "{} cannot be told from another one by the name of a variable ({SETTING}=env): a namespace or a \
                     name with `__` or `--`, or a namespace that ends with `_` or `-`, needs another store",
                    one(namespace, name)
                ))
            })?;
            let asked = Some((namespace.to_owned(), name.clone()));
            let mut variables = self.variables.lock().unwrap_or_else(PoisonError::into_inner);
            let first = variables.entry(variable.clone()).or_insert_with(|| asked.clone());
            if *first != asked {
                *first = None;
                return Err(meet(&variable, name));
            }
            drop(variables);
            let value = get(&variable).ok_or_else(|| missing(namespace, name))?;
            texts.insert(name.clone(), usable(namespace, name, value.into_encoded_bytes())?);
        }
        Ok(texts)
    }

    /// Says once for each secret that it is too short to be looked for.
    pub fn warn_of_short(&self, namespace: &str, names: &[String]) {
        for name in names {
            let mut said = self.short.lock().unwrap_or_else(PoisonError::into_inner);
            if said.insert((namespace.to_owned(), name.clone())) {
                warn!(
                    "{} or its password is shorter than {LEAST} characters, so it is not looked for in logs, failure \
                     reasons and outputs",
                    one(namespace, name)
                );
            }
        }
    }
}

fn one(namespace: &str, name: &str) -> String {
    format!("secret `{name}` of namespace `{namespace}`")
}

fn all(namespace: &str, names: &[String]) -> String {
    let named: Vec<String> = names.iter().map(|name| format!("`{name}`")).collect();
    format!("the secrets of namespace `{namespace}` ({})", named.join(", "))
}

fn missing(namespace: &str, name: &str) -> Denied {
    gone(format!("namespace `{namespace}` has no secret `{name}`"))
}

/// The value as the task gets it, or what is wrong with it.
fn usable(namespace: &str, name: &str, value: Vec<u8>) -> Result<String, Denied> {
    if value.len() > LONGEST {
        return Err(gone(format!("{} is longer than {LONGEST} bytes", one(namespace, name))));
    }
    String::from_utf8(value).map_err(|_| gone(format!("{} is not text in UTF-8", one(namespace, name))))
}

/// Why no attempt may ask for these. The core checks the same when a flow is published; here they become a path and the
/// name of a variable, so what a server sends is not trusted.
pub fn unfit(namespace: &str, names: &[String]) -> Option<String> {
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-');
    if matches!(namespace, "" | "." | "..") || namespace.len() > 250 || !namespace.chars().all(plain) {
        return Some("the flow's namespace can hold no secrets: it has other characters than letters, digits, `_`, `.` and `-`, or is too long".into());
    }
    let named = |name: &String| {
        name.starts_with(|c: char| c.is_ascii_lowercase())
            && name.len() <= 64
            && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '_' | '-'))
    };
    (!names.iter().all(named)).then(|| "the task declares a secret by what is not a name".into())
}

/// The agent's variable for a secret. `None` if the two halves cannot be told apart in it: `a` and `b__c`, and `a__b`
/// and `c`, would be one.
fn variable(namespace: &str, name: &str) -> Option<String> {
    let upper = |text: &str| text.to_ascii_uppercase().replace('-', "_");
    let (namespace, name) = (upper(namespace), upper(name));
    let clear = !namespace.contains("__") && !namespace.ends_with('_') && !name.contains("__");
    clear.then(|| format!("{VARIABLE}{namespace}__{name}"))
}

/// Whether an environment, as Linux shows that of a process, has a variable with a secret.
fn has_variable(environment: &[u8]) -> bool {
    environment.split(|byte| *byte == 0).any(|entry| entry.starts_with(VARIABLE.as_bytes()))
}

fn from_files(directory: &Path, namespace: &str, names: &[String]) -> Result<Texts, Denied> {
    let top = directory.canonicalize().map_err(|error| {
        away(format!("cannot read {}: {DIRECTORY} is not there: {}", all(namespace, names), error.kind()))
    })?;
    let mut texts = Texts::new();
    for name in names {
        // A volume that is updated meanwhile moves its links to new files and removes the old ones: the second look
        // follows the new links.
        let read = match from_file(&top, namespace, name) {
            Ok(None) => from_file(&top, namespace, name),
            read => read,
        };
        let mut value = match read {
            Ok(Some(value)) => value?,
            Ok(None) => return Err(missing(namespace, name)),
            Err(error) => return Err(away(format!("cannot read {}: {}", one(namespace, name), error.kind()))),
        };
        if value.ends_with(b"\n") {
            value.pop();
            if value.ends_with(b"\r") {
                value.pop();
            }
        }
        texts.insert(name.clone(), usable(namespace, name, value)?);
    }
    Ok(texts)
}

/// The bytes of the secret's file, `None` if there is none. In `top`, which has no link in its own path.
fn from_file(top: &Path, namespace: &str, name: &str) -> io::Result<Option<Result<Vec<u8>, Denied>>> {
    let there = |error: io::Error| match error.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory => Ok(None),
        _ => Err(error),
    };
    let path = match top.join(namespace).join(name).canonicalize() {
        Ok(path) => path,
        Err(error) => return there(error),
    };
    if !is_its_own(top, &path, namespace, name) {
        let why = "is a link to another file, and only those that a Kubernetes volume makes are followed";
        return Ok(Some(Err(gone(format!("{} {why}", one(namespace, name))))));
    }
    // Looked at first: the opening of a pipe may never return.
    match path.symlink_metadata() {
        Ok(found) if found.is_file() => {}
        Ok(_) => return Ok(Some(Err(gone(format!("{} is not a file", one(namespace, name)))))),
        Err(error) => return there(error),
    }
    let file = match File::open(&path) {
        Ok(file) => file,
        Err(error) => return there(error),
    };
    let mut value = Vec::new();
    // Room for a line end beside the longest value, and for a byte that shows that there is more.
    file.take(LONGEST as u64 + 3).read_to_end(&mut value)?;
    Ok(Some(Ok(value)))
}

/// Whether the file that the links lead to is the secret's: `<namespace>/<name>`, with nothing between but the
/// directories whose names begin with `..`, in which a Kubernetes volume keeps its files. So no link leads out of the
/// directory, nor to another name or another namespace in it.
fn is_its_own(top: &Path, path: &Path, namespace: &str, name: &str) -> bool {
    let Ok(below) = path.strip_prefix(top) else { return false };
    let parts = below.components().map(|part| match part {
        Component::Normal(part) => part.to_str(),
        _ => None,
    });
    let parts: Option<Vec<&str>> = parts.collect();
    parts.is_some_and(|parts| parts.into_iter().filter(|part| !part.starts_with("..")).eq([namespace, name]))
}

#[derive(Deserialize)]
struct Answered {
    secrets: BTreeMap<String, Value>,
}

/// Runs the program once. It and its process group are gone when this returns; what it started in another group is not.
async fn from_program(
    program: &Path,
    namespace: &str,
    names: &[String],
    cancelled: &mut oneshot::Receiver<()>,
) -> Option<Result<Texts, Denied>> {
    let failed =
        |why: String| away(format!("cannot read {}: the program that {PROGRAM} names {why}", all(namespace, names)));
    let mut command = Command::new(program);
    // Other processes of this user can read the environment of this one: it has nothing that tasks are not to have.
    for_others(&mut command);
    command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null()).process_group(0);
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => return Some(Err(failed(format!("cannot be started: {}", error.kind())))),
    };
    // Before it is told anything: a program that reads its input is still there.
    let root = match child.id() {
        Some(pid) => Some(procs::led(pid).await),
        None => None,
    };
    let (stdin, stdout) = (child.stdin.take(), child.stdout.take());
    let request = json!({"namespace": namespace, "names": names}).to_string();
    let talk = async {
        let ask = async {
            if let Some(mut stdin) = stdin {
                // One that does not read it may know its answer all the same.
                drop(stdin.write_all(request.as_bytes()).await);
            }
        };
        let mut answer = Vec::new();
        let hear = async {
            let Some(mut stdout) = stdout else { return Ok(()) };
            while answer.len() <= PROGRAM_ANSWER {
                tokio::select! {
                    biased;
                    read = stdout.read_buf(&mut answer) => if read? == 0 { return Ok(()) },
                    _ = child.wait() => break,
                }
            }
            // All that it wrote is there by now. What it started may hold the pipe open, and is not waited for: the end
            // is where the pipe is empty, which a pipe that does not block says.
            let rest = File::from(stdout.as_fd().try_clone_to_owned()?);
            match rest.take((PROGRAM_ANSWER + 1).saturating_sub(answer.len()) as u64).read_to_end(&mut answer) {
                Err(error) if error.kind() != io::ErrorKind::WouldBlock => Err(error),
                _ => Ok(()),
            }
        };
        let (_, heard) = tokio::join!(ask, hear);
        heard.map_err(|error| failed(format!("cannot be read from: {}", error.kind())))?;
        if answer.len() > PROGRAM_ANSWER {
            return Err(failed(format!("answered more than {PROGRAM_ANSWER} bytes")));
        }
        let status = child.wait().await.map_err(|error| failed(format!("cannot be waited for: {}", error.kind())))?;
        match (status.code(), status.signal()) {
            (Some(0), _) => Ok(answer),
            (Some(code), _) => Err(failed(format!("ended with status {code}"))),
            (None, signal) => Err(failed(format!("was ended by signal {}", signal.unwrap_or_default()))),
        }
    };
    let answer = tokio::select! {
        answer = timeout(PROGRAM_TIME, talk) => {
            let late = || failed(format!("did not answer within {} s", PROGRAM_TIME.as_secs()));
            Some(answer.unwrap_or_else(|_| Err(late())))
        }
        _ = cancelled => None,
    };
    if let Some(root) = root {
        while let Err(error) = procs::end(std::slice::from_ref(&root), Duration::ZERO).await {
            error!("cannot end the program that {PROGRAM} names: {error}");
            sleep(Duration::from_secs(1)).await;
        }
    }
    drop(child.wait().await);
    Some(answer?.and_then(|answer| {
        // What is wrong with it is not quoted: a parser's words may hold a value.
        let Ok(mut answered) = serde_json::from_slice::<Answered>(&answer) else {
            return Err(failed("did not answer {\"secrets\": {name: text}}".into()));
        };
        let mut texts = Texts::new();
        for name in names {
            let text = match answered.secrets.remove(name) {
                None | Some(Value::Null) => return Err(missing(namespace, name)),
                Some(Value::String(text)) => text,
                Some(_) => return Err(failed(format!("answered other than text for `{name}`"))),
            };
            texts.insert(name.clone(), usable(namespace, name, text.into_bytes())?);
        }
        Ok(texts)
    }))
}

/// Set once an attempt has its secrets, before its process is given them: from then on everything of it is hidden in.
pub type Slot = Arc<OnceLock<Masks>>;

/// What is looked for in everything of one attempt that leaves this machine: its secrets and the passwords of those
/// that are connections, each in its `forms`. No `Debug`.
#[derive(Default)]
pub struct Masks {
    /// With the name of its secret.
    marks: Vec<(String, Vec<u8>)>,
    /// Of `marks`, by their first byte.
    by_first: HashMap<u8, Vec<usize>>,
    longest: usize,
}

impl Masks {
    /// And the names of the secrets that are too short to be looked for, or whose password is.
    pub fn new(texts: &Texts) -> (Self, Vec<String>) {
        let (mut masks, mut short) = (Self::default(), Vec::new());
        for (name, text) in texts {
            // A line end beside it says nothing, and may not be printed with it.
            let mut looked_for = vec![text.trim().to_owned()];
            looked_for.extend(passwords(text));
            if looked_for.iter().any(|text| !text.is_empty() && text.chars().count() < LEAST) {
                short.push(name.clone());
            }
            let mut forms: Vec<String> =
                looked_for.iter().filter(|text| text.chars().count() >= LEAST).flat_map(|text| forms(text)).collect();
            forms.sort_unstable();
            forms.dedup();
            for form in forms {
                let form = form.into_bytes();
                masks.longest = masks.longest.max(form.len());
                let Some(first) = form.first() else { continue };
                masks.by_first.entry(*first).or_default().push(masks.marks.len());
                masks.marks.push((name.clone(), form));
            }
        }
        (masks, short)
    }

    fn starting(&self, first: u8) -> impl Iterator<Item = &(String, Vec<u8>)> {
        self.by_first.get(&first).into_iter().flatten().filter_map(|&mark| self.marks.get(mark))
    }

    /// Where something is to be hidden, the first `hidden` bytes among it. Two that overlap are one.
    fn found(&self, bytes: &[u8], hidden: usize) -> Vec<(usize, usize)> {
        let mut found = if hidden > 0 { vec![(0, hidden.min(bytes.len()))] } else { Vec::new() };
        if self.marks.is_empty() {
            return found;
        }
        for (at, first) in bytes.iter().enumerate() {
            let rest = &bytes[at..];
            let longest = self.starting(*first).filter(|(_, mark)| rest.starts_with(mark)).map(|(_, mark)| mark.len());
            let Some(longest) = longest.max() else { continue };
            match found.last_mut() {
                Some((_, end)) if at < *end => *end = (*end).max(at + longest),
                _ => found.push((at, at + longest)),
            }
        }
        found
    }

    /// Where the end of `bytes` begins that what follows may make into something to hide.
    fn begun(&self, bytes: &[u8]) -> Option<usize> {
        let from = bytes.len().saturating_sub(self.longest.saturating_sub(1));
        (from..bytes.len()).find(|&at| {
            let rest = &bytes[at..];
            self.starting(bytes[at]).any(|(_, mark)| mark.len() > rest.len() && mark.starts_with(rest))
        })
    }

    /// How many bytes before a place can be of something that lies across it.
    pub fn most_before(&self) -> u64 {
        self.longest.saturating_sub(1) as u64
    }

    /// Up to where the bytes after the first `before` are the rest of something to hide that begins in those, which are
    /// not sent any more; 0 if they are not. `None` if what follows, when `more` does, may make them that.
    pub fn across(&self, bytes: &[u8], before: usize, more: bool) -> Option<usize> {
        let mut across = 0;
        for at in 0..before.min(bytes.len()) {
            let rest = &bytes[at..];
            for (_, mark) in self.starting(bytes[at]) {
                if rest.starts_with(mark) {
                    across = across.max((at + mark.len()).saturating_sub(before));
                } else if mark.starts_with(rest) {
                    if more {
                        return None;
                    }
                    if rest.len() >= LEAST {
                        across = bytes.len().saturating_sub(before);
                    }
                }
            }
        }
        Some(across)
    }

    /// How many bytes past the end of a chunk have to be seen to cut it.
    pub fn reach(&self) -> u64 {
        2 * self.longest as u64
    }

    /// How many of `bytes` go in a chunk of at most `most`, up to the end of a line if there is one, so that nothing to
    /// hide is cut in two: each chunk is hidden in alone. With `more` to come after `bytes`, neither is what may turn
    /// out to be something to hide; 0 if that is all there is. More than `most` only for a chunk that is all hidden.
    ///
    /// Of what overlaps without an end, as the same letter over and over may, a cut cannot help but be in the middle.
    /// So up to where everything is to be hidden comes second, for this chunk and the next: the next call's `hidden`.
    pub fn cut(&self, bytes: &[u8], hidden: usize, most: usize, more: bool) -> (usize, usize) {
        let most = most.min(bytes.len());
        let line = bytes[..most].iter().rposition(|byte| *byte == b'\n');
        let cut = line.map_or(most, |line| line + 1);
        let mut found = self.found(bytes, hidden);
        let begun = self.begun(bytes).filter(|begun| more || bytes.len() - begun >= LEAST);
        let sure = begun.map(|begun| open(&mut found, begun));
        if let (Some((_, end)), false) = (found.last_mut(), more) {
            *end = bytes.len().min(*end);
        }
        match (found.into_iter().find(|(from, end)| *from < cut && cut < *end), begun, sure) {
            (None, ..) => (cut, hidden),
            (Some((0, usize::MAX)), Some(begun), Some(sure)) => (begun, sure),
            (Some((0, end)), ..) => (end, end),
            (Some((from, _)), ..) => (from, hidden),
        }
    }

    /// With `HIDDEN` in place of everything to hide, the first `hidden` bytes among it. `ended`: nothing follows
    /// `bytes`, and a beginning of `LEAST` bytes or more that was cut off there is hidden too.
    pub fn hide(&self, bytes: &[u8], hidden: usize, ended: bool) -> Vec<u8> {
        let mut found = self.found(bytes, hidden);
        if let Some(begun) = self.begun(bytes).filter(|begun| ended && bytes.len() - begun >= LEAST) {
            open(&mut found, begun);
        }
        let (mut shown, mut at) = (Vec::with_capacity(bytes.len()), 0);
        for (from, end) in found {
            shown.extend_from_slice(&bytes[at..from]);
            shown.extend_from_slice(HIDDEN.as_bytes());
            at = end.min(bytes.len());
        }
        shown.extend_from_slice(&bytes[at..]);
        shown
    }

    /// A text that may have been cut at its end.
    pub fn hide_text(&self, text: &str) -> String {
        String::from_utf8_lossy(&self.hide(text.as_bytes(), 0, true)).into_owned()
    }

    /// The name of a secret that the text holds.
    pub fn held_by(&self, text: &str) -> Option<&str> {
        let bytes = text.as_bytes();
        let held = bytes.iter().enumerate().find_map(|(at, first)| {
            self.starting(*first).find(|(_, mark)| bytes[at..].starts_with(mark)).map(|(name, _)| name)
        });
        held.map(String::as_str)
    }

    /// As `held_by`, of JSON text: as it is written and in the strings it stands for, keys among them.
    pub fn held_by_json(&self, text: &str) -> Option<&str> {
        self.held_by(text).or_else(|| self.held_by_value(&serde_json::from_str(text).ok()?))
    }

    fn held_by_value(&self, value: &Value) -> Option<&str> {
        match value {
            Value::String(text) => self.held_by(text),
            Value::Array(items) => items.iter().find_map(|item| self.held_by_value(item)),
            Value::Object(fields) => {
                fields.iter().find_map(|(key, value)| self.held_by(key).or_else(|| self.held_by_value(value)))
            }
            _ => None,
        }
    }
}

/// Everything from `begun` on is to be hidden, and what overlaps it. Up to where that was sure before.
fn open(found: &mut Vec<(usize, usize)>, begun: usize) -> usize {
    found.retain(|(from, _)| *from < begun);
    match found.last_mut() {
        Some((_, end)) if begun < *end => std::mem::replace(end, usize::MAX),
        _ => {
            found.push((begun, usize::MAX));
            begun
        }
    }
}

/// The password of a secret that is a connection, in the forms that Airflow reads: a URI, or a JSON object that has it
/// or the URI as a field. As it is and, of a URI, as it is written there.
fn passwords(text: &str) -> Vec<String> {
    // What Python's `strip` takes away.
    let text = text.trim_matches(|c: char| c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c));
    if !text.starts_with('{') {
        return of_uri(text);
    }
    let Ok(Value::Object(fields)) = serde_json::from_str(text) else { return Vec::new() };
    let mut found = fields.get("uri").and_then(Value::as_str).map(of_uri).unwrap_or_default();
    match fields.get("password") {
        Some(Value::String(password)) => found.push(password.clone()),
        Some(Value::Number(password)) => found.push(password.to_string()),
        _ => {}
    }
    found
}

/// After every `//`: the type may be left out, and a protocol may stand between it and the rest. As it stands there, and
/// without the tabs and line ends in it, as Python reads a URI.
fn of_uri(uri: &str) -> Vec<String> {
    let whole = uri.replace(['\t', '\r', '\n'], "");
    let found = [uri, &whole].into_iter().flat_map(|uri| {
        let parts = uri.match_indices("//").filter_map(|(at, _)| uri.get(at + 2..)?.split(['/', '?', '#']).next());
        let passwords = parts.filter_map(|authority| authority.rsplit_once('@')?.0.split_once(':'));
        passwords.flat_map(|(_, written)| [decoded(written), written.to_owned()])
    });
    found.collect()
}

fn decoded(text: &str) -> String {
    let (bytes, mut decoded, mut at) = (text.as_bytes(), Vec::new(), 0);
    while let Some(&byte) = bytes.get(at) {
        let digits = text.get(at + 1..at + 3).filter(|digits| digits.bytes().all(|digit| digit.is_ascii_hexdigit()));
        match digits.and_then(|digits| u8::from_str_radix(digits, 16).ok()) {
            Some(escaped) if byte == b'%' => {
                decoded.push(escaped);
                at += 3;
            }
            _ => {
                decoded.push(byte);
                at += 1;
            }
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

/// Every way in which a text is looked for; 0037 has the list. As it is; as JSON writes it, also with other characters
/// than ASCII escaped, or with `&`, `<` and `>`; as Python shows it, with `'` escaped or not; and percent-encoded, with
/// `/` or without, in digits of both cases.
fn forms(text: &str) -> Vec<String> {
    let json = Value::from(text).to_string();
    let json = json.strip_prefix('"').and_then(|json| json.strip_suffix('"')).unwrap_or_default().to_owned();
    let mut ascii = String::new();
    for c in json.chars() {
        if c.is_ascii() {
            ascii.push(c);
        } else {
            ascii.extend(c.encode_utf16(&mut [0; 2]).iter().map(|unit| format!("\\u{unit:04x}")));
        }
    }
    let html = json.replace('&', "\\u0026").replace('<', "\\u003c").replace('>', "\\u003e");
    let shown = text.replace('\\', "\\\\").replace('\n', "\\n").replace('\r', "\\r").replace('\t', "\\t");
    let quoted = shown.replace('\'', "\\'");
    let encoded = |slash: bool, lower: bool| -> String {
        let one = |byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-' | b'~' => char::from(byte).to_string(),
            b'/' if slash => "/".to_owned(),
            _ if lower => format!("%{byte:02x}"),
            _ => format!("%{byte:02X}"),
        };
        text.bytes().map(one).collect()
    };
    let urls = [(false, false), (false, true), (true, false), (true, true)].map(|(slash, lower)| encoded(slash, lower));
    [text.to_owned(), json, ascii, html, shown, quoted].into_iter().chain(urls).collect()
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::{PermissionsExt as _, symlink};

    use std::fs;

    use super::*;

    fn store(settings: &[(&str, &str)]) -> Result<Option<Store>, String> {
        Store::from(|name| settings.iter().find(|(set, _)| *set == name).map(|(_, value)| value.into()))
    }

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|&name| name.to_owned()).collect()
    }

    fn texts(texts: &[(&str, &str)]) -> Texts {
        texts.iter().map(|&(name, text)| (name.to_owned(), text.to_owned())).collect()
    }

    fn masks(given: &[(&str, &str)]) -> Masks {
        Masks::new(&texts(given)).0
    }

    /// A directory of the test's own, removed when the test ends.
    struct Kept(PathBuf);

    impl Kept {
        fn new(name: &str) -> Self {
            let kept = std::env::temp_dir().join(format!("ostro-secrets-{name}-{}", std::process::id()));
            drop(fs::remove_dir_all(&kept));
            fs::create_dir_all(&kept).unwrap();
            Self(kept.canonicalize().unwrap())
        }

        fn put(&self, path: &str, bytes: impl AsRef<[u8]>) {
            let path = self.0.join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, bytes).unwrap();
        }

        fn program(&self, script: &str) -> PathBuf {
            let path = self.0.join("program");
            // Written by another process: a child that another test forks meanwhile would hold a file of this one open
            // for writing, and Linux runs no such file.
            let write = ["-c", r#"printf '#!/bin/sh\n%s\n' "$1" > "$2" && chmod 700 "$2""#, "sh", script];
            let written = std::process::Command::new("/bin/sh").args(write).arg(&path).status().unwrap();
            assert!(written.success());
            path
        }
    }

    impl Drop for Kept {
        fn drop(&mut self) {
            drop(fs::remove_dir_all(&self.0));
        }
    }

    fn denied(read: Result<Texts, Denied>) -> (bool, String) {
        let Err(denied) = read else { panic!("it was given") };
        (denied.away, denied.reason)
    }

    #[test]
    fn a_source_is_one_of_three_with_what_it_needs_or_none() {
        let kept = Kept::new("settings");
        let (directory, program) = (kept.0.to_str().unwrap(), kept.program("true"));
        let program = program.to_str().unwrap();
        assert!(store(&[]).unwrap().is_none() && store(&[("OSTRO_SECRETS", "")]).unwrap().is_none());
        assert!(store(&[("OSTRO_SECRETS", "env")]).unwrap().is_some());
        assert!(store(&[("OSTRO_SECRETS", "file"), ("OSTRO_SECRETS_DIR", directory)]).unwrap().is_some());
        assert!(store(&[("OSTRO_SECRETS", "exec"), ("OSTRO_SECRETS_EXEC", program)]).unwrap().is_some());
        let refused = [
            (vec![("OSTRO_SECRETS", "vault")], "OSTRO_SECRETS is `env`, `file`, `exec` or not set, not `vault`"),
            (vec![("OSTRO_SECRETS", "file")], "OSTRO_SECRETS=file needs OSTRO_SECRETS_DIR, an absolute path"),
            (vec![("OSTRO_SECRETS", "exec")], "OSTRO_SECRETS=exec needs OSTRO_SECRETS_EXEC, an absolute path"),
            (
                vec![("OSTRO_SECRETS", "exec"), ("OSTRO_SECRETS_EXEC", "vault-read")],
                "OSTRO_SECRETS=exec needs OSTRO_SECRETS_EXEC, an absolute path",
            ),
            (
                vec![("OSTRO_SECRETS", "exec"), ("OSTRO_SECRETS_EXEC", "/no/such/program")],
                "OSTRO_SECRETS_EXEC: /no/such/program is not a file",
            ),
            (
                vec![("OSTRO_SECRETS", "file"), ("OSTRO_SECRETS_DIR", "/no/such/directory")],
                "OSTRO_SECRETS_DIR: /no/such/directory is not a directory",
            ),
            (
                vec![("OSTRO_SECRETS", "env"), ("OSTRO_SECRETS_DIR", directory)],
                "OSTRO_SECRETS_DIR is for OSTRO_SECRETS=file: set that too, or leave OSTRO_SECRETS_DIR unset",
            ),
            (
                vec![("OSTRO_SECRETS_EXEC", program)],
                "OSTRO_SECRETS_EXEC is for OSTRO_SECRETS=exec: set that too, or leave OSTRO_SECRETS_EXEC unset",
            ),
        ];
        for (settings, expected) in refused {
            assert_eq!(store(&settings).err().as_deref(), Some(expected));
        }
    }

    #[test]
    fn what_a_server_names_is_checked_again_before_it_is_a_path_or_a_variable() {
        assert_eq!(unfit("team.a-b_C9", &names(&["crm", "a-1_b"])), None);
        for namespace in ["", ".", "..", "a/b", "../a", "a b", "é", &"n".repeat(251)] {
            assert!(unfit(namespace, &names(&["crm"])).unwrap().contains("namespace"), "{namespace}");
        }
        for name in ["", "..", "a/b", "Crm", "1a", "_a", "a.b", &"n".repeat(65)] {
            assert!(unfit("n", &names(&["crm", name])).unwrap().contains("not a name"), "{name}");
        }
    }

    #[test]
    fn a_variable_is_read_for_the_secret_it_is_named_for() {
        let store = store(&[("OSTRO_SECRETS", "env")]).unwrap().unwrap();
        let has = [("OSTRO_SECRET_TEAM_A__MAIL_2", "value"), ("OSTRO_SECRET_N__EMPTY", "")];
        let get = |name: &str| has.iter().find(|(set, _)| *set == name).map(|(_, value)| value.into());
        assert_eq!(store.read_env("team-a", &names(&["mail-2"]), get), Ok(texts(&[("mail-2", "value")])));
        assert_eq!(store.read_env("n", &names(&["empty"]), get), Ok(texts(&[("empty", "")])));
        let missing = denied(store.read_env("n", &names(&["empty", "crm"]), get));
        assert_eq!(missing, (false, "namespace `n` has no secret `crm`".into()));
        let long = denied(store.read_env("n", &names(&["long"]), |_| Some("x".repeat(LONGEST + 1).into())));
        assert_eq!(long, (false, "secret `long` of namespace `n` is longer than 65536 bytes".into()));
    }

    /// Of `a` and `b__c`, and `a__b` and `c`, nobody can say whose the variable is, whether the other one is used here
    /// or not. Two that meet by case or by `-` are refused from the moment that both were used.
    #[test]
    fn two_secrets_that_meet_in_one_variable_are_given_to_no_task() {
        let store = store(&[("OSTRO_SECRETS", "env")]).unwrap().unwrap();
        let read = |namespace: &str, asked: &[&str]| {
            store.read_env(namespace, &names(asked), |_| Some("hunter2-value".into()))
        };
        for (namespace, name) in [("a", "b__c"), ("a__b", "c"), ("a-", "b"), ("a_", "b"), ("a--b", "c"), ("a", "b-_c")]
        {
            let (away, reason) = denied(read(namespace, &[name]));
            assert!(!away && reason.contains("cannot be told from another one"), "{reason}");
            assert!(reason.contains(&format!("secret `{name}` of namespace `{namespace}`")), "{reason}");
        }
        assert!(denied(read("n", &["a-b", "a_b"])).1.contains("OSTRO_SECRET_N__A_B"));

        assert!(read("sales", &["crm"]).is_ok() && read("sales", &["crm"]).is_ok());
        for namespace in ["Sales", "sales"] {
            let (away, reason) = denied(read(namespace, &["crm"]));
            assert!(!away && reason.contains("OSTRO_SECRET_SALES__CRM") && !reason.contains("hunter2"), "{reason}");
        }
        assert!(read("sales", &["other"]).is_ok());
    }

    #[test]
    fn an_environment_shows_whether_it_has_a_secret() {
        assert!(has_variable(b"PATH=/bin\0OSTRO_SECRET_N__CRM=x\0"));
        assert!(!has_variable(b"PATH=/bin\0OSTRO_SECRETS=env\0X=OSTRO_SECRET_N__CRM\0"));
    }

    #[test]
    fn a_file_is_read_without_its_last_line_end() {
        let kept = Kept::new("files");
        for (name, bytes) in [("a", "one\n"), ("b", "two\r\n"), ("c", "three\n\n"), ("d", "four"), ("e", "\n")] {
            kept.put(&format!("n/{name}"), bytes);
        }
        kept.put("n/longest", format!("{}\n", "x".repeat(LONGEST)));
        kept.put("n/longer", "x".repeat(LONGEST + 1));
        kept.put("n/bytes", b"\xff\xfe");
        kept.put("n/shut", "x");
        fs::create_dir(kept.0.join("n/directory")).unwrap();
        fs::set_permissions(kept.0.join("n/shut"), fs::Permissions::from_mode(0o000)).unwrap();
        let read = |namespace: &str, name: &str| from_files(&kept.0, namespace, &names(&[name]));
        for (name, text) in [("a", "one"), ("b", "two"), ("c", "three\n"), ("d", "four"), ("e", "")] {
            assert_eq!(read("n", name), Ok(texts(&[(name, text)])));
        }
        assert_eq!(read("n", "longest").unwrap()["longest"].len(), LONGEST);
        for (name, why) in [
            ("longer", "is longer than 65536 bytes"),
            ("bytes", "is not text in UTF-8"),
            ("directory", "is not a file"),
        ] {
            assert_eq!(denied(read("n", name)), (false, format!("secret `{name}` of namespace `n` {why}")));
        }
        assert_eq!(denied(read("n", "no")), (false, "namespace `n` has no secret `no`".into()));
        assert_eq!(denied(read("m", "a")), (false, "namespace `m` has no secret `a`".into()));
        assert_eq!(
            denied(read("n", "shut")),
            (true, "cannot read secret `shut` of namespace `n`: permission denied".into())
        );
        let (away, reason) = denied(from_files(&kept.0.join("gone"), "n", &names(&["a", "b"])));
        assert!(away && reason.starts_with("cannot read the secrets of namespace `n` (`a`, `b`): "), "{reason}");
    }

    /// As the kubelet lays a volume out: `..data` is a link to a directory with the time in its name, and each key a
    /// link into `..data`. One volume for each namespace, or one for all.
    #[test]
    fn the_links_of_a_kubernetes_volume_are_followed_and_no_others() {
        let kept = Kept::new("volume");
        kept.put("n/..2027_01_02.1/crm", "of n");
        symlink("..2027_01_02.1", kept.0.join("n/..data")).unwrap();
        symlink("..data/crm", kept.0.join("n/crm")).unwrap();
        kept.put("..2027_01_02.2/whole/crm", "of whole");
        symlink("..2027_01_02.2", kept.0.join("..data")).unwrap();
        symlink("..data/whole", kept.0.join("whole")).unwrap();
        let read = |namespace: &str, name: &str| from_files(&kept.0, namespace, &names(&[name]));
        assert_eq!(read("n", "crm"), Ok(texts(&[("crm", "of n")])));
        assert_eq!(read("whole", "crm"), Ok(texts(&[("crm", "of whole")])));

        let outside = Kept::new("outside");
        outside.put("n/key", "the agent's own");
        outside.put("crm", "the agent's own");
        symlink(outside.0.join("n/key"), kept.0.join("n/out")).unwrap();
        symlink(&outside.0, kept.0.join("m")).unwrap();
        symlink("../whole/crm", kept.0.join("n/across")).unwrap();
        symlink("crm", kept.0.join("n/alias")).unwrap();
        for (namespace, name) in [("n", "out"), ("m", "crm"), ("n", "across"), ("n", "alias")] {
            let (away, reason) = denied(read(namespace, name));
            assert!(!away && reason.contains("is a link to another file"), "{namespace}/{name}: {reason}");
        }
    }

    async fn run(kept: &Kept, script: &str) -> Result<Texts, Denied> {
        let (_held, mut cancelled) = oneshot::channel();
        from_program(&kept.program(script), "n", &names(&["crm", "mail"]), &mut cancelled).await.unwrap()
    }

    #[tokio::test]
    async fn a_program_is_asked_for_the_names_and_answers_with_texts() {
        let kept = Kept::new("program");
        let asked = kept.0.join("asked");
        let script = format!(
            "cat > {}\necho '{{\"secrets\": {{\"crm\": \"a b\", \"mail\": \"\", \"x\": 1}}}}'",
            asked.display()
        );
        assert_eq!(run(&kept, &script).await, Ok(texts(&[("crm", "a b"), ("mail", "")])));
        let asked: Value = serde_json::from_slice(&fs::read(asked).unwrap()).unwrap();
        assert_eq!(asked, json!({"namespace": "n", "names": ["crm", "mail"]}));
    }

    /// Nothing that it printed is in a reason.
    #[tokio::test]
    async fn a_program_that_fails_is_the_stores_fault_and_a_name_it_leaves_out_is_missing() {
        let kept = Kept::new("fails");
        let whole = r#"echo '{"secrets": {"crm": "hunter2-a", "mail": "hunter2-b"}}'"#;
        let long = format!("head -c {} /dev/zero", PROGRAM_ANSWER + 1);
        for (script, why) in [
            (format!("{whole}; echo hunter2-c >&2; exit 3"), "ended with status 3"),
            (format!("{whole}; kill -9 $$"), "was ended by signal 9"),
            ("echo hunter2-d".to_owned(), "did not answer {\"secrets\": {name: text}}"),
            (r#"echo '{"secrets": "hunter2-e"}'"#.to_owned(), "did not answer {\"secrets\": {name: text}}"),
            (r#"echo '{"secrets": {"crm": ["hunter2-f"]}}'"#.to_owned(), "answered other than text for `crm`"),
            (long, "answered more than 1048576 bytes"),
        ] {
            let expected = format!(
                "cannot read the secrets of namespace `n` (`crm`, `mail`): the program that OSTRO_SECRETS_EXEC names {why}"
            );
            assert_eq!(denied(run(&kept, &script).await), (true, expected));
        }
        for script in [r#"echo '{"secrets": {"crm": "a"}}'"#, r#"echo '{"secrets": {"crm": "a", "mail": null}}'"#] {
            assert_eq!(denied(run(&kept, script).await), (false, "namespace `n` has no secret `mail`".into()));
        }
        drop(fs::remove_file(kept.0.join("program")));
        let (_held, mut cancelled) = oneshot::channel();
        let read = from_program(&kept.0.join("program"), "n", &names(&["crm"]), &mut cancelled).await.unwrap();
        let (away, reason) = denied(read);
        assert!(away && reason.ends_with("cannot be started: entity not found"), "{reason}");
    }

    fn alive(pid: &str) -> bool {
        let found = std::process::Command::new("ps").args(["-o", "stat=", "-p", pid]).output().unwrap();
        String::from_utf8_lossy(&found.stdout).trim_start().starts_with(|state: char| state != 'Z')
    }

    async fn written(path: &Path) -> String {
        for _ in 0..500 {
            if let Some(line) = fs::read_to_string(path).ok().filter(|text| text.ends_with('\n')) {
                return line.trim().to_owned();
            }
            sleep(Duration::from_millis(10)).await;
        }
        panic!("nothing in {}", path.display());
    }

    /// Cancelled, late, or answered with something left behind: nothing that it started lives on.
    #[tokio::test]
    async fn a_program_and_what_it_started_are_gone_however_it_ends() {
        let kept = Kept::new("gone");
        let pid = kept.0.join("pid");
        let sleeps = format!("trap '' TERM; sleep 331 & echo $! > {}", pid.display());

        let program = kept.program(&format!("{sleeps}; wait"));
        let (cancel, mut cancelled) = oneshot::channel();
        let asked = names(&["crm"]);
        let read = from_program(&program, "n", &asked, &mut cancelled);
        let cancel = async {
            let child = written(&pid).await;
            assert!(alive(&child));
            drop(cancel);
            child
        };
        let (read, child) = tokio::join!(read, cancel);
        assert!(read.is_none() && !alive(&child), "cancelled, and its child lives");

        fs::remove_file(&pid).unwrap();
        // The child has closed what the answer is read from.
        let left = format!("trap '' TERM; sleep 332 >/dev/null & echo $! > {}", pid.display());
        let answer = r#"echo '{"secrets": {"crm": "a", "mail": "b"}}'"#;
        assert!(run(&kept, &format!("{left}; {answer}")).await.is_ok());
        assert!(!alive(&written(&pid).await), "it answered, and its child lives");

        fs::remove_file(&pid).unwrap();
        let began = std::time::Instant::now();
        let (away, reason) = denied(run(&kept, &format!("{sleeps}; wait")).await);
        assert!(away && reason.ends_with("did not answer within 10 s"), "{reason}");
        assert!(began.elapsed() >= PROGRAM_TIME && !alive(&written(&pid).await), "late, and its child lives");
    }

    /// It is asked again while it is away, until nobody waits for it any more, and the attempts that wait for that hold no
    /// place from the others.
    #[tokio::test]
    async fn a_store_that_is_away_is_asked_again_and_its_readers_give_their_places_back() {
        let kept = Kept::new("again");
        let count = kept.0.join("count");
        let program = kept.program(&format!("echo x >> {}; exit 1", count.display()));
        let settings = [("OSTRO_SECRETS", "exec"), ("OSTRO_SECRETS_EXEC", program.to_str().unwrap())];
        let (store, asked, last) = (store(&settings).unwrap().unwrap(), names(&["crm"]), Last::default());
        let (cancel, cancelled) = oneshot::channel();
        let tries = || fs::read_to_string(&count).unwrap_or_default().lines().count();
        // From the second try on there is half a second to see that its place is free.
        let look = async {
            let mut free = 0;
            for _ in 0..1_000 {
                free = store.places.available_permits();
                if tries() == 2 && free == READS {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
            drop(cancel);
            free
        };
        let (read, free) = tokio::join!(store.read("n", &asked, cancelled, &last), look);
        assert_eq!((read.is_none(), free, tries()), (true, READS, 2), "a place is held while it pauses");
        assert!(last.lock().unwrap().as_ref().unwrap().ends_with("ended with status 1"));
    }

    /// As one that starts a daemon of its own: what the program wrote is its answer once it has ended, all of it, and
    /// what else has its output open is not waited for.
    #[tokio::test]
    async fn a_program_has_answered_once_it_has_ended_whatever_holds_its_output() {
        let kept = Kept::new("held");
        let pid = kept.0.join("pid");
        let began = std::time::Instant::now();
        let long = "x".repeat(60_000);
        let answer = format!(r#"echo '{{"secrets": {{"crm": "{long}", "mail": "{long}"}}}}'"#);
        let script = format!("sleep 334 & echo $! > {}; {answer}", pid.display());
        let read = run(&kept, &script).await.unwrap_or_else(|denied| panic!("{}", denied.reason));
        assert_eq!((read["crm"].len(), read["mail"].len()), (60_000, 60_000));
        assert!(
            began.elapsed() < PROGRAM_TIME / 2 && !alive(&written(&pid).await),
            "its child was waited for, or lives"
        );
    }

    /// Its environment is open to the tasks, which run as its user.
    #[tokio::test]
    async fn a_program_gets_no_variable_that_is_kept_from_tasks() {
        let mut command = Command::new("/bin/sh");
        command.env("OSTRO_SECRET_N__CRM", "hunter2").env("OSTRO_S3_SECRET", "hunter2");
        for_others(&mut command);
        // What the test set itself stays set unless it is taken out by name.
        let removed: Vec<_> = command.as_std().get_envs().filter(|(_, value)| value.is_none()).collect();
        assert!(removed.iter().any(|(name, _)| *name == "OSTRO_S3_SECRET"), "{removed:?}");
    }

    #[test]
    fn a_secret_is_hidden_as_it_is_and_as_json_python_and_a_url_write_it() {
        let masks = masks(&[("key", "line \"1\"\nlängs/2")]);
        for shown in [
            "line \"1\"\nlängs/2",
            r#"line \"1\"\nlängs/2"#,
            r#"line \"1\"\nl\u00e4ngs/2"#,
            r#"line "1"\nlängs/2"#,
            "line%20%221%22%0Al%C3%A4ngs%2F2",
        ] {
            assert_eq!(masks.hide_text(&format!("<{shown}>, <{shown}>")), "<***>, <***>", "{shown}");
        }
        assert_eq!(masks.hide_text("line 1"), "line 1");
    }

    /// What Python's `quote` leaves as it is, digits in lower case, a text with both quotes as `repr` shows it, and what
    /// Go's JSON escapes.
    #[test]
    fn a_secret_is_hidden_in_the_other_spellings_of_these() {
        let masks = masks(&[("key", "pa/ss@'word\"<&>")]);
        for shown in [
            "pa%2Fss%40%27word%22%3C%26%3E",
            "pa%2fss%40%27word%22%3c%26%3e",
            "pa/ss%40%27word%22%3C%26%3E",
            "pa/ss%40%27word%22%3c%26%3e",
            r#"pa/ss@\'word"<&>"#,
            r#"pa/ss@'word\"\u003c\u0026\u003e"#,
        ] {
            assert_eq!(masks.hide_text(shown), "***", "{shown}");
        }
    }

    /// The agent and the SDK read a connection each with code of their own.
    #[test]
    fn every_password_that_the_sdk_reads_from_a_connection_is_looked_for() {
        let recorded = concat!(env!("CARGO_MANIFEST_DIR"), "/../../python/tests/fixtures/connections.json");
        let recorded: Value = serde_json::from_slice(&std::fs::read(recorded).unwrap()).unwrap();
        let mut seen = 0;
        for row in recorded["rows"].as_array().unwrap() {
            let Some(password) = row["connection"]["password"].as_str().filter(|password| !password.is_empty()) else {
                continue;
            };
            let text = row["text"].as_str().unwrap();
            for text in [text.to_owned(), format!("\u{1c}\u{85} {text}\n")] {
                assert!(passwords(&text).iter().any(|found| found == password), "{text}");
            }
            seen += 1;
        }
        assert!(seen > 10, "{seen}");
        let deep = format!(r#"{{"password": "made-up", "extra": {{"a": {}{}}}}}"#, "[".repeat(125), "]".repeat(125));
        assert_eq!(passwords(&deep), ["made-up"]);
    }

    #[test]
    fn the_password_of_a_connection_is_hidden_too() {
        for given in [
            "postgres://ann:p%40ss%2Fword@db.example.com:5432/x?a=b",
            r#"{"conn_type": "postgres", "password": "p@ss/word"}"#,
            r#"{"uri": "postgres://ann:p%40ss%2Fword@db.example.com"}"#,
            " postgres://ann:p%40ss%2Fword@db.example.com\n",
            "http://https://ann:p%40ss%2Fword@db.example.com/v1",
            "//ann:p%40ss%2Fword@db.example.com",
        ] {
            let masks = masks(&[("db", given)]);
            assert_eq!(masks.hide_text("p@ss/word p%40ss%2Fword"), "*** ***", "{given}");
            assert_eq!(masks.hide_text("ann db.example.com"), "ann db.example.com");
            assert_eq!(masks.hide_text(&format!("[{}]", given.trim())), "[***]");
        }
        // Python takes a URI without the tabs and line ends in it.
        let torn = masks(&[("db", "postgres://ann:p%40ss%2F\twor\nd@db.example.com")]);
        assert_eq!(torn.hide_text("p@ss/word p%40ss%2Fword p%40ss%2F\twor\nd"), "*** *** ***");
        // As it is written there, if that is not how it would be encoded.
        assert_eq!(masks(&[("db", "x://u:se%63ret%2f1@h")]).hide_text("se%63ret%2f1 secret/1"), "*** ***");
        assert_eq!(masks(&[("db", r#"{"password": 12345678}"#)]).hide_text("with 12345678"), "with ***");
        for without in ["https://db.example.com/a:b@c", "ann:password@host", "{\"password\": null}", "{broken"] {
            assert_eq!(passwords(without), Vec::<String>::new(), "{without}");
        }
    }

    #[test]
    fn a_short_one_is_not_looked_for_and_is_named() {
        let given = texts(&[("empty", ""), ("five", "12345"), ("six", "123456"), ("uri", "x://u:12345@host")]);
        let (masks, short) = Masks::new(&given);
        assert_eq!(short, ["five", "uri"]);
        assert_eq!(masks.hide_text("12345 123456 x://u:12345@host"), "12345 *** ***");
    }

    /// Two that share letters: what is left of the second would else be shown.
    #[test]
    fn overlapping_ones_are_hidden_as_one() {
        let masks = masks(&[("a", "abcdef"), ("b", "defghi"), ("c", "abcdefgh")]);
        assert_eq!(masks.hide_text("<abcdefghi>"), "<***>");
        assert_eq!(masks.hide_text("<abcdefgh>"), "<***>");
        assert_eq!(masks.hide_text("abcdefabcdef"), "******");
    }

    /// A reason is cut at 2,000 bytes by the runner, maybe in the middle of one.
    #[test]
    fn one_that_is_cut_off_at_the_end_is_hidden_from_six_bytes_on() {
        let masks = masks(&[("a", "hunter2-long")]);
        assert_eq!(masks.hide_text("it was hunter2-lo"), "it was ***");
        assert_eq!(masks.hide_text("it was hunte"), "it was hunte");
        assert_eq!(masks.hide(b"it was hunter2-lo", 0, false), b"it was hunter2-lo");
        assert_eq!(masks.hide_text("hunter2-longhunter2"), "******");
    }

    /// Every way to cut a log: the parts, hidden in alone, are together what the whole would be.
    #[test]
    fn no_cut_of_a_log_shows_a_part_of_a_secret() {
        let given = [
            ("a", "one\ntwo\nthree"),
            ("b", "threefold"),
            ("c", "x://u:password@h"),
            // One in the middle of another, and two that overlap themselves.
            ("d", "longer-inside-it"),
            ("e", "inside"),
            ("f", "aaaaaaa"),
            ("g", "-+-+-+-"),
        ];
        let masks = masks(&given);
        let log = "a\none\ntwo\nthreefold\n\none\ntwo\nb x://u:password@h one\ntwo\nthreeone\ntwo\nthree password \
                   longer-inside-it longer-inside \n";
        let log = [log, &"a".repeat(150), "b", &"-+".repeat(70), "\nend\none\ntwo\nth"].concat();
        let without = |shown: &[u8]| String::from_utf8_lossy(shown).replace(HIDDEN, "");
        let whole = without(&masks.hide(log.as_bytes(), 0, true));
        assert_eq!(whole, "a\n\n\none\ntwo\nb     longer- \nb+\nend\n");
        for most in 1..log.len() + 2 {
            let (mut at, mut hidden, mut parts) = (0, 0, Vec::new());
            while at < log.len() {
                let end = log.len().min(at + most + usize::try_from(masks.reach()).unwrap());
                let (cut, until) = masks.cut(&log.as_bytes()[at..end], hidden.max(at) - at, most, end < log.len());
                assert!(cut > 0, "stuck at {at} with at most {most}");
                hidden = at + until;
                let part = masks.hide(&log.as_bytes()[at..at + cut], hidden.max(at) - at, at + cut == log.len());
                assert!(part.len() <= most.max(HIDDEN.len()), "a part longer than {most}");
                parts.extend(part);
                at += cut;
            }
            assert_eq!(without(&parts), whole, "at most {most}");
        }
    }

    /// As the log grows: what may still become a secret waits, and nothing else does.
    #[test]
    fn what_may_become_a_secret_waits_for_what_follows() {
        let masks = masks(&[("a", "one\ntwo\nthree")]);
        let cut = |log: &str| masks.cut(log.as_bytes(), 0, 1_000, true).0;
        assert_eq!(cut("a line\n"), 7);
        assert_eq!(cut("a line\none\n"), 7);
        assert_eq!(cut("one\ntwo\n"), 0, "all of it may be one");
        assert_eq!(cut("one\ntwo\nx\n"), 10);
        assert_eq!(cut("one\ntwo\nthree"), 13);
        assert_eq!(masks.cut(b"a line\none\n", 0, 1_000, false).0, 11, "nothing follows");
    }

    #[test]
    fn json_holds_a_secret_in_a_string_a_key_or_a_number() {
        let masks = masks(&[("pin", "123456"), ("key", "a\"b\\c/d")]);
        for (json, held) in [
            (r#"{"a": [1, "x123456y"]}"#, Some("pin")),
            ("1234567", Some("pin")),
            (r#"{"a\u0022b\u005cc\/d": null}"#, Some("key")),
            (r#"["a\"b", "\\c/d"]"#, None),
        ] {
            assert_eq!(masks.held_by_json(json), held, "{json}");
        }
    }
}
