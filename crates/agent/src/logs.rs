//! What each attempt prints, sent to object storage while it runs and after (0019). The attempt's process writes to a
//! file of its own; what is new in the file goes out as objects numbered from 0, each written once, and an `end` object
//! follows once the attempt is over and all of them are stored. Then the file goes.
//!
//! What is stored of an attempt that declares secrets has none of them (0037): a chunk ends where no secret is cut in two,
//! and each is hidden in before it is sent. The file itself is as the task wrote it. An agent that finds the log of an
//! earlier one does not know the secrets, and sends no more of it.
//!
//! No attempt waits for any of it. It runs on a thread of its own, which also reads the files: a slow or hung disk or
//! store holds up logs and nothing else. An agent that stops leaves the rest to the next one.

use std::collections::HashMap;
use std::fs::{self, File, TryLockError};
use std::hash::{DefaultHasher, Hash as _, Hasher as _};
use std::io::{self, Read as _, Seek as _, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, SystemTime};

use ostro_blob::{LOG_CHUNK, LOG_END, MOST_LOG_BYTES, log_chunk};
use serde_json::json;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::time::{Instant, sleep};
use tracing::{error, info, warn};

use crate::secrets::{Masks, Slot};
use crate::spool::{Cursor, Key};
use crate::storage::{Place, Storage};

/// What is unsent waits this many times longer once the attempt is older than `OLD`: a task that runs for hours would
/// otherwise leave thousands of small objects.
const OLD_FACTOR: u32 = 5;
const OLD: Duration = Duration::from_secs(10 * 60);
/// A file is looked at this many times in the time that what is unsent may wait.
const LOOKS: u32 = 4;
/// At most this many logs talk to the store at once; `FILES_LOGS` in `main.rs` counts them.
pub const PLACES: usize = 8;
/// At most this many of them are taken by logs whose attempt is over, so that no backlog of those holds up what a
/// reader follows live.
const FINISHED: usize = 6;
/// The pause after a failure doubles from the first to the second.
const PAUSE: Duration = Duration::from_millis(250);
const PAUSE_MAX: Duration = Duration::from_secs(30);
/// How often the agent repeats that logs cannot be shipped, while one cannot.
const FAILING_LOG: Duration = Duration::from_secs(60);

/// The end of a log whose agent ended before it was sent, if its attempt declares secrets.
const NOT_KEPT: &str =
    "[the agent ended before the rest of this log was sent: it was not kept, as it may hold a secret]\n";

enum Told {
    Began(Cursor, Slot),
    /// No process of the attempt is left.
    Over(Key),
}

/// Dropped, it stops where it is.
pub struct Logs {
    directory: PathBuf,
    tell: mpsc::UnboundedSender<Told>,
}

impl Logs {
    /// Ships the logs in `directory`, first those that an earlier agent `left`.
    pub fn start(directory: &Path, storage: &Storage, flush: Duration, left: Vec<Cursor>) -> io::Result<Self> {
        // The runner host need not stay in the directory it was started in.
        let directory = std::path::absolute(directory)?;
        let (tell, told) = mpsc::unbounded_channel();
        let shipper = Shipper {
            directory: directory.clone(),
            storage: storage.apart(),
            flush,
            places: Semaphore::new(PLACES),
            finished: Semaphore::new(FINISHED),
            trouble: Mutex::default(),
        };
        std::thread::Builder::new().name("logs".into()).spawn(move || {
            // Made here: a runtime must not be dropped inside the agent's.
            match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(runtime) => runtime.block_on(run(Arc::new(shipper), told, left)),
                Err(error) => error!("no log is shipped, and output goes to one file: {error}"),
            }
        })?;
        Ok(Self { directory, tell })
    }

    /// The file that a new attempt's process is to write to; `None` if it must do without. `masks`, of one that declares
    /// secrets, are set before its process gets them: until then nothing is sent, and then only what they leave.
    pub fn begin(&self, task: u32, place: Place, masks: Option<Slot>) -> Option<String> {
        let cursor = Cursor { task, place, secret: masks.is_some(), ..Cursor::default() };
        // With the longest last segment: every chunk's key must fit the store, not only their prefix.
        if let Err(error) = cursor.place.log(&log_chunk(0)) {
            warn!(key = ?cursor.key(), "its output is not shipped: {error}");
            return None;
        }
        let path = self.directory.join(cursor.name()).to_str()?.to_owned();
        self.tell.send(Told::Began(cursor, masks.unwrap_or_default())).ok()?;
        Some(path)
    }

    /// To be called once no process of the attempt is left.
    pub fn over(&self) -> impl FnOnce(Key) + Send + use<> {
        let tell = self.tell.clone();
        move |key| drop(tell.send(Told::Over(key)))
    }
}

/// Until the agent stops telling: what is still under way then is dropped where it stands.
async fn run(shipper: Arc<Shipper>, mut told: mpsc::UnboundedReceiver<Told>, left: Vec<Cursor>) {
    if !left.is_empty() {
        info!(logs = left.len(), "shipping the logs an earlier agent left");
    }
    for cursor in left {
        let (ended, over) = oneshot::channel();
        let _ = ended.send(());
        tokio::spawn(shipper.clone().ship(cursor, true, Slot::default(), over));
    }
    let mut running = HashMap::new();
    while let Some(told) = told.recv().await {
        match told {
            Told::Began(cursor, masks) => {
                let (ended, over) = oneshot::channel();
                running.insert(cursor.key(), ended);
                tokio::spawn(shipper.clone().ship(cursor, false, masks, over));
            }
            Told::Over(key) => {
                if let Some(ended) = running.remove(&key) {
                    let _ = ended.send(());
                }
            }
        }
    }
}

/// When what is unsent in one file is due.
struct Pace {
    flush: Duration,
    began: Instant,
    /// The latest look at which nothing was unsent: what is unsent now was printed after it.
    clean: Instant,
    /// The length at the first look that found something unsent.
    first: Option<u64>,
}

impl Pace {
    fn new(flush: Duration, now: Instant) -> Self {
        Self { flush, began: now, clean: now, first: None }
    }

    fn wait(&self, now: Instant) -> Duration {
        if now.duration_since(self.began) > OLD { self.flush * OLD_FACTOR } else { self.flush }
    }

    /// Nothing is unsent.
    fn nothing(&mut self, now: Instant) {
        (self.clean, self.first) = (now, None);
    }

    /// When the bytes from `at` to `end` are to go.
    fn due(&mut self, at: u64, end: u64, now: Instant) -> Instant {
        self.first.get_or_insert(end);
        if end - at >= LOG_CHUNK { now } else { self.clean + self.wait(now) }
    }

    /// A chunk up to `at` has gone, of what was there at `now`. The end of a line that was not whole may be left: it
    /// is due still if it was there at the first look, and was printed since otherwise.
    fn sent(&mut self, at: u64, now: Instant) {
        if self.first.is_none_or(|first| at >= first) {
            self.nothing(now);
        }
    }
}

struct Pauses(Duration);

impl Pauses {
    async fn next(&mut self) {
        sleep(self.0).await;
        self.0 = (self.0 * 2).min(PAUSE_MAX);
    }
}

/// What the agent's own log says of a store that does not take logs: for all together, since thousands may wait.
#[derive(Default)]
struct Trouble {
    /// Logs with a request that is not answered yet.
    waiting: usize,
    /// Those of them whose request has failed.
    failing: usize,
    said: Option<Instant>,
    /// That it works again is still to be said.
    told: bool,
}

impl Trouble {
    /// A request failed, for the `first` time or once more. How many logs wait, if it is time to say so.
    fn failed(&mut self, first: bool, now: Instant) -> Option<usize> {
        self.failing += usize::from(first);
        if self.said.is_some_and(|said| now - said < FAILING_LOG) {
            return None;
        }
        (self.said, self.told) = (Some(now), true);
        Some(self.waiting)
    }

    /// A request is over, which had `failed` before or not: `by_the_store`, or because there is nothing to ask any more.
    /// True if it is to be said that none fails any more.
    fn answered(&mut self, failed: bool, by_the_store: bool) -> bool {
        self.waiting -= 1;
        self.failing -= usize::from(failed);
        self.failing == 0 && by_the_store && std::mem::take(&mut self.told)
    }
}

struct Shipper {
    directory: PathBuf,
    storage: Storage,
    flush: Duration,
    places: Semaphore,
    finished: Semaphore,
    trouble: Mutex<Trouble>,
}

impl Shipper {
    /// `left`: by an earlier agent.
    async fn ship(self: Arc<Self>, mut log: Cursor, left: bool, masks: Slot, over: oneshot::Receiver<()>) {
        let prefix = match log.place.log("") {
            Ok(prefix) => prefix,
            Err(error) => return error!(key = ?log.key(), "its log cannot be shipped: {error}"),
        };
        let path = self.directory.join(log.name());
        // Before the attempt starts, which another trip to the leader and a synced record come before.
        self.note(&log).await;
        if left && !log.ended {
            self.resume(&mut log, &path, &prefix).await;
        }
        if !log.ended {
            if left && log.secret {
                self.give_up(&mut log, &path, &prefix).await;
            } else {
                self.tail(&mut log, &path, &prefix, &masks, over).await;
            }
            let end = json!({"chunks": log.chunks, "bytes": log.bytes, "cut": log.cut}).to_string();
            self.put(false, &format!("{prefix}{LOG_END}"), || Ok(Some(end.clone().into_bytes()))).await;
            // Before the file goes, or changes under a process that outlived the attempt: the next agent must not count
            // the log again from what is left.
            log.ended = true;
            self.note(&log).await;
        }
        self.remove(&log, &path).await;
    }

    /// Goes on after what the store has. The cursor may be a chunk behind if the agent was killed, and more if the
    /// machine went down: neither it nor the log is synced, so either may have lost its end. What is stored stays as it
    /// is, whatever is left of the file; what neither has is lost.
    async fn resume(&self, log: &mut Cursor, path: &Path, prefix: &str) {
        if self.get(false, &format!("{prefix}{LOG_END}")).await.is_some() {
            log.ended = true;
            return;
        }
        if log.secret {
            return;
        }
        log.at += self.stored(false, log, prefix).await;
        let length = self.length(log, path).await;
        log.at = log.at.min(length);
        log.next = log.next.filter(|next| (log.at + 1..=length).contains(next));
    }

    /// Says in a last chunk that the rest is not kept.
    async fn give_up(&self, log: &mut Cursor, path: &Path, prefix: &str) {
        // It was saved as one that is cut, for agents from before secrets.
        log.cut = log.bytes > MOST_LOG_BYTES;
        self.stored(false, log, prefix).await;
        if !log.cut && self.length(log, path).await > log.at {
            let key = format!("{prefix}{}", log_chunk(log.chunks));
            log.bytes += self.put(false, &key, || Ok(Some(NOT_KEPT.into()))).await.unwrap_or_default();
            log.chunks += 1;
        }
    }

    /// Counts the chunks that the store has after those the cursor knows of, and returns how much of the file they are.
    async fn stored(&self, live: bool, log: &mut Cursor, prefix: &str) -> u64 {
        let mut of_file = 0;
        while !log.cut {
            let key = format!("{prefix}{}", log_chunk(log.chunks));
            let Some(body) = self.get(live, &key).await else { break };
            let bytes = body.len() as u64;
            log.cut = log.bytes >= MOST_LOG_BYTES;
            of_file += if log.cut { 0 } else { bytes };
            log.bytes += bytes;
            log.chunks += 1;
            log.next = None;
        }
        of_file
    }

    /// Sends the file's bytes as they come, until the attempt is `over` and all that was there then is stored. What a
    /// process that outlived the attempt writes later is not the attempt's.
    async fn tail(&self, log: &mut Cursor, path: &Path, prefix: &str, masks: &Slot, mut over: oneshot::Receiver<()>) {
        let mut pace = Pace::new(self.flush, Instant::now());
        // The length once the attempt was over.
        let (mut ended, mut whole) = (false, None);
        let mut emptied = false;
        loop {
            ended = ended || over.try_recv().is_ok();
            let length = self.length(log, path).await;
            let now = Instant::now();
            // On Linux a shell's `> /dev/stderr` opens the file anew and empties it: what is there now is new.
            if emptied || length < log.at {
                (log.at, log.hidden, log.next, whole, emptied) = (0, 0, None, None, false);
                pace.nothing(now);
            }
            if ended && whole.is_none() {
                whole = Some(length);
            }
            let end = whole.unwrap_or(length);
            // What may turn out to be a secret is not there yet, and will be by the end.
            let held = log.secret
                && whole.is_none()
                && log.at < end
                // At the bound only the line that says so is to come, and no more of the log.
                && log.bytes < MOST_LOG_BYTES
                && match masks.get() {
                    Some(masks) => cut(log, path, end, masks, true).is_ok_and(|cut| cut.next == log.at),
                    None => true,
                };
            let end = if held { log.at } else { end };
            let due = if log.at >= end || log.cut {
                if whole.is_some() {
                    return;
                }
                pace.nothing(now);
                now + pace.wait(now)
            } else {
                pace.due(log.at, end, now)
            };
            if log.at < end && !log.cut && (due <= now || whole.is_some() || log.next.is_some()) {
                let live = whole.is_none();
                if self.chunk(live, log, path, prefix, masks, end).await {
                    pace.sent(log.at, now);
                } else {
                    // In memory only: the cursor on disk has the old place until the next chunk is fixed, which takes
                    // a store that answers. An agent that takes over before that goes on from the old place.
                    emptied = true;
                    // A try that was not answered may have stored the chunk all the same.
                    self.stored(live, log, prefix).await;
                }
                continue;
            }
            tokio::select! {
                told = &mut over, if !ended => match told {
                    Ok(()) => ended = true,
                    // Nobody tells any more: the agent is stopping.
                    Err(_) => std::future::pending().await,
                },
                () = sleep((due - now).min(pace.wait(now) / LOOKS)) => {}
            }
        }
    }

    /// Stores the next chunk of what is in the file up to `end`. False if the file has it no more: it was emptied.
    async fn chunk(&self, live: bool, log: &mut Cursor, path: &Path, prefix: &str, masks: &Slot, end: u64) -> bool {
        let key = format!("{prefix}{}", log_chunk(log.chunks));
        if log.bytes >= MOST_LOG_BYTES {
            // On a line of its own.
            let before = log.at.saturating_sub(1);
            let whole_line = read(path, before, log.at).is_ok_and(|bytes| matches!(bytes.as_slice(), [] | [b'\n']));
            let (break_, most) = (if whole_line { "" } else { "\n" }, MOST_LOG_BYTES >> 20);
            let text = format!("{break_}[the log is longer than {most} MiB: the rest was not kept]\n");
            log.bytes += self.put(live, &key, || Ok(Some(text.clone().into_bytes()))).await.unwrap_or_default();
            log.chunks += 1;
            log.cut = true;
            return true;
        }
        // The bytes that the chunk is cut from, or for one that an earlier agent cut those of the first try, which may be
        // stored although it failed: nothing else is sent under this number.
        let (next, first) = match log.next {
            Some(next) => (next, OnceLock::new()),
            None => self.fix(live, log, path, masks, end).await,
        };
        let body = || body(log, path, next, masks.get(), &first, !live && next == end);
        let Some(bytes) = self.put(live, &key, body).await else {
            return false;
        };
        log.bytes += bytes;
        log.chunks += 1;
        (log.at, log.next) = (next, None);
        true
    }

    /// Decides where the next chunk ends and returns once that is in the cursor's file. With what tells its bytes.
    async fn fix(&self, live: bool, log: &mut Cursor, path: &Path, masks: &Slot, end: u64) -> (u64, OnceLock<u64>) {
        let mut pauses = Pauses(PAUSE);
        let none = Masks::default();
        let masks = masks.get().unwrap_or(&none);
        let cut = loop {
            match cut(log, path, end, masks, live) {
                Ok(cut) => break cut,
                Err(error) => error!(key = ?log.key(), "cannot read its log: {error}"),
            }
            pauses.next().await;
        };
        (log.next, log.hidden) = (Some(cut.next), cut.hidden);
        self.note(log).await;
        (cut.next, OnceLock::from(cut.bytes))
    }

    /// `None` if nothing is stored at `key`.
    async fn get(&self, live: bool, key: &str) -> Option<Vec<u8>> {
        let get = || async {
            self.storage
                .get(key, LOG_CHUNK as usize, SystemTime::now())
                .await
                .map(Some)
                .map_err(|fault| fault.to_string())
        };
        self.ask(live, key, get).await.flatten()
    }

    /// Stores what `body` gives at `key` and returns how many bytes that was; `None` if it gives nothing. It is asked
    /// again for every try, so that a store that is away does not fill the memory.
    async fn put(&self, live: bool, key: &str, body: impl Fn() -> io::Result<Option<Vec<u8>>>) -> Option<u64> {
        let put = || async {
            let Some(body) = body().map_err(|error| format!("it cannot be read: {error}"))? else {
                return Ok(None);
            };
            let bytes = body.len() as u64;
            self.storage
                .put(key, body, SystemTime::now())
                .await
                .map(|()| Some(bytes))
                .map_err(|fault| fault.to_string())
        };
        self.ask(live, key, put).await
    }

    /// Makes a request of the store until it works, with a growing pause in which no place is held.
    /// `live`: for an attempt that still runs.
    /// `None` if there was nothing to ask.
    async fn ask<T, F: Future<Output = Result<Option<T>, String>>>(
        &self,
        live: bool,
        key: &str,
        request: impl Fn() -> F,
    ) -> Option<T> {
        let mut pauses = Pauses(PAUSE);
        let trouble = || self.trouble.lock().unwrap_or_else(PoisonError::into_inner);
        trouble().waiting += 1;
        let mut failed = false;
        loop {
            let turn = if live { None } else { Some(self.finished.acquire().await) };
            let place = self.places.acquire().await;
            let answer = request().await;
            drop((place, turn));
            match answer {
                Ok(answer) => {
                    if trouble().answered(failed, answer.is_some()) {
                        info!("shipping logs works again");
                    }
                    return answer;
                }
                Err(fault) => {
                    if let Some(waiting) = trouble().failed(!failed, Instant::now()) {
                        warn!(
                            "cannot ship a log, tried again until it can be: {key}: {fault}; logs waiting: {waiting}"
                        );
                    }
                    failed = true;
                }
            }
            pauses.next().await;
        }
    }

    /// The length of the log; 0 for a file that is not there: its process has not made it, or could not.
    async fn length(&self, log: &Cursor, path: &Path) -> u64 {
        loop {
            match fs::metadata(path) {
                Ok(found) => return found.len(),
                Err(error) if error.kind() == io::ErrorKind::NotFound => return 0,
                Err(error) => error!(key = ?log.key(), "cannot look at its log: {error}"),
            }
            sleep(PAUSE_MAX).await;
        }
    }

    /// Returns once the cursor is written.
    async fn note(&self, log: &Cursor) {
        let mut pauses = Pauses(PAUSE);
        while let Err(error) = log.save(&self.directory) {
            error!(key = ?log.key(), "cannot write the cursor of its log: {error}");
            pauses.next().await;
        }
    }

    /// Removes the file and its cursor, once no process holds the file: the next agent knows by it that the process
    /// is there.
    async fn remove(&self, log: &Cursor, path: &Path) {
        let mut told = false;
        loop {
            match remove_free(path) {
                Ok(true) => break,
                Ok(false) if !told => {
                    info!(key = ?log.key(), "a process outlived its attempt and holds its log: what it prints is not kept");
                    told = true;
                }
                Ok(false) => {}
                Err(error) => warn!(key = ?log.key(), "cannot remove its log: {error}"),
            }
            sleep(self.flush * OLD_FACTOR).await;
        }
        // After the log: without its cursor a log says nothing of where it belongs.
        if let Err(error) = fs::remove_file(self.directory.join(log.own_name())) {
            warn!(key = ?log.key(), "cannot remove the cursor of its log: {error}");
        }
    }
}

/// Where a chunk ends.
struct Cut {
    next: u64,
    /// Up to where everything is to be hidden.
    hidden: u64,
    /// What tells the bytes up to `next`, with those before the chunk that were looked at.
    bytes: u64,
}

/// How many bytes before what is next to go are looked at with it. A log that was emptied and filled again between two
/// looks may have something to hide across that place, and is not known from one that only grew.
fn before(log: &Cursor, masks: &Masks) -> u64 {
    log.at.min(masks.most_before())
}

/// Where the next chunk ends of what is in the file up to `end`, with `more` to come after that or not.
fn cut(log: &Cursor, path: &Path, end: u64, masks: &Masks, more: bool) -> io::Result<Cut> {
    let most = LOG_CHUNK.min(MOST_LOG_BYTES.saturating_sub(log.bytes));
    let seen = end.min(log.at + most + masks.reach());
    let before = before(log, masks);
    let bytes = read(path, log.at - before, seen)?;
    let size = |bytes: u64| usize::try_from(bytes).unwrap_or(usize::MAX);
    let (before, hidden) = (size(before), size(log.hidden.saturating_sub(log.at)));
    let more = more || seen < end;
    let (cut, hidden) = match masks.across(&bytes, before, more) {
        Some(across) => masks.cut(bytes.get(before..).unwrap_or_default(), hidden.max(across), size(most), more),
        None => (0, hidden),
    };
    let upto = bytes.len().min(before + cut);
    Ok(Cut { next: log.at + cut as u64, hidden: log.at + hidden as u64, bytes: hash(&bytes[..upto]) })
}

/// What is stored of the log up to `next`: `None` if the file does not have the `first` bytes there any more, as it was
/// emptied.
fn body(
    log: &Cursor,
    path: &Path,
    next: u64,
    masks: Option<&Masks>,
    first: &OnceLock<u64>,
    ended: bool,
) -> io::Result<Option<Vec<u8>>> {
    let before = masks.map_or(0, |masks| before(log, masks));
    let bytes = read(path, log.at - before, next)?;
    let same = next > log.at
        && bytes.len() as u64 == next - log.at + before
        && *first.get_or_init(|| hash(&bytes)) == hash(&bytes);
    let of_chunk = bytes.get(usize::try_from(before).unwrap_or(usize::MAX)..).unwrap_or_default();
    let hidden = usize::try_from(log.hidden.saturating_sub(log.at)).unwrap_or(usize::MAX);
    Ok(same.then(|| masks.map_or_else(|| of_chunk.to_vec(), |masks| masks.hide(of_chunk, hidden, ended))))
}

fn hash(bytes: &[u8]) -> u64 {
    let mut hash = DefaultHasher::new();
    bytes.hash(&mut hash);
    hash.finish()
}

/// The bytes from `from` to `to`, or as many of them as there are. Never locks the file: the lock is its writers'.
fn read(path: &Path, from: u64, to: u64) -> io::Result<Vec<u8>> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    file.seek(SeekFrom::Start(from))?;
    let mut bytes = Vec::new();
    file.take(to.saturating_sub(from)).read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// Removes the file unless a process holds it, which only one that has it as its output does.
fn remove_free(path: &Path) -> io::Result<bool> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(true),
        Err(error) => return Err(error),
    };
    match file.try_lock() {
        Ok(()) => fs::remove_file(path).map(|()| true),
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(error)) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FLUSH: Duration = Duration::from_secs(2);

    /// What is unsent goes 2 s after the last look that found nothing, so at most 2 s after it was printed; 10 s once
    /// the attempt is older than 10 minutes; at once when a chunk is full.
    #[test]
    fn what_is_unsent_waits_two_seconds_ten_in_an_old_attempt_and_no_longer_than_a_chunk_takes_to_fill() {
        let began = Instant::now();
        let at = |ms: u64| began + Duration::from_millis(ms);
        let mut pace = Pace::new(FLUSH, began);
        pace.nothing(at(500));
        assert_eq!(pace.due(0, 7, at(1_000)), at(2_500), "printed after the look at 500 ms");
        assert_eq!(pace.due(0, 900, at(1_500)), at(2_500), "more bytes put it off");
        assert_eq!(pace.due(0, LOG_CHUNK, at(1_600)), at(1_600), "a full chunk waits");
        let old = 10 * 60 * 1000 + 1;
        pace.nothing(at(old));
        assert_eq!(pace.due(7, 8, at(old + 100)), at(old + 10_000));
    }

    /// A store that is away while thousands of logs wait: one line a minute with their number, however many fail, and
    /// one once none fails any more. A store that comes and goes does not make it more.
    #[test]
    fn that_logs_cannot_be_shipped_is_said_once_a_minute_for_all_of_them() {
        let began = Instant::now();
        let at = |s: u64| began + Duration::from_secs(s);
        let mut trouble = Trouble { waiting: 2_000, ..Trouble::default() };
        let first: Vec<_> = (0..2_000).filter_map(|_| trouble.failed(true, at(0))).collect();
        assert_eq!(first, [2_000]);
        trouble.waiting += 500;
        let again: Vec<_> =
            (1..=120).filter_map(|s| trouble.failed(false, at(s)).map(|waiting| (s, waiting))).collect();
        assert_eq!(again, [(60, 2_500), (120, 2_500)]);

        // Requests that had not failed go through while others still fail.
        assert!((0..500).all(|_| !trouble.answered(false, true)));
        assert!((0..1_999).all(|_| !trouble.answered(true, true)), "said while one still fails");
        assert!(trouble.answered(true, true), "not said once none fails");
        trouble.waiting += 1;
        assert!(!trouble.answered(false, true), "said twice");

        // Away again within the minute, and back before it is said: nothing. Longer: said again.
        trouble.waiting += 1;
        assert_eq!(trouble.failed(true, at(130)), None);
        assert!(!trouble.answered(true, true));
        trouble.waiting += 1;
        assert_eq!(trouble.failed(true, at(170)), None);
        assert_eq!(trouble.failed(false, at(180)), Some(1));
        assert!(trouble.answered(true, true));

        // The only one that fails is given up, as its task emptied the log: the store has not answered. The next one tells.
        trouble.waiting += 2;
        assert_eq!(trouble.failed(true, at(240)), Some(2));
        assert!(!trouble.answered(true, false), "said while the store is away");
        assert!(trouble.answered(false, true), "not said once it answers");
    }

    /// A task that prints whole values, some in two halves, and empties its log in between as it likes: between two looks,
    /// and between the choice of a chunk's end and its sending. What is stored has no part of a value, and is all of the
    /// log if it was never emptied.
    #[test]
    fn nothing_of_a_secret_is_stored_of_a_log_that_is_emptied_and_filled_again_at_random() {
        const VALUES: [&str; 3] = ["alpha1\nbravo2\ncharlie3", "delta4echo5foxtrot6", "xtrot6golf7hotel8"];
        let texts = VALUES.iter().enumerate().map(|(at, value)| (format!("s{at}"), (*value).to_owned())).collect();
        let masks = Masks::new(&texts).0;
        let path = std::env::temp_dir().join(format!("ostro-logs-random-{}", std::process::id()));
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut random = |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) % below
        };
        let (mut refilled, mut hidden) = (0, 0);
        for _ in 0..4_000 {
            fs::write(&path, "").unwrap();
            // What is still to be printed of a value that is half printed: the log is not emptied in the middle of one.
            let (mut rest, mut all, mut emptied) = (String::new(), String::new(), false);
            let mut print = |random: &mut dyn FnMut(u64) -> u64, ends: bool| {
                let empties = rest.is_empty() && !ends && random(3) == 0;
                let mut text = std::mem::take(&mut rest);
                for _ in 0..if ends { 0 } else { random(4) } {
                    if random(2) == 0 {
                        text.push_str(
                            &"-=\n"[..1 + usize::try_from(random(3)).unwrap()].repeat(1 + random(5) as usize),
                        );
                        continue;
                    }
                    let value = VALUES[usize::try_from(random(3)).unwrap()];
                    let half = if random(3) == 0 { random(value.len() as u64) as usize } else { value.len() };
                    text.push_str(&value[..half]);
                    rest.push_str(&value[half..]);
                    if !rest.is_empty() {
                        break;
                    }
                }
                if empties {
                    fs::write(&path, &text).unwrap();
                    (emptied, refilled) = (true, refilled + 1);
                } else {
                    let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
                    io::Write::write_all(&mut file, text.as_bytes()).unwrap();
                }
                all.push_str(&text);
            };
            let mut log = Cursor { secret: true, ..Cursor::default() };
            let (mut stored, looks) = (Vec::new(), 2 + random(6));
            for look in 0..=looks {
                let ended = look == looks;
                print(&mut random, ended);
                let mut gone = false;
                loop {
                    let end = fs::metadata(&path).unwrap().len();
                    if gone || end < log.at {
                        (log.at, log.hidden, gone) = (0, 0, false);
                    }
                    let Cut { next, hidden, bytes } = cut(&log, &path, end, &masks, !ended).unwrap();
                    if log.at >= end || next == log.at {
                        break;
                    }
                    log.hidden = hidden;
                    if !ended && random(4) == 0 {
                        print(&mut random, false);
                    }
                    let first = OnceLock::from(bytes);
                    match body(&log, &path, next, Some(&masks), &first, ended && next == end).unwrap() {
                        Some(chunk) => {
                            stored.extend(chunk);
                            log.at = next;
                        }
                        None => gone = true,
                    }
                }
            }
            let stored = String::from_utf8(stored).unwrap();
            hidden += usize::from(stored.contains("***"));
            for value in VALUES {
                let part = value.as_bytes().windows(6).find(|part| stored.contains(str::from_utf8(part).unwrap()));
                assert_eq!(part.map(String::from_utf8_lossy), None, "stored {stored:?} of {all:?}");
            }
            if !emptied {
                assert_eq!(stored.replace("***", ""), masks.hide_text(&all).replace("***", ""), "of {all:?}");
            }
        }
        fs::remove_file(&path).unwrap();
        assert!(refilled > 2_000 && hidden > 2_000, "{refilled} {hidden}: too little was tried");
    }

    /// Of a line that is not whole when a chunk goes, what the first look saw is due still; what came later has a
    /// time of its own.
    #[test]
    fn the_rest_of_a_chunk_is_due_from_when_it_was_printed() {
        let began = Instant::now();
        let at = |ms: u64| began + Duration::from_millis(ms);
        // "a\nbc" at the first look: "a\n" goes, "bc" is as old.
        let mut pace = Pace::new(FLUSH, began);
        assert_eq!(pace.due(0, 4, at(500)), at(2_000));
        pace.sent(2, at(2_000));
        assert_eq!(pace.due(2, 4, at(2_001)), at(2_000), "due still");
        // "a\n" at the first look, "bc" by the time it goes.
        let mut pace = Pace::new(FLUSH, began);
        pace.due(0, 2, at(500));
        assert_eq!(pace.due(0, 4, at(2_000)), at(2_000));
        pace.sent(2, at(2_000));
        assert_eq!(pace.due(2, 4, at(2_001)), at(4_000));
    }
}
