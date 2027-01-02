//! What must survive the agent: results until they are settled, a record of every attempt whose user code was
//! started, the processes of the runner host, and the newest epoch seen. Every file is written whole: to a side
//! file, synced, renamed, and the directory synced, so a crash leaves the old content or the new one. How much of each
//! attempt's log is stored is kept here too, with less care (`Cursor::save`).
//!
//! The writes run on a thread of their own, in the order they were asked for (see `writer`): a slow or hung disk
//! must not hold up the agent's timers, since no write is needed to decide a kill.

use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::thread::JoinHandle;

use ostro_proto::prost::Message as _;
use ostro_proto::v2 as proto;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tracing::{error, warn};

use crate::procs::Proc;
use crate::storage::Place;

/// An attempt, as its token names it.
pub type Key = (i64, u32, u32, u64);

pub fn key(token: &proto::Token) -> Key {
    (token.run, token.task, token.attempt, token.nonce)
}

pub fn token(key: Key) -> proto::Token {
    let (run, task, attempt, nonce) = key;
    proto::Token { run, task, attempt, nonce }
}

fn name(key: Key) -> String {
    let (run, task, attempt, nonce) = key;
    format!("{run}_{task}_{attempt}_{nonce}")
}

/// An attempt whose user code was started, with the process it runs in.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub key: Key,
    pub process: Proc,
}

/// How much of an attempt's log the store has. The log is the file of its name in `logs`, this one beside it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Cursor {
    /// The task's position in its flow: with `place`, the attempt's key.
    pub task: u32,
    pub place: Place,
    /// Chunks stored, and their bytes together.
    pub chunks: u32,
    pub bytes: u64,
    /// Where in the file the next chunk begins, and ends once that is decided. That is on disk before the chunk is
    /// sent: if the agent dies then, its request may still arrive after the next one asked the store what it has, and
    /// that one sends the same bytes under the number.
    pub at: u64,
    pub next: Option<u64>,
    /// The log is longer than what is kept of it: the last chunk says so.
    pub cut: bool,
    /// The `end` object is stored, and the file only waits for a process that still holds it.
    pub ended: bool,
    /// The attempt declares secrets. What is in the file may hold one, and only the agent that gave them to it knows
    /// what to hide: a later one sends nothing more of it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub secret: bool,
    /// What is before this place in the file is to be hidden. Of use to this agent alone.
    #[serde(skip)]
    pub hidden: u64,
}

impl Cursor {
    pub fn key(&self) -> Key {
        (self.place.run, self.task, self.place.attempt, self.place.nonce)
    }

    /// The log's name in `logs`.
    pub fn name(&self) -> String {
        name(self.key())
    }

    /// The name of its own file there.
    pub fn own_name(&self) -> String {
        format!("{}.{CURSOR}", self.name())
    }

    /// Written whole or not at all, whenever this process is killed; not synced, unlike the rest of the spool. The log
    /// itself is not either, so after a crash of the machine nothing is certain of it anyway, and syncs of it would
    /// compete with those that the starts of attempts wait for (0019).
    pub fn save(&self, logs: &Path) -> io::Result<()> {
        let path = logs.join(self.own_name());
        let part = path.with_extension("part");
        // An agent from before secrets does not know the field, and would send the rest as it is. Of a log that is cut it
        // sends nothing more.
        let saved = Self { cut: self.cut || self.secret, ..self.clone() };
        fs::write(&part, serde_json::to_vec(&saved)?)?;
        fs::rename(part, path)
    }
}

/// Locked by every agent for as long as it lives, so two never share a directory.
const LOCK: &str = "lock";
/// Locked by the agent and inherited by the runner host as its output, and so by every process it starts that keeps
/// that output: an earlier agent's processes are gone once nobody holds it.
pub const PROCESSES: &str = "processes";
/// A file for what each attempt prints, locked by its process as `PROCESSES` is by the runner host: a task's process
/// lets go of that one only once it holds its own.
const LOGS: &str = "logs";
const CURSOR: &str = "cursor";
const HOST: &str = "host";
const EPOCH: &str = "epoch";

pub struct Spool {
    running: PathBuf,
    results: PathBuf,
    logs: PathBuf,
    directory: PathBuf,
    _lock: File,
}

/// What an earlier agent left behind.
pub struct Earlier {
    /// Results not settled yet, in the order of their tokens.
    pub results: Vec<proto::Result>,
    pub running: Vec<Record>,
    /// Logs not whole in the store yet.
    pub logs: Vec<Cursor>,
    pub host: Option<Proc>,
    pub epoch: i64,
}

impl Spool {
    pub fn open(directory: &Path) -> io::Result<(Self, Earlier)> {
        let (running, results, logs) = (directory.join("running"), directory.join("results"), directory.join(LOGS));
        for directory in [&running, &results, &logs] {
            fs::create_dir_all(directory)?;
        }
        let lock = File::create(directory.join(LOCK))?;
        lock.try_lock().map_err(|error| io::Error::other(format!("another agent uses this directory: {error}")))?;
        let broken = directory.join("broken");
        let mut held = BTreeMap::new();
        for path in whole_files(&results)? {
            let decode = |bytes: &[u8]| proto::Result::decode(bytes).ok().filter(|result| result.outcome.is_some());
            let named = |result: &proto::Result| result.token.as_ref().map(|token| name(key(token)));
            if let Some(result) = load(&path, &broken, decode, named)? {
                held.insert(result.token.as_ref().map(key).unwrap_or_default(), result);
            }
        }
        let mut records = Vec::new();
        for path in whole_files(&running)? {
            let decode = |bytes: &[u8]| serde_json::from_slice::<Record>(bytes).ok();
            if let Some(record) = load(&path, &broken, decode, |record: &Record| Some(name(record.key)))? {
                records.push(record);
            }
        }
        // A directory lists its files in no order: by key, as the results are.
        records.sort_unstable_by_key(|record| record.key);
        let mut cursors = Vec::new();
        for path in whole_files(&logs)?.into_iter().filter(|path| path.extension().is_some()) {
            let decode = |bytes: &[u8]| serde_json::from_slice::<Cursor>(bytes).ok();
            if let Some(cursor) = load(&path, &broken, decode, |cursor: &Cursor| Some(cursor.own_name()))? {
                cursors.push(cursor);
            }
        }
        let host = read_json(&directory.join(HOST));
        let epoch = read_epoch(&directory.join(EPOCH))?;
        let spool = Self { running, results, logs, directory: directory.to_owned(), _lock: lock };
        Ok((spool, Earlier { results: held.into_values().collect(), running: records, logs: cursors, host, epoch }))
    }

    /// Where the attempts' logs are.
    pub fn logs(&self) -> &Path {
        &self.logs
    }

    /// Whether a process of an earlier agent still holds the file of its attempt's log. To be asked only once
    /// `PROCESSES` is free: until then a process may be on its way from that file to its own.
    pub fn log_held(&self) -> io::Result<bool> {
        for path in log_files(&self.logs)? {
            match File::open(path)?.try_lock() {
                Ok(()) => {}
                Err(TryLockError::WouldBlock) => return Ok(true),
                Err(TryLockError::Error(error)) => return Err(error),
            }
        }
        Ok(false)
    }

    /// Puts aside the logs whose cursor is not among `known`: nothing says where they belong. Most are of a process
    /// forked for an attempt that was given up before, and are empty. To be asked only while none is held.
    pub fn put_aside(&self, known: &[Cursor]) -> io::Result<()> {
        let known: HashSet<String> = known.iter().map(Cursor::name).collect();
        for path in log_files(&self.logs)? {
            let name = path.file_name().and_then(|name| name.to_str()).unwrap_or_default();
            if known.contains(name) {
                continue;
            }
            if fs::metadata(&path)?.len() == 0 {
                fs::remove_file(path)?;
                continue;
            }
            let broken = self.directory.join("broken");
            let aside = broken.join(format!("{LOGS}-{name}"));
            warn!("{} is the log of no known attempt, moved to {}", path.display(), aside.display());
            fs::create_dir_all(&broken)?;
            fs::rename(path, aside)?;
        }
        Ok(())
    }

    /// Does `writes` in the order asked for, and says how each went, in the same order. They are cut into runs in
    /// which no attempt and not the epoch comes twice, each done as one batch after the one before: a batch puts all
    /// its files before it removes any, which keeps the order asked for only while no two of its writes touch one file.
    pub fn apply(&self, writes: &[Write]) -> Vec<io::Result<()>> {
        let mut done = Vec::with_capacity(writes.len());
        let (mut start, mut touched) = (0, HashSet::new());
        for (at, write) in writes.iter().enumerate() {
            if !touched.insert(target(write)) {
                done.extend(self.batch(&writes[start..at]));
                (start, touched) = (at, HashSet::from([target(write)]));
            }
        }
        done.extend(self.batch(&writes[start..]));
        done
    }

    /// Does `writes`, none of which touch one file, as one batch. Every file is written whole and synced and renamed
    /// into place; then each directory that took one is synced once, which makes every rename into it durable; only
    /// then is anything removed. So everything the batch wrote is on disk before it returns, and a record never goes
    /// before its attempt's result is on disk: should the agent stop before a result the disk refused is settled, the
    /// record has the next agent report a failure.
    fn batch(&self, writes: &[Write]) -> Vec<io::Result<()>> {
        let files: Vec<Option<(&Path, PathBuf, Vec<u8>)>> = writes
            .iter()
            .map(|write| {
                let (directory, file, content) = match write {
                    Write::Record(record) => (&self.running, name(record.key), serde_json::to_vec(record).ok()?),
                    Write::Finish(result) => (&self.results, name(result_key(result)), result.encode_to_vec()),
                    Write::Epoch(epoch) => (&self.directory, EPOCH.to_owned(), serde_json::to_vec(epoch).ok()?),
                    Write::Unrecord(_) | Write::Forget(_) => return None,
                };
                Some((directory.as_path(), directory.join(file), content))
            })
            .collect();
        let synced = synced_side_by_side(&files);
        let mut done: Vec<(Option<&Path>, io::Result<()>)> = writes
            .iter()
            .zip(files.iter().zip(synced))
            .map(|(write, (file, synced))| match file {
                Some((directory, path, _)) => (Some(*directory), synced.and_then(|()| renamed(path))),
                None if matches!(write, Write::Unrecord(_) | Write::Forget(_)) => (None, Ok(())),
                None => (None, Err(io::Error::other("cannot encode it"))),
            })
            .collect();
        let mut directories: Vec<&Path> = done.iter().filter(|(_, put)| put.is_ok()).filter_map(|(d, _)| *d).collect();
        directories.sort_unstable();
        directories.dedup();
        for directory in directories {
            if let Err(error) = sync_directory(directory) {
                for (_, put) in done.iter_mut().filter(|(into, put)| *into == Some(directory) && put.is_ok()) {
                    *put = Err(io::Error::new(error.kind(), error.to_string()));
                }
            }
        }
        let mut removed = false;
        for (write, (_, put)) in writes.iter().zip(&done) {
            let key = match write {
                Write::Finish(result) if put.is_ok() => result_key(result),
                Write::Unrecord(key) => *key,
                Write::Forget(key) => {
                    drop(fs::remove_file(self.results.join(name(*key))));
                    *key
                }
                Write::Record(_) | Write::Finish(_) | Write::Epoch(_) => continue,
            };
            let record = self.running.join(name(key));
            note("removed", &record);
            drop(fs::remove_file(record));
            removed = true;
        }
        if removed {
            drop(sync_directory(&self.running));
        }
        done.into_iter().map(|(_, put)| put).collect()
    }

    fn one(&self, write: Write) -> io::Result<()> {
        self.apply(&[write]).pop().unwrap_or(Ok(()))
    }

    /// The attempt's processes are gone and nothing will be reported.
    pub fn unrecord(&self, key: Key) {
        drop(self.one(Write::Unrecord(key)));
    }

    /// The record goes only once the result is on disk.
    pub fn finish(&self, result: &proto::Result) -> io::Result<()> {
        self.one(Write::Finish(result.clone()))
    }

    #[cfg(test)]
    pub fn record(&self, record: &Record) -> io::Result<()> {
        self.one(Write::Record(record.clone()))
    }

    /// The core has settled it. The record is there still when the result could not be written.
    #[cfg(test)]
    pub fn forget(&self, key: Key) {
        drop(self.one(Write::Forget(key)));
    }

    #[cfg(test)]
    pub fn save_epoch(&self, epoch: i64) -> io::Result<()> {
        self.one(Write::Epoch(epoch))
    }
}

fn result_key(result: &proto::Result) -> Key {
    result.token.as_ref().map(key).unwrap_or_default()
}

/// The attempt whose files a write touches, or `None` for the epoch.
fn target(write: &Write) -> Option<Key> {
    match write {
        Write::Record(record) => Some(record.key),
        Write::Finish(result) => Some(result_key(result)),
        Write::Unrecord(key) | Write::Forget(key) => Some(*key),
        Write::Epoch(_) => None,
    }
}

pub enum Write {
    /// Before the attempt's user code starts.
    Record(Record),
    Unrecord(Key),
    Finish(proto::Result),
    /// The core has settled it.
    Forget(Key),
    Epoch(i64),
}

/// What the agent waits for.
pub enum Written {
    Recorded(Key, Result<(), String>),
    /// On disk (`true`), or refused by it: either way it may be sent now.
    Finished(proto::Result, bool),
    /// Whether the epoch is on disk.
    Epoch(bool),
}

pub struct Disk {
    pub writes: mpsc::UnboundedSender<Write>,
    pub written: mpsc::UnboundedReceiver<Written>,
    /// Ends once every write asked for is done and `writes` is dropped.
    pub thread: JoinHandle<()>,
}

/// Runs the writes on a thread of their own, in the order they were asked for, so a later write never overtakes an
/// earlier one for the same attempt. What queues while the disk syncs goes to `Spool::apply` together: a sync of a
/// directory then covers every write of a batch, and none is answered before the last sync of all.
pub fn writer(spool: Spool) -> io::Result<Disk> {
    let (writes, mut queue) = mpsc::unbounded_channel();
    let (done, written) = mpsc::unbounded_channel();
    let thread = std::thread::Builder::new().name("spool".into()).spawn(move || {
        while let Some(first) = queue.blocking_recv() {
            let mut batch = vec![first];
            while let Ok(write) = queue.try_recv() {
                batch.push(write);
            }
            let outcomes = spool.apply(&batch);
            for (write, outcome) in batch.into_iter().zip(outcomes) {
                let answer = match write {
                    Write::Record(record) => Written::Recorded(record.key, outcome.map_err(|error| error.to_string())),
                    Write::Finish(result) => {
                        if let Err(error) = &outcome {
                            error!(key = ?result.token, "cannot keep a result on disk, only in memory: {error}");
                        }
                        Written::Finished(result, outcome.is_ok())
                    }
                    Write::Epoch(_) => {
                        if let Err(error) = &outcome {
                            error!("cannot keep the epoch on disk: {error}");
                        }
                        Written::Epoch(outcome.is_ok())
                    }
                    Write::Unrecord(_) | Write::Forget(_) => continue,
                };
                drop(done.send(answer));
            }
        }
    })?;
    Ok(Disk { writes, written, thread })
}

/// The runner host's process, for the next agent to end. Its own function: the host is started apart from the spool.
pub fn record_host(directory: &Path, host: &Proc) -> io::Result<()> {
    write(&directory.join(HOST), &serde_json::to_vec(host)?)
}

/// 0 when there is none yet. One that cannot be read is an error, not 0: messages of a deposed leader would be taken
/// again.
fn read_epoch(path: &Path) -> io::Result<i64> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(io::Error::new(error.kind(), format!("cannot read {}: {error}", path.display()))),
    };
    serde_json::from_slice(&bytes).map_err(|error| {
        let path = path.display();
        io::Error::other(format!("{path} does not hold an epoch ({error}): the agent does not start on a guess"))
    })
}

fn read_json<T: DeserializeOwned>(path: &Path) -> Option<T> {
    serde_json::from_slice(&fs::read(path).ok()?).ok()
}

/// All or nothing, even if the process or the machine dies halfway.
fn write(path: &Path, content: &[u8]) -> io::Result<()> {
    put(path, content)?;
    path.parent().map_or(Ok(()), sync_directory)
}

/// Whole or not at all under its name once its directory is synced: the content is synced before the rename.
fn put(path: &Path, content: &[u8]) -> io::Result<()> {
    synced_part(path, content)?;
    renamed(path)
}

fn renamed(path: &Path) -> io::Result<()> {
    fs::rename(path.with_extension("part"), path)?;
    note("renamed", path);
    Ok(())
}

/// The content in a side file next to `path`, synced.
fn synced_part(path: &Path, content: &[u8]) -> io::Result<()> {
    let mut file = File::create(path.with_extension("part"))?;
    io::Write::write_all(&mut file, content)?;
    file.sync_all()?;
    note("synced", path);
    Ok(())
}

/// At most this many threads sync the files of one batch.
const SYNCING: usize = 16;

/// `synced_part` of each file, on up to `SYNCING` threads: the file system commits syncs that wait at the same time
/// together, where one after another each waits for a commit of its own.
fn synced_side_by_side(files: &[Option<(&Path, PathBuf, Vec<u8>)>]) -> Vec<io::Result<()>> {
    let sync = |file: &Option<(&Path, PathBuf, Vec<u8>)>| {
        file.as_ref().map_or(Ok(()), |(_, path, content)| synced_part(path, content))
    };
    if files.iter().flatten().count() < 2 {
        return files.iter().map(sync).collect();
    }
    let chunk = files.len().div_ceil(SYNCING).max(1);
    std::thread::scope(|scope| {
        let threads: Vec<_> = files
            .chunks(chunk)
            .map(|files| {
                (
                    files,
                    std::thread::Builder::new().spawn_scoped(scope, move || files.iter().map(sync).collect::<Vec<_>>()),
                )
            })
            .collect();
        threads
            .into_iter()
            .flat_map(|(files, thread)| match thread {
                Ok(thread) => thread
                    .join()
                    .unwrap_or_else(|_| files.iter().map(|_| Err(io::Error::other("a sync failed"))).collect()),
                // No thread: synced here instead.
                Err(_) => files.iter().map(sync).collect(),
            })
            .collect()
    })
}

/// Makes a rename or a removal in it durable.
fn sync_directory(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()?;
    note("synced", directory);
    Ok(())
}

/// What the disk has done, in order, for the tests to check against what is answered.
#[cfg(test)]
static DONE: std::sync::Mutex<Vec<(&str, PathBuf)>> = std::sync::Mutex::new(Vec::new());

fn note(what: &'static str, path: &Path) {
    #[cfg(test)]
    DONE.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push((what, path.to_owned()));
    #[cfg(not(test))]
    let _ = (what, path);
}

/// What the file holds, if it is what its name says. Nothing else is ever sent or used. Such a file is moved to
/// `broken`, where nobody reads it, but somebody can look.
fn load<T>(
    path: &Path,
    broken: &Path,
    decode: impl Fn(&[u8]) -> Option<T>,
    named: impl Fn(&T) -> Option<String>,
) -> io::Result<Option<T>> {
    let file_name = path.file_name().and_then(|name| name.to_str()).unwrap_or_default();
    let content = decode(&fs::read(path)?);
    if let Some(content) = content.filter(|content| named(content).as_deref() == Some(file_name)) {
        return Ok(Some(content));
    }
    let kind = path.parent().and_then(Path::file_name).and_then(|kind| kind.to_str()).unwrap_or_default();
    let aside = broken.join(format!("{kind}-{file_name}"));
    error!("{} is not valid, moved to {}", path.display(), aside.display());
    fs::create_dir_all(broken)?;
    fs::rename(path, aside)?;
    Ok(None)
}

fn log_files(logs: &Path) -> io::Result<impl Iterator<Item = PathBuf>> {
    Ok(whole_files(logs)?.into_iter().filter(|path| path.extension().is_none()))
}

/// Removes what a dying process left half written.
fn whole_files(directory: &Path) -> io::Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(directory)? {
        let path = entry?.path();
        if path.extension().is_some_and(|extension| extension == "part") {
            fs::remove_file(path)?;
        } else {
            paths.push(path);
        }
    }
    Ok(paths)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn directory(name: &str) -> PathBuf {
        let directory = std::env::temp_dir().join(format!("ostro-spool-{name}-{}", std::process::id()));
        drop(fs::remove_dir_all(&directory));
        directory
    }

    fn result(key: Key) -> proto::Result {
        let outcome = proto::result::Outcome::Failure(proto::Failure { retry: true, ..Default::default() });
        proto::Result { token: Some(token(key)), outcome: Some(outcome) }
    }

    fn record(key: Key) -> Record {
        Record { key, process: Proc { pid: 7, started: "then".into(), leads_group: true } }
    }

    /// A child that another test forks shares the lock's descriptor until it calls `exec`, so the lock can outlive
    /// the spool that took it for a moment.
    fn reopen(directory: &Path) -> (Spool, Earlier) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            match Spool::open(directory) {
                Ok(opened) => return opened,
                Err(error) if std::time::Instant::now() > deadline => panic!("{error}"),
                Err(_) => std::thread::sleep(std::time::Duration::from_millis(10)),
            }
        }
    }

    #[test]
    fn a_restarted_agent_knows_what_it_had() {
        let directory = directory("restart");
        let (spool, earlier) = Spool::open(&directory).unwrap();
        assert!(earlier.running.is_empty() && earlier.host.is_none() && earlier.epoch == 0);
        assert!(Spool::open(&directory).is_err(), "the directory is taken");
        let keys: Vec<Key> = (1..=4).map(|n| (n, 0, 1, 9)).collect();
        for key in &keys {
            spool.record(&record(*key)).unwrap();
        }
        spool.finish(&result(keys[0])).unwrap();
        spool.finish(&result(keys[1])).unwrap();
        spool.forget(keys[1]);
        spool.save_epoch(5).unwrap();
        record_host(&directory, &record(keys[0]).process).unwrap();
        fs::write(directory.join("results/9.part"), "half").unwrap();
        fs::write(directory.join("running/8.part"), "").unwrap();

        drop(spool);
        let (_reopened, earlier) = reopen(&directory);
        assert_eq!(earlier.results, [result(keys[0])]);
        assert_eq!(earlier.running, [record(keys[2]), record(keys[3])]);
        assert_eq!((earlier.host, earlier.epoch), (Some(record(keys[0]).process), 5));
        assert_eq!(fs::read_dir(directory.join("running")).unwrap().count(), 2);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn a_result_the_disk_refuses_keeps_its_record_until_it_is_settled() {
        use std::os::unix::fs::PermissionsExt;
        let directory = directory("refused");
        let (spool, _) = Spool::open(&directory).unwrap();
        let key = (1, 0, 1, 9);
        spool.record(&record(key)).unwrap();
        let results = directory.join("results");
        fs::set_permissions(&results, fs::Permissions::from_mode(0o500)).unwrap();
        assert!(spool.finish(&result(key)).is_err(), "the disk took it");
        let record_kept = directory.join("running").join(name(key)).exists();
        spool.forget(key);
        fs::set_permissions(&results, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(record_kept, "the record went while its result was only in memory");
        assert_eq!(fs::read_dir(directory.join("running")).unwrap().count(), 0, "the record outlived the settling");
        fs::remove_dir_all(directory).unwrap();
    }

    /// Gives the spool's directories their mode back and removes it, also when an assertion fails.
    struct Readable(PathBuf);

    impl Drop for Readable {
        fn drop(&mut self) {
            use std::os::unix::fs::PermissionsExt;
            for inner in ["running", "results"] {
                drop(fs::set_permissions(self.0.join(inner), fs::Permissions::from_mode(0o700)));
            }
            drop(fs::remove_dir_all(&self.0));
        }
    }

    /// A directory that cannot be synced after the rename into it (one that can be written but not read, so it cannot
    /// be opened) fails each write into it: its records are not answered as on disk, so no start line goes out, and a
    /// result whose directory sync failed keeps its record. A write into another directory of the batch is not hurt.
    #[test]
    fn a_directory_that_cannot_be_synced_fails_the_writes_into_it() {
        use std::os::unix::fs::PermissionsExt;
        let directory = directory("unsynced");
        let _readable = Readable(directory.clone());
        let (spool, _) = Spool::open(&directory).unwrap();
        let mode = |inner: &str, mode| fs::set_permissions(directory.join(inner), fs::Permissions::from_mode(mode));
        let (unsynced, finished, refused) = ((1, 0, 1, 9), (2, 0, 1, 9), (3, 0, 1, 9));
        spool.record(&record(finished)).unwrap();
        spool.record(&record(refused)).unwrap();

        mode("running", 0o300).unwrap();
        if fs::read_dir(directory.join("running")).is_ok() {
            eprintln!("SKIPPED: a directory without read permission can still be read here (root?)");
            return;
        }
        let done = spool.apply(&[Write::Record(record(unsynced)), Write::Finish(result(finished))]);
        assert!(done[0].is_err() && done[1].is_ok(), "{done:?}");

        mode("running", 0o700).unwrap();
        mode("results", 0o300).unwrap();
        assert!(spool.finish(&result(refused)).is_err(), "the result's directory was synced");
        mode("results", 0o700).unwrap();
        assert!(
            directory.join("running").join(name(refused)).exists(),
            "the record went before its result was on disk"
        );
        assert!(!directory.join("running").join(name(finished)).exists(), "the record outlived its result on disk");

        // Through the writer: the record is answered as not on disk.
        mode("running", 0o300).unwrap();
        let mut disk = writer(spool).unwrap();
        disk.writes.send(Write::Record(record((4, 0, 1, 9)))).unwrap();
        let answer = disk.written.blocking_recv();
        assert!(matches!(answer, Some(Written::Recorded(_, Err(_)))), "answered as on disk");
        drop(disk.writes);
        disk.thread.join().unwrap();
    }

    /// A failure keeps its cause and reason across a restart, and a result written before failures had them is still
    /// read, as a failure of the task's own without a reason: protobuf leaves fields that are not there at their
    /// defaults.
    #[test]
    fn a_failure_keeps_its_cause_and_a_result_of_an_older_agent_is_read() {
        let directory = directory("cause");
        let (spool, _) = Spool::open(&directory).unwrap();
        let failure = proto::Failure { retry: true, infra: true, reason: "its agent ended while it ran".into() };
        let new =
            proto::Result { token: Some(token((1, 0, 1, 9))), outcome: Some(proto::result::Outcome::Failure(failure)) };
        spool.finish(&new).unwrap();
        drop(spool);
        // `Result { token: (2, 0, 1, 9), failure: { retry: true } }` as the agent before these fields wrote it.
        let old = [0x0a, 0x06, 0x08, 0x02, 0x18, 0x01, 0x20, 0x09, 0x1a, 0x02, 0x08, 0x01];
        fs::write(directory.join("results/2_0_1_9"), old).unwrap();

        let (_reopened, earlier) = reopen(&directory);
        assert_eq!(earlier.results, [new, result((2, 0, 1, 9))]);
        fs::remove_dir_all(directory).unwrap();
    }

    /// A result held across a restart keeps the references it reports.
    #[test]
    fn a_result_keeps_its_references_across_a_restart() {
        let directory = directory("refs");
        let (spool, _) = Spool::open(&directory).unwrap();
        let stored = proto::Ref {
            uri: "s3://b/artifacts/n/f/1/t/1/table".into(),
            version_id: "9cb32197-0027-430e-b44e-75709119ce2e".into(),
            checksum: "etag:5d41402abc4b2a76b9719d911017c592".into(),
            size: 5,
            schema_json: r#"{"kind":"table"}"#.into(),
        };
        let outputs = vec![proto::Data { name: "table".into(), value: Some(proto::data::Value::Ref(stored)) }];
        let outcome = proto::result::Outcome::Success(proto::Success { outputs });
        let result = proto::Result { token: Some(token((1, 0, 1, 9))), outcome: Some(outcome) };
        spool.finish(&result).unwrap();
        drop(spool);
        let (_reopened, earlier) = reopen(&directory);
        assert_eq!(earlier.results, [result]);
        fs::remove_dir_all(directory).unwrap();
    }

    fn at(done: &[String], entry: &str) -> usize {
        done.iter().position(|done| done == entry).unwrap_or_else(|| panic!("no {entry}: {done:?}"))
    }

    /// What the disk did under `directory`, in order, as `what file` with the path below it.
    fn done_under(directory: &Path) -> Vec<String> {
        let done = DONE.lock().unwrap();
        let under = done.iter().filter_map(|(what, path)| Some((what, path.strip_prefix(directory).ok()?)));
        under.map(|(what, path)| format!("{what} {}", path.display())).collect()
    }

    /// A removal and then a put of one attempt in one batch end with the put on disk, as one after the other would.
    #[test]
    fn a_removal_then_a_put_of_one_attempt_in_one_batch_keeps_the_put() {
        let directory = directory("removal-put");
        let (spool, _) = Spool::open(&directory).unwrap();
        let (recorded, finished) = ((1, 0, 1, 9), (2, 0, 1, 9));
        spool.record(&record(recorded)).unwrap();
        let writes = [
            Write::Unrecord(recorded),
            Write::Record(record(recorded)),
            Write::Forget(finished),
            Write::Finish(result(finished)),
        ];
        assert!(spool.apply(&writes).iter().all(Result::is_ok));
        drop(spool);
        let (_reopened, earlier) = reopen(&directory);
        assert_eq!((earlier.running, earlier.results), (vec![record(recorded)], vec![result(finished)]));
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn a_put_then_a_removal_of_one_attempt_in_one_batch_ends_removed() {
        let directory = directory("put-removal");
        let (spool, _) = Spool::open(&directory).unwrap();
        let (unrecorded, finished) = ((1, 0, 1, 9), (2, 0, 1, 9));
        let writes = [
            Write::Record(record(unrecorded)),
            Write::Unrecord(unrecorded),
            Write::Record(record(finished)),
            Write::Finish(result(finished)),
        ];
        assert!(spool.apply(&writes).iter().all(Result::is_ok));
        drop(spool);
        let (_reopened, earlier) = reopen(&directory);
        assert_eq!((earlier.running, earlier.results), (vec![], vec![result(finished)]));
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn two_results_of_one_attempt_in_one_batch_leave_the_second_whole() {
        let directory = directory("two-results");
        let (spool, _) = Spool::open(&directory).unwrap();
        let key = (1, 0, 1, 9);
        let first = result(key);
        // `result` asks for a retry; this one does not.
        let outcome = proto::result::Outcome::Failure(proto::Failure::default());
        let second = proto::Result { outcome: Some(outcome), ..first.clone() };
        let done = spool.apply(&[Write::Finish(first), Write::Finish(second.clone())]);
        assert!(done.iter().all(Result::is_ok), "{done:?}");
        drop(spool);
        assert_eq!(reopen(&directory).1.results, [second]);
        fs::remove_dir_all(directory).unwrap();
    }

    /// No epoch file is epoch 0; one that does not parse stops the start, naming the file, instead of reading as 0.
    #[test]
    fn an_epoch_file_that_does_not_parse_is_an_error_and_a_missing_one_is_epoch_0() {
        let directory = directory("badepoch");
        let (spool, earlier) = Spool::open(&directory).unwrap();
        assert_eq!(earlier.epoch, 0);
        drop(spool);
        fs::write(directory.join(EPOCH), "7x").unwrap();
        // The lock of the spool just dropped may outlive it for a moment (see `reopen`).
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        let error = loop {
            match Spool::open(&directory) {
                Ok(_) => panic!("started on an epoch file that does not parse"),
                Err(error) if error.to_string().contains("another agent") && std::time::Instant::now() < deadline => {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(error) => break error.to_string(),
            }
        };
        assert!(error.contains(&directory.join(EPOCH).display().to_string()), "{error}");
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn a_batch_of_several_epochs_keeps_the_last() {
        let directory = directory("epochs");
        let (spool, _) = Spool::open(&directory).unwrap();
        let done = spool.apply(&[Write::Epoch(5), Write::Epoch(6), Write::Epoch(7)]);
        assert!(done.iter().all(Result::is_ok), "{done:?}");
        drop(spool);
        assert_eq!(reopen(&directory).1.epoch, 7);
        fs::remove_dir_all(directory).unwrap();
    }

    /// Writes that queue together share each directory's sync, and every one of them is on disk (its content synced,
    /// renamed, its directory synced after that) before any is answered, so before any start line goes out. A record
    /// goes only after its result's directory is synced.
    #[test]
    fn a_batch_is_on_disk_before_any_of_it_is_answered() {
        let directory = directory("batch");
        let (spool, _) = Spool::open(&directory).unwrap();
        let keys: Vec<Key> = (1..=8).map(|n| (n, 0, 1, 9)).collect();
        spool.record(&record(keys[0])).unwrap();
        let mut writes: Vec<Write> = keys[1..].iter().map(|key| Write::Record(record(*key))).collect();
        writes.push(Write::Finish(result(keys[0])));
        let before = done_under(&directory).len();
        assert!(spool.apply(&writes).iter().all(Result::is_ok));
        let done = done_under(&directory).split_off(before);
        let step = |entry: &str| at(&done, entry);
        let synced_running = step("synced running");
        assert_eq!(done.iter().filter(|done| *done == "synced running").count(), 2, "{done:?}");
        for key in &keys[1..] {
            let file = format!("running/{}", name(*key));
            assert!(step(&format!("synced {file}")) < step(&format!("renamed {file}")), "{done:?}");
            assert!(step(&format!("renamed {file}")) < synced_running, "{done:?}");
        }
        let removed = step(&format!("removed running/{}", name(keys[0])));
        assert!(step("synced results") < removed && synced_running < removed, "{done:?}");
        assert_eq!(done.last().map(String::as_str), Some("synced running"), "the removal is not synced: {done:?}");

        // Through the writer, however the writes fall into batches.
        let mut disk = writer(spool).unwrap();
        let keys: Vec<Key> = (11..=18).map(|n| (n, 0, 1, 9)).collect();
        for key in &keys {
            disk.writes.send(Write::Record(record(*key))).unwrap();
        }
        for _ in &keys {
            let Some(Written::Recorded(key, Ok(()))) = disk.written.blocking_recv() else { panic!("not recorded") };
            let done = done_under(&directory);
            let renamed = at(&done, &format!("renamed running/{}", name(key)));
            assert!(done[renamed..].iter().any(|done| done == "synced running"), "answered before on disk: {done:?}");
        }
        drop(disk.writes);
        disk.thread.join().unwrap();
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn a_bad_file_is_put_aside_and_the_rest_is_kept() {
        let directory = directory("bad");
        let (spool, _) = Spool::open(&directory).unwrap();
        spool.finish(&result((1, 0, 1, 9))).unwrap();
        spool.record(&record((2, 0, 1, 9))).unwrap();
        drop(spool);
        let garbage = [0xff; 8];
        let misnamed = result((8, 0, 1, 9)).encode_to_vec();
        for (path, content) in [
            ("results/5_0_1_9", &[][..]), // renamed, but never written: power loss
            ("results/6_0_1_9", &garbage),
            ("results/7_0_1_9", &misnamed),
            ("running/9_0_1_9", &[]),
            ("running/10_0_1_9", &garbage),
        ] {
            fs::write(directory.join(path), content).unwrap();
        }

        let (_reopened, earlier) = reopen(&directory);
        assert_eq!(earlier.results, [result((1, 0, 1, 9))]);
        assert_eq!(earlier.running, [record((2, 0, 1, 9))]);
        let mut names: Vec<_> = fs::read_dir(directory.join("broken"))
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        assert_eq!(
            names,
            ["results-5_0_1_9", "results-6_0_1_9", "results-7_0_1_9", "running-10_0_1_9", "running-9_0_1_9"]
        );
        fs::remove_dir_all(directory).unwrap();
    }
}
