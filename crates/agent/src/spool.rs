//! What must survive the agent: results until they are settled, a record of every attempt whose user code was
//! started, the processes of the runner host, and the newest epoch seen. Every file is written whole: to a side
//! file, synced, renamed, and the directory synced, so a crash leaves the old content or the new one.
//!
//! The writes run on a thread of their own, in the order they were asked for (see `writer`): a slow or hung disk
//! must not hold up the agent's timers, since no write is needed to decide a kill.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::thread::JoinHandle;

use ostro_proto::prost::Message as _;
use ostro_proto::v2 as proto;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tracing::error;

use crate::procs::Proc;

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

/// Locked by every agent for as long as it lives, so two never share a directory.
const LOCK: &str = "lock";
/// Locked by the agent and inherited by the runner host as its output, and so by every process it starts that keeps
/// that output: an earlier agent's processes are gone once nobody holds it.
pub const PROCESSES: &str = "processes";
const HOST: &str = "host";
const EPOCH: &str = "epoch";

pub struct Spool {
    running: PathBuf,
    results: PathBuf,
    directory: PathBuf,
    _lock: File,
}

/// What an earlier agent left behind.
pub struct Earlier {
    /// Results not settled yet, in the order of their tokens.
    pub results: Vec<proto::Result>,
    pub running: Vec<Record>,
    pub host: Option<Proc>,
    pub epoch: i64,
}

impl Spool {
    pub fn open(directory: &Path) -> io::Result<(Self, Earlier)> {
        let (running, results) = (directory.join("running"), directory.join("results"));
        for directory in [&running, &results] {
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
        let host = read_json(&directory.join(HOST));
        let epoch = read_json(&directory.join(EPOCH)).unwrap_or(0);
        let spool = Self { running, results, directory: directory.to_owned(), _lock: lock };
        Ok((spool, Earlier { results: held.into_values().collect(), running: records, host, epoch }))
    }

    /// Before the attempt's user code starts.
    pub fn record(&self, record: &Record) -> io::Result<()> {
        write(&self.running.join(name(record.key)), &serde_json::to_vec(record)?)
    }

    /// The attempt's processes are gone and nothing will be reported.
    pub fn unrecord(&self, key: Key) {
        drop(fs::remove_file(self.running.join(name(key))));
        drop(sync_directory(&self.running));
    }

    /// The record goes only once the result is on disk: should the agent stop before a result the disk refused is
    /// settled, the record has the next agent report a failure.
    pub fn finish(&self, result: &proto::Result) -> io::Result<()> {
        let key = result.token.as_ref().map(key).unwrap_or_default();
        write(&self.results.join(name(key)), &result.encode_to_vec())?;
        self.unrecord(key);
        Ok(())
    }

    /// The core has settled it. The record is there still when the result could not be written.
    pub fn forget(&self, key: Key) {
        drop(fs::remove_file(self.results.join(name(key))));
        self.unrecord(key);
    }

    pub fn save_epoch(&self, epoch: i64) -> io::Result<()> {
        write(&self.directory.join(EPOCH), &serde_json::to_vec(&epoch)?)
    }
}

pub enum Write {
    /// Before the attempt's user code starts.
    Record(Record),
    Unrecord(Key),
    Finish(proto::Result),
    Forget(Key),
    Epoch(i64),
}

/// What the agent waits for.
pub enum Written {
    Recorded(Key, Result<(), String>),
    /// On disk, or refused by it: either way it may be sent now.
    Finished(proto::Result),
}

pub struct Disk {
    pub writes: mpsc::UnboundedSender<Write>,
    pub written: mpsc::UnboundedReceiver<Written>,
    /// Ends once every write asked for is done and `writes` is dropped.
    pub thread: JoinHandle<()>,
}

/// Runs the writes on a thread of their own, one after another in the order they were asked for, so a later write
/// never overtakes an earlier one for the same attempt.
pub fn writer(spool: Spool) -> io::Result<Disk> {
    let (writes, mut queue) = mpsc::unbounded_channel();
    let (done, written) = mpsc::unbounded_channel();
    let thread = std::thread::Builder::new().name("spool".into()).spawn(move || {
        while let Some(write) = queue.blocking_recv() {
            let answer = match write {
                Write::Record(record) => {
                    let recorded = spool.record(&record).map_err(|error| error.to_string());
                    Some(Written::Recorded(record.key, recorded))
                }
                Write::Unrecord(key) => {
                    spool.unrecord(key);
                    None
                }
                Write::Finish(result) => {
                    if let Err(error) = spool.finish(&result) {
                        error!(key = ?result.token, "cannot keep a result on disk, only in memory: {error}");
                    }
                    Some(Written::Finished(result))
                }
                Write::Forget(key) => {
                    spool.forget(key);
                    None
                }
                Write::Epoch(epoch) => {
                    if let Err(error) = spool.save_epoch(epoch) {
                        error!("cannot keep the epoch on disk: {error}");
                    }
                    None
                }
            };
            if let Some(answer) = answer {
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

fn read_json<T: DeserializeOwned>(path: &Path) -> Option<T> {
    serde_json::from_slice(&fs::read(path).ok()?).ok()
}

/// All or nothing, even if the process or the machine dies halfway.
fn write(path: &Path, content: &[u8]) -> io::Result<()> {
    let partial = path.with_extension("part");
    let mut file = File::create(&partial)?;
    io::Write::write_all(&mut file, content)?;
    file.sync_all()?;
    fs::rename(partial, path)?;
    path.parent().map_or(Ok(()), sync_directory)
}

/// Makes a rename or a removal in it durable.
fn sync_directory(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()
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

/// Removes what a dying process left half written.
fn whole_files(directory: &Path) -> io::Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(directory)? {
        let path = entry?.path();
        if path.extension().is_some() {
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
