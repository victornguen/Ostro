//! What must survive the agent: results until they are settled, a record of every attempt whose user code was
//! started, the processes of the runner host, and the newest epoch seen. Every file is written whole: to a side
//! file, synced, renamed, and the directory synced, so a crash leaves the old content or the new one.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use ostro_proto::prost::Message as _;
use ostro_proto::v2 as proto;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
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
    /// The same as on disk.
    held: BTreeMap<Key, proto::Result>,
    _lock: File,
}

/// What an earlier agent left behind.
pub struct Earlier {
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
        let spool = Self { running, results, directory: directory.to_owned(), held, _lock: lock };
        Ok((spool, Earlier { running: records, host, epoch }))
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

    /// Kept in memory even when the disk refuses it: it is still sent, and should the agent stop first, the record
    /// it keeps has the next agent report a failure.
    pub fn finish(&mut self, result: proto::Result) {
        let key = result.token.as_ref().map(key).unwrap_or_default();
        match write(&self.results.join(name(key)), &result.encode_to_vec()) {
            Ok(()) => self.unrecord(key),
            // The record stays: should the agent stop before this is settled, the next one reports a failure.
            Err(error) => error!(?key, "cannot keep a result on disk, only in memory: {error}"),
        }
        self.held.insert(key, result);
    }

    /// The core has settled it.
    pub fn forget(&mut self, key: Key) {
        if self.held.remove(&key).is_some() {
            drop(fs::remove_file(self.results.join(name(key))));
            // Left when the result could not be written.
            self.unrecord(key);
        }
    }

    pub fn held(&self) -> impl Iterator<Item = &proto::Result> {
        self.held.values()
    }

    pub fn save_epoch(&self, epoch: i64) -> io::Result<()> {
        write(&self.directory.join(EPOCH), &serde_json::to_vec(&epoch)?)
    }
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
        let outcome = proto::result::Outcome::Failure(proto::Failure { retry: true });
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
        let (mut spool, earlier) = Spool::open(&directory).unwrap();
        assert!(earlier.running.is_empty() && earlier.host.is_none() && earlier.epoch == 0);
        assert!(Spool::open(&directory).is_err(), "the directory is taken");
        let keys: Vec<Key> = (1..=4).map(|n| (n, 0, 1, 9)).collect();
        for key in &keys {
            spool.record(&record(*key)).unwrap();
        }
        spool.finish(result(keys[0]));
        spool.finish(result(keys[1]));
        spool.forget(keys[1]);
        spool.save_epoch(5).unwrap();
        record_host(&directory, &record(keys[0]).process).unwrap();
        fs::write(directory.join("results/9.part"), "half").unwrap();
        fs::write(directory.join("running/8.part"), "").unwrap();

        drop(spool);
        let (reopened, earlier) = reopen(&directory);
        assert_eq!(reopened.held().cloned().collect::<Vec<_>>(), [result(keys[0])]);
        assert_eq!(earlier.running, [record(keys[2]), record(keys[3])]);
        assert_eq!((earlier.host, earlier.epoch), (Some(record(keys[0]).process), 5));
        assert_eq!(fs::read_dir(directory.join("running")).unwrap().count(), 2);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn a_result_the_disk_refuses_keeps_its_record_until_it_is_settled() {
        use std::os::unix::fs::PermissionsExt;
        let directory = directory("refused");
        let (mut spool, _) = Spool::open(&directory).unwrap();
        let key = (1, 0, 1, 9);
        spool.record(&record(key)).unwrap();
        let results = directory.join("results");
        fs::set_permissions(&results, fs::Permissions::from_mode(0o500)).unwrap();
        spool.finish(result(key));
        let record_kept = directory.join("running").join(name(key)).exists();
        spool.forget(key);
        fs::set_permissions(&results, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(record_kept, "the record went while its result was only in memory");
        assert_eq!(fs::read_dir(directory.join("running")).unwrap().count(), 0, "the record outlived the settling");
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn a_bad_file_is_put_aside_and_the_rest_is_kept() {
        let directory = directory("bad");
        let (mut spool, _) = Spool::open(&directory).unwrap();
        spool.finish(result((1, 0, 1, 9)));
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

        let (reopened, earlier) = reopen(&directory);
        assert_eq!(reopened.held().cloned().collect::<Vec<_>>(), [result((1, 0, 1, 9))]);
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
