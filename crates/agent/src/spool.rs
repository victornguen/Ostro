//! Results on disk until the core has answered, and a marker for every attempt that runs. A restarted agent finds
//! both: its tasks cannot have outlived it, so a marker without a result means that the attempt is lost.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use ostro_proto::{Empty, Finished, Started, finished::Outcome};
use prost::Message;
use tracing::error;

pub struct Spool {
    running: PathBuf,
    results: PathBuf,
    /// The same as on disk.
    held: BTreeMap<i64, Finished>,
    /// Agents that used this directory before.
    predecessors: Vec<String>,
    /// Held for as long as this process lives, so two agents never share a directory.
    _lock: File,
}

/// Locked by every process that runs tasks, for as long as it lives. Invariant 9 rests on it: results and deaths of
/// an earlier agent's tasks are only reported once nobody holds this lock.
pub const PROCESSES: &str = "processes";
/// Tasks normally die with their agent at once. At the worst only the SDK's supervisor stops them, and by its defaults
/// in Task SDK 1.4.1 that takes 100 s: 30 heartbeats without an answer, one second apart (`max_failed_heartbeats`, and
/// the interval that `host.rs` sets), 5 s each for SIGTERM and SIGKILL, and 60 s for whoever still holds the task's
/// output (`socket_cleanup_timeout`). The rest is margin. An agent that gives up here exits and has started nothing.
const ORPHANS_END: Duration = Duration::from_secs(150);

/// Enough for many restarts in a row without reaching the core.
const PREDECESSORS: usize = 100;

impl Spool {
    /// `worker` is the name of this agent, which no other ever had or will have.
    pub fn open(directory: &Path, worker: &str) -> io::Result<Self> {
        let (running, results) = (directory.join("running"), directory.join("results"));
        for directory in [&running, &results] {
            fs::create_dir_all(directory)?;
        }
        let lock = File::create(directory.join("lock"))?;
        lock.try_lock().map_err(|error| io::Error::other(format!("another agent uses this directory: {error}")))?;
        let processes = File::create(directory.join(PROCESSES))?;
        let waiting_since = Instant::now();
        while processes.try_lock().is_err() {
            if waiting_since.elapsed() > ORPHANS_END {
                return Err(io::Error::other("processes of an earlier agent are still running: not safe to start"));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        drop(processes);
        let names = directory.join("workers");
        let known = fs::read_to_string(&names).unwrap_or_default();
        let mut predecessors: Vec<String> = known.lines().map(str::to_owned).collect();
        predecessors.drain(..predecessors.len().saturating_sub(PREDECESSORS));
        let all: Vec<_> = predecessors.iter().map(String::as_str).chain([worker, ""]).collect();
        write(&names, all.join("\n").as_bytes())?;
        let broken = directory.join("broken");
        let mut spool = Self { running, results, held: BTreeMap::new(), predecessors, _lock: lock };
        for path in whole_files(&spool.results)? {
            let valid = |result: &Finished| result.key.is_some() && result.outcome.is_some();
            if let Some(result) = load(&path, &broken, |result: &Finished| valid(result).then_some(result.attempt))? {
                spool.held.insert(result.attempt, result);
            }
        }
        for path in whole_files(&spool.running)? {
            let Some(started) = load(&path, &broken, |started: &Started| started.key.map(|_| started.attempt))? else {
                continue;
            };
            if spool.held.contains_key(&started.attempt) {
                drop(fs::remove_file(spool.running.join(started.attempt.to_string())));
            } else {
                spool.finish(lost(&started));
            }
        }
        Ok(spool)
    }

    /// Call before the process starts.
    pub fn start(&self, started: &Started) -> io::Result<()> {
        write(&self.running.join(started.attempt.to_string()), &started.encode_to_vec())
    }

    // ponytail: no fsync, so this survives a crash of the agent but not of the machine, whose tasks are lost anyway.
    pub fn finish(&mut self, result: Finished) {
        let path = self.results.join(result.attempt.to_string());
        if let Err(error) = write(&path, &result.encode_to_vec()) {
            error!(attempt = result.attempt, "cannot keep a result on disk, only in memory: {error}");
        }
        drop(fs::remove_file(self.running.join(result.attempt.to_string())));
        self.held.insert(result.attempt, result);
    }

    /// The core has answered.
    pub fn forget(&mut self, attempt: i64) {
        if self.held.remove(&attempt).is_some() {
            drop(fs::remove_file(self.results.join(attempt.to_string())));
        }
    }

    pub fn predecessors(&self) -> &[String] {
        &self.predecessors
    }

    pub fn held(&self) -> impl Iterator<Item = &Finished> {
        self.held.values()
    }
}

/// All or nothing, even if the process dies halfway.
fn write(path: &Path, content: &[u8]) -> io::Result<()> {
    let partial = path.with_extension("part");
    fs::write(&partial, content)?;
    fs::rename(partial, path)
}

/// What the file holds, if it is what its name says. Nothing else is ever sent: the core would cut the connection over
/// it, again after every reconnect. Such a file is moved to `broken`, where nobody reads it, but somebody can look.
fn load<T: Message + Default>(
    path: &Path,
    broken: &Path,
    attempt: impl Fn(&T) -> Option<i64>,
) -> io::Result<Option<T>> {
    let name = path.file_name().and_then(|name| name.to_str()).unwrap_or_default();
    let content = T::decode(fs::read(path)?.as_slice()).ok();
    if let Some(content) = content.filter(|content| attempt(content).is_some_and(|attempt| attempt.to_string() == name))
    {
        return Ok(Some(content));
    }
    let kind = path.parent().and_then(Path::file_name).and_then(|kind| kind.to_str()).unwrap_or_default();
    let aside = broken.join(format!("{kind}-{name}"));
    error!("{} is not valid, moved to {}", path.display(), aside.display());
    fs::create_dir_all(broken)?;
    fs::rename(path, aside)?;
    Ok(None)
}

/// Removes what a dying process left half written. That attempt had not started, or still has its marker.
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

pub fn lost(started: &Started) -> Finished {
    Finished { key: started.key, attempt: started.attempt, outcome: Some(Outcome::Lost(Empty {})), xcoms: Vec::new() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ostro_proto::{Success, TaskKey, XCom};

    #[test]
    fn a_restarted_agent_knows_what_it_had() {
        let directory = std::env::temp_dir().join(format!("ostro-spool-{}", std::process::id()));
        drop(fs::remove_dir_all(&directory));
        let mut spool = Spool::open(&directory, "first").unwrap();
        assert!(Spool::open(&directory, "second").is_err(), "the directory is taken");
        let started = |attempt| Started { key: Some(TaskKey { run: 7, task: 1, map: -1 }), attempt };
        for attempt in 1..=4 {
            spool.start(&started(attempt)).unwrap();
        }
        let xcoms = vec![XCom { key: "return_value".into(), value: "[1]".into() }];
        let outcome = Some(Outcome::Success(Success { length: Some(1), skip: vec![] }));
        let result = |attempt| Finished { outcome: outcome.clone(), xcoms: xcoms.clone(), ..lost(&started(attempt)) };
        spool.finish(result(1));
        spool.finish(result(2));
        spool.forget(2);
        fs::write(directory.join("results/9.part"), "half").unwrap();
        fs::write(directory.join("running/8.part"), "").unwrap();
        fs::write(directory.join("results/3"), result(3).encode_to_vec()).unwrap(); // died before removing the marker

        drop(spool);
        let reopened = Spool::open(&directory, "third").unwrap();
        assert_eq!(reopened.predecessors(), ["first"]);
        assert_eq!(reopened.held().cloned().collect::<Vec<_>>(), [result(1), result(3), lost(&started(4))]);
        assert_eq!(fs::read_dir(directory.join("running")).unwrap().count(), 0);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn a_bad_file_is_put_aside_and_the_rest_is_kept() {
        let directory = std::env::temp_dir().join(format!("ostro-spool-bad-{}", std::process::id()));
        drop(fs::remove_dir_all(&directory));
        let started = |attempt| Started { key: Some(TaskKey { run: 7, task: 1, map: -1 }), attempt };
        let mut spool = Spool::open(&directory, "first").unwrap();
        spool.finish(lost(&started(1)));
        spool.start(&started(2)).unwrap();
        drop(spool);
        let garbage = [0xff; 8];
        for (path, content) in [
            ("results/5", &[][..]),                            // renamed, but never written: power loss
            ("results/6", &garbage),                           // not a result at all
            ("results/7", &lost(&started(8)).encode_to_vec()), // a result under another name
            ("running/9", &[]),
            ("running/10", &garbage),
        ] {
            fs::write(directory.join(path), content).unwrap();
        }

        let reopened = Spool::open(&directory, "second").unwrap();
        assert_eq!(reopened.held().cloned().collect::<Vec<_>>(), [lost(&started(1)), lost(&started(2))]);
        let names = |name| {
            let mut names: Vec<_> = fs::read_dir(directory.join(name))
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect();
            names.sort();
            names
        };
        assert_eq!(names("results"), ["1", "2"]);
        assert_eq!(names("running"), Vec::<String>::new());
        assert_eq!(names("broken"), ["results-5", "results-6", "results-7", "running-10", "running-9"]);
        fs::remove_dir_all(directory).unwrap();
    }
}
