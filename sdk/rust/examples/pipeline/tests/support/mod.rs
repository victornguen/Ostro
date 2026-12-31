//! One run on this machine with the real server, agent and task runner, started as `python -m ostro run` starts them:
//! a core whose journal is in memory and one worker.

#![allow(dead_code, clippy::unwrap_used, clippy::panic)]

use std::env;
use std::ffi::OsString;
use std::fs::{self, DirBuilder, File};
use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

/// The programs of a run.
pub struct Tools {
    pub server: PathBuf,
    pub agent: PathBuf,
    pub python: PathBuf,
    pub repository: PathBuf,
}

/// The programs a run needs, or `None` with a word of why. With `CI=true` a missing one is a failure, so that CI cannot
/// pass by skipping.
pub fn tools() -> Option<Tools> {
    let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../..").canonicalize().unwrap();
    // As Python's local run finds them: in `OSTRO_BIN`, or else the repository's debug build.
    let bin = env::var_os("OSTRO_BIN").map_or_else(|| repository.join("target/debug"), PathBuf::from);
    let (server, agent) = (bin.join("ostro-server"), bin.join("ostro-agent"));
    let venv = repository.join("python/.venv/bin/python");
    let python = env::var_os("OSTRO_TEST_PYTHON").map_or(venv, PathBuf::from);
    for (path, variable) in [(&server, "OSTRO_BIN"), (&agent, "OSTRO_BIN"), (&python, "OSTRO_TEST_PYTHON")] {
        if !path.is_file() {
            let why = format!("no file {} (${variable} names another place)", path.display());
            assert!(env::var("CI").as_deref() != Ok("true"), "{why}");
            eprintln!("skipped: {why}");
            return None;
        }
    }
    Some(Tools { server, agent, python, repository })
}

/// A directory that only this user can enter, removed with this. The core's socket goes in it, so its path is short.
pub struct Scratch(pub PathBuf);

impl Scratch {
    pub fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let parent = env::temp_dir().canonicalize().unwrap();
        let path = parent.join(format!("ostro-rs-{}-{number}", std::process::id()));
        assert!(path.as_os_str().len() <= 84 && !path.to_string_lossy().contains(','), "set TMPDIR to a short path");
        DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// What `program ostro compile` writes.
pub fn compiled(program: &str, options: &[&str]) -> Scratch {
    let directory = Scratch::new();
    let done: Output =
        Command::new(program).args(["ostro", "compile", "--out"]).arg(&directory.0).args(options).output().unwrap();
    assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));
    directory
}

/// A started program that stops at the end of its standard input, and is killed if it does not.
struct Started(Child);

impl Drop for Started {
    fn drop(&mut self) {
        drop(self.0.stdin.take());
        let until = Instant::now() + Duration::from_secs(15);
        while Instant::now() < until {
            if matches!(self.0.try_wait(), Ok(Some(_))) {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Without the settings of a worker or a server that may be in the caller's environment.
fn clean(program: &Path) -> Command {
    let mut command = Command::new(program);
    for (name, _) in env::vars_os() {
        if name.to_string_lossy().starts_with("OSTRO_") {
            command.env_remove(name);
        }
    }
    command
}

/// The worker's `PATH`: the programs of this package first, so that a bare name in `OSTRO_COMMANDS` finds them.
fn path_with_programs() -> OsString {
    let programs = Path::new(env!("CARGO_BIN_EXE_pipeline")).parent().unwrap().to_path_buf();
    let old = env::var_os("PATH").unwrap_or_default();
    env::join_paths(std::iter::once(programs).chain(env::split_paths(&old))).unwrap()
}

/// What a run left: the facts the core committed, and what each attempt printed, by the name of its log.
pub struct Ran {
    pub facts: Vec<Value>,
    pub logs: Vec<(String, String)>,
}

/// Runs `flow` of the descriptions in `compiled` to its end. `module` is the Python module, and the directory it is in,
/// from which the worker loads the flow's Python tasks, if it has any.
pub fn run(tools: &Tools, compiled: &Path, flow: &str, params: &Value, module: Option<(&Path, &str)>) -> Ran {
    let description: Value = serde_json::from_slice(&fs::read(compiled.join(format!("{flow}.json"))).unwrap()).unwrap();
    let directory = Scratch::new();
    let request = directory.0.join("request.json");
    let text = json!({"params": params, "partition": null}).to_string();
    let mut file = File::options().write(true).create_new(true).mode(0o600).open(&request).unwrap();
    file.write_all(text.as_bytes()).unwrap();
    // The core puts its socket beside the descriptions, so they go inside the directory that only this user can enter:
    // where the temporary directory is everybody's, as on Linux, the core refuses descriptions that lie in it directly.
    let inside = directory.0.join("ir");
    fs::create_dir(&inside).unwrap();
    for entry in fs::read_dir(compiled).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), inside.join(entry.file_name())).unwrap();
    }
    let log = |name: &str| File::create(directory.0.join(name)).unwrap();
    // A failed assertion says what the programs said, before the directory goes.
    let _said = Said(directory.0.clone());

    // Declared in this order so that the worker is stopped first: the core has to hear how its tasks ended.
    let mut core = Started(
        clean(&tools.server)
            .arg("local")
            .arg(&inside)
            .arg(flow)
            .arg(&request)
            .env("RUST_LIB_BACKTRACE", "0")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(log("core.log"))
            .spawn()
            .unwrap(),
    );
    let output = core.0.stdout.take().unwrap();
    let (send, lines) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if send.send(line).is_err() {
                return;
            }
        }
    });
    let line = |what: &str| -> Value {
        let line = lines.recv_timeout(Duration::from_secs(90));
        serde_json::from_str(&line.unwrap_or_else(|_| panic!("the core said nothing while {what} was waited for")))
            .unwrap()
    };
    let listening = line("its address")["listening"].as_str().unwrap().to_owned();

    let mut python_path = vec![tools.repository.join("python")];
    let mut worker = clean(&tools.agent);
    worker.arg(&tools.python).args(["-m", "ostro.runner"]);
    if let Some((directory, name)) = module {
        worker.arg(name);
        python_path.push(directory.to_path_buf());
    }
    let _worker = Started(
        worker
            .env("OSTRO_AGENT", "local")
            .env("OSTRO_AGENT_DIR", directory.0.join("a"))
            .env("OSTRO_SERVERS", listening)
            .env("OSTRO_POOL", description["pool"].as_str().unwrap())
            .env("OSTRO_KEEP_LOGS", "yes")
            .env("OSTRO_STOP_WITH_STDIN", "yes")
            .env("OSTRO_LOCAL_STORAGE", "yes")
            .env("OSTRO_COMMANDS", "pipeline speed")
            .env("PATH", path_with_programs())
            .env("PYTHONPATH", env::join_paths(python_path).unwrap())
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(log("worker.log"))
            .spawn()
            .unwrap(),
    );

    let mut facts = Vec::new();
    while facts.last().is_none_or(|fact: &Value| fact["kind"] != "run_finished") {
        facts.push(line("the end of the run")["fact"].take());
    }
    let logs = fs::read_dir(directory.0.join("a/logs")).unwrap().map(|entry| {
        let entry = entry.unwrap();
        (entry.file_name().to_string_lossy().into_owned(), fs::read_to_string(entry.path()).unwrap())
    });
    let logs = logs.collect();
    Ran { facts, logs }
}

/// Prints the logs of a run when the test that made it is failing.
struct Said(PathBuf);

impl Drop for Said {
    fn drop(&mut self) {
        if !thread::panicking() {
            return;
        }
        let attempts = fs::read_dir(self.0.join("a/logs")).into_iter().flatten().flatten().map(|entry| entry.path());
        for log in ["core.log", "worker.log"].map(|name| self.0.join(name)).into_iter().chain(attempts) {
            eprintln!("--- {}\n{}", log.display(), fs::read_to_string(&log).unwrap_or_default());
        }
    }
}

/// The id of the task that a fact of an attempt is about.
pub fn task_of<'a>(description: &'a Value, fact: &Value) -> &'a str {
    let task = fact["token"]["task"].as_u64().or_else(|| fact["task"].as_u64()).unwrap();
    description["tasks"][usize::try_from(task).unwrap()]["id"].as_str().unwrap()
}
