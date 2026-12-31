//! `python -m ostro run`, as a developer types it: the SDK's supervisor with the real server and agent and the real
//! runner. Needs `OSTRO_TEST_PYTHON`; the tests that compare a local run with one on a cluster also need
//! `TEST_DATABASE_URL`, and the one with values by reference `OSTRO_TEST_S3`, `OSTRO_TEST_S3_KEY` and
//! `OSTRO_TEST_S3_SECRET`. The flows are in `python/tests/flows/local_run.py`. One test runs the test kit on top of the
//! command, `ostro.testing`, by the tests in `python/tests/flows/kit_runs.py`.
//!
//! These tests are in the server's crate because the comparisons need its test cluster. They start the agent as a
//! program, so the crate does not depend on the agent's (`no_python.rs`). Neither program is an old one: cargo builds
//! this package's server before its tests, and `agent_binary` has cargo build the agent before each run. That assumes
//! cargo's own target directory, or one named by `CARGO_TARGET_DIR`, and the profile `dev` or `release`:
//! `agent_binary` hands on neither `--target-dir` nor another `--profile`, and would then leave an old agent, if there
//! is one, beside the server.
#![allow(clippy::unwrap_used, clippy::panic, clippy::disallowed_types)]

mod cluster;

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, BufReader, Read};
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::process::CommandExt as _;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use ostro_blob::testing::store;
use ostro_core::fact::{self, Data, FEATURES, Fact, Ref, RunEnd, Token, Trigger, Value};
use ostro_core::ir::Flow;
use serde_json::{Value as Json, json};

use crate::cluster::{
    Cluster, RealAgent, agent_binary, bucket, compile, descendants, enable_feature, ends, put_flow, python_project,
    set_limit, skip, test_python, trigger_with,
};

const MODULE: &str = "tests.flows.local_run";
/// Far more than a run here takes, a task that has to be killed included.
const LONG: Duration = Duration::from_secs(90);
/// The agent's wait between the soft signal and the kill, by default.
const GRACE: Duration = Duration::from_secs(10);

/// The command, or a suite of tests that uses the test kit, while it runs, in a process group of its own, as a shell
/// gives one to a command typed at a terminal. Whatever becomes of the test, no process and no directory of it stays.
struct Local {
    child: Child,
    /// What the command prints, line by line, and what was read of it.
    lines: Receiver<String>,
    printed: Vec<String>,
    errors: Option<JoinHandle<String>>,
    /// The directory of this run alone: `t`, the command's temporary directory, and `bin`, which has the two programs.
    home: PathBuf,
    /// Pid and last command line of all that was seen running below the command.
    seen: BTreeMap<u32, String>,
}

impl Local {
    fn start(python: &str, name: &str, arguments: &[&str]) -> Self {
        Self::start_listing(python, name, arguments, None)
    }

    /// `start`, by a developer whose `OSTRO_COMMANDS` lists `commands`.
    fn start_listing(python: &str, name: &str, arguments: &[&str], commands: Option<&str>) -> Self {
        Self::start_module(python, name, &[&["ostro", "run"], arguments].concat(), commands)
    }

    /// `python -m` with `arguments`, the first of which is the module.
    fn start_module(python: &str, name: &str, arguments: &[&str], commands: Option<&str>) -> Self {
        // Not in the usual place, whose path is long on macOS: a socket goes in it.
        let home = PathBuf::from(format!("/tmp/ostro_r_{name}_{}", std::process::id()));
        let (temp, bin) = (home.join("t"), home.join("bin"));
        for directory in [&temp, &bin] {
            std::fs::create_dir_all(directory).unwrap();
        }
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
        // The core notes its pid before it is the core. One that refuses is gone in a moment, so a look at what runs
        // hardly ever finds it.
        let (agent, server) = (agent_binary(), env!("CARGO_BIN_EXE_ostro-server"));
        std::os::unix::fs::symlink(agent, bin.join("ostro-agent")).unwrap();
        let noted = format!("#!/bin/sh\necho $$ >> '{}'\nexec '{server}' \"$@\"\n", bin.join("cores").display());
        std::fs::write(bin.join("ostro-server"), noted).unwrap();
        std::fs::set_permissions(bin.join("ostro-server"), std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut command = Command::new(python);
        command.arg("-m").args(arguments).current_dir(python_project()).process_group(0);
        // With it the core adds a trace of its own calls to an error.
        command.env("RUST_BACKTRACE", "1");
        command.env("OSTRO_BIN", &bin).env("TMPDIR", &temp).env_remove("OSTRO_COMMANDS");
        command.envs(commands.map(|commands| ("OSTRO_COMMANDS", commands)));
        // Any of these would stop a program that is given it, or send it to a cluster.
        for name in ["S3_ENDPOINT", "SERVERS", "AGENT_DIR", "CAPACITY", "POOL", "DATABASE_URL", "KILL_AFTER_MS"] {
            command.env(format!("OSTRO_{name}"), "not to be read");
        }
        let mut child = command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
        let (stdout, mut stderr) = (child.stdout.take().unwrap(), child.stderr.take().unwrap());
        let (heard, lines) = channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                drop(heard.send(line.unwrap()));
            }
        });
        let errors = std::thread::spawn(move || {
            let mut text = String::new();
            stderr.read_to_string(&mut text).unwrap();
            text
        });
        Self { child, lines, printed: vec![], errors: Some(errors), home, seen: BTreeMap::new() }
    }

    /// Reads on until a line with `text` in it.
    fn until(&mut self, text: &str) {
        let deadline = Instant::now() + LONG;
        loop {
            match self.lines.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(line) => self.printed.push(line),
                Err(why) => panic!("no `{text}` ({why}) in {:#?}", self.printed),
            }
            if self.printed.last().is_some_and(|line| line.contains(text)) {
                return;
            }
        }
    }

    /// Adds what runs below the command now. A process that was just forked has its parent's command line until it
    /// starts its own program, so the last one counts. But of one that is just exiting `ps` has only the name, in
    /// brackets: that never takes the place of a command line.
    fn gather(&mut self) {
        let below = descendants(self.child.id());
        for (pid, command) in below.iter().filter_map(|&pid| Some((pid, command_of(pid)?))) {
            if command.starts_with(['(', '[']) {
                self.seen.entry(pid).or_insert(command);
            } else {
                self.seen.insert(pid, command);
            }
        }
    }

    fn count(&self, what: &str) -> usize {
        self.seen.values().filter(|command| command.contains(what)).count()
    }

    /// Every process below the command now. It fails if the core, the worker, the runner host and a task are not all
    /// there, for then a test would find that nothing is left of what it never saw.
    fn look(&mut self) {
        self.seen.clear();
        self.gather();
        assert_eq!(self.count("ostro-server local"), 1, "{:#?}", self.seen);
        // Its own command line, and those of the host and of the task's process.
        assert_eq!((self.count("ostro-agent"), self.count("ostro.runner")), (1, 3), "{:#?}", self.seen);
    }

    /// Every core that the command started, whether or not it was seen.
    fn cores(&self) -> Vec<u32> {
        let noted = std::fs::read_to_string(self.home.join("bin/cores")).unwrap_or_default();
        noted.lines().map(|pid| pid.parse().unwrap()).collect()
    }

    /// What still runs of all that was seen, and of the cores.
    fn left(&self) -> Vec<u32> {
        let same = |(pid, command): &(&u32, &String)| command_of(**pid).as_ref() == Some(*command);
        let mut left: BTreeSet<u32> = self.seen.iter().filter(same).map(|(pid, _)| *pid).collect();
        let is_core = |pid: &u32| command_of(*pid).is_some_and(|command| command.contains("ostro-server local"));
        left.extend(self.cores().into_iter().filter(is_core));
        left.into_iter().collect()
    }

    /// Ctrl-C at a terminal: SIGINT to every process of the foreground group.
    fn interrupt(&self) {
        let group = format!("-{}", self.child.id());
        assert!(Command::new("kill").args(["-s", "INT", "--", &group]).status().unwrap().success());
    }

    /// Waits for the command's end: its exit status, all it printed, and what it wrote to standard error. By then it
    /// has left no process that was seen, and no directory.
    fn end(mut self) -> (i32, String, String) {
        let deadline = Instant::now() + LONG;
        let status = loop {
            match self.lines.recv_timeout(Duration::from_millis(10)) {
                Ok(line) => self.printed.push(line),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => std::thread::sleep(Duration::from_millis(10)),
            }
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            self.gather();
            assert!(Instant::now() < deadline, "it does not end: {:#?}", self.printed);
        };
        self.printed.extend(self.lines.iter());
        let (printed, errors) = (self.printed.join("\n"), self.errors.take().unwrap().join().unwrap());
        assert_eq!(self.left(), [0; 0], "still running after:\n{printed}\n{errors}");
        assert_eq!(self.directories(), Vec::<PathBuf>::new(), "still there after:\n{printed}\n{errors}");
        let code = status.code();
        // Or nothing was found left of what was never seen. A refusal may come before there is a worker, but it is a
        // core that refuses.
        assert!(!self.cores().is_empty(), "no core was started:\n{printed}\n{errors}");
        let expected = ["ostro-server local", "ostro-agent", "ostro.runner"];
        let seen = code == Some(2) || expected.iter().all(|what| self.count(what) > 0);
        assert!(seen, "not all of {expected:?} in {:#?}\n{printed}\n{errors}", self.seen);
        (code.unwrap_or_else(|| panic!("{status}:\n{printed}\n{errors}")), printed, errors)
    }

    fn directories(&self) -> Vec<PathBuf> {
        std::fs::read_dir(self.home.join("t")).unwrap().map(|entry| entry.unwrap().path()).collect()
    }
}

impl Drop for Local {
    fn drop(&mut self) {
        // Below it now, and what was below it before, while that is the same process.
        let mut left = self.left();
        left.extend(descendants(self.child.id()));
        drop(self.child.kill());
        drop(self.child.wait());
        for pid in left {
            drop(Command::new("kill").args(["-s", "KILL", &pid.to_string()]).stderr(Stdio::null()).status());
        }
        drop(std::fs::remove_dir_all(&self.home));
    }
}

/// The command line of a process that has not ended. With the pid it names the process well enough: another one that
/// gets the pid later has another command.
fn command_of(pid: u32) -> Option<String> {
    let output = Command::new("ps").args(["-o", "stat=", "-o", "command=", "-p", &pid.to_string()]).output().unwrap();
    let line = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    // A zombie has ended: only its parent has not reaped it yet.
    let (state, command) = line.split_once(char::is_whitespace)?;
    (!state.starts_with('Z')).then(|| command.trim().to_owned())
}

/// Fails unless `parts` are in `text` in this order.
fn in_order(text: &str, parts: &[&str]) {
    let mut rest = text;
    for part in parts {
        let Some((_, after)) = rest.split_once(part) else { panic!("no `{part}`, or not in its place, in:\n{text}") };
        rest = after;
    }
}

fn flow(name: &str) -> String {
    format!("{MODULE}:{name}")
}

#[test]
fn a_local_run_succeeds_and_prints_outputs_and_logs() {
    let Some(python) = test_python() else { return };
    // The name is text by its type, though it reads as a number.
    let (status, printed, errors) =
        Local::start(&python, "ok", &[&flow("succeeds"), "--param", "name=007", "--param", "times=3"]).end();
    assert_eq!((status, errors.as_str()), (0, ""), "{printed}");
    in_order(
        &printed,
        &[
            "note: every feature of the core is on here",
            "run of succeeds (local-",
            r#"name="007", times=3; no partition"#,
            "greet#1 started\n",
            "greet#1 | greeting 007\n",
            "INFO greet: told by logging\n",
            "greet#1 succeeded after ",
            r#": "hello 007""#,
            "count#1 started\n",
            "count#1 | Traceback (most recent call last):\n",
            "count#1 failed after ",
            ": RuntimeError: the first attempt fails on purpose; attempt 2 in 0.20 s\n",
            "count#2 started\n",
            "count#2 succeeded after ",
            r#": {"characters": 27}"#,
            "run succeeded after ",
            ": 2 succeeded",
        ],
    );
}

#[test]
fn a_failed_run_exits_1_with_the_reason_and_traceback() {
    let Some(python) = test_python() else { return };
    let (status, printed, errors) = Local::start(&python, "bad", &[&flow("fails")]).end();
    assert_eq!((status, errors.as_str()), (1, ""), "{printed}");
    in_order(
        &printed,
        &[
            "breaks#1 | about to break\n",
            "breaks#1 | Traceback (most recent call last):\n",
            "breaks#1 |     raise ValueError(\"broken on purpose\")\n",
            "breaks#1 failed after ",
            ": ValueError: broken on purpose\n",
            "never skipped: a task before it did not succeed\n",
            "run failed after ",
            ": 1 failed, 1 skipped",
        ],
    );
}

#[test]
fn an_unlisted_command_is_refused_in_the_workers_words() {
    let Some(python) = test_python() else { return };
    let (status, printed, _) = Local::start(&python, "cmd", &[&flow("unlisted")]).end();
    assert_eq!(status, 1, "{printed}");
    let words = "this worker does not run the program `ostro-no-such-program`: its operator lists the programs a task \
                 may run in OSTRO_COMMANDS";
    in_order(&printed, &["unlisted_command#1 failed", words, "run failed"]);
}

/// The rows and the text that `references` writes for this `n`, as the runner stores them.
fn stored(n: usize) -> (String, String) {
    let row = |i| format!("{{\"id\":{i},\"label\":\"e2e-row-{i}\",\"amount\":{}}}\n", 10 * i);
    let notes: Vec<String> = (0..n).map(|i| format!("note {i}")).collect();
    ((0..n).map(row).collect(), json!(notes).to_string())
}

#[test]
fn a_local_run_passes_references_and_leaves_nothing() {
    let Some(python) = test_python() else { return };
    let arguments = [&flow("references"), "--param", "n=12"];
    let (status, printed, errors) = Local::start_listing(&python, "ref", &arguments, Some("sh")).end();
    assert_eq!((status, errors.as_str()), (0, ""), "{printed}");
    let (rows, notes) = stored(12);
    let table = format!(": a reference to {} bytes\n", rows.len());
    in_order(&printed, &["write_sales#1 succeeded after ", &table, "copy_rows#1 succeeded after ", &table]);
    let text = format!(": a reference to {} bytes\n", notes.len());
    in_order(&printed, &["write_notes#1 succeeded after ", &text, "read_notes#1 succeeded after ", "note 11"]);
    // Of what the command copied, read again: the bytes are the rows.
    let read = format!(r#": {{"count": 12, "digest": "{}"}}"#, ostro_blob::sha256(rows.as_bytes()));
    in_order(&printed, &["count_copied#1 succeeded after ", &read, "run succeeded after "]);
}

#[test]
fn what_the_core_refuses_is_one_line_and_status_2() {
    let Some(python) = test_python() else { return };
    for (arguments, words) in [
        (vec![flow("succeeds")], "`succeeds`: no value for the parameters name, which the flow declares without a"),
        (vec![flow("fails"), "--partition".into(), "2026-12-17".into()], "`fails` has no schedule, so none of its"),
    ] {
        let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
        let (status, printed, errors) = Local::start(&python, "no", &arguments).end();
        assert_eq!((status, errors.lines().count()), (2, 1), "{printed}\n{errors}");
        assert!(errors.starts_with(&format!("ostro run: {words}")), "{errors}");
        assert!(!errors.contains("backtrace"), "{errors}");
    }
}

/// The core and the worker share no group with the command, or the interrupt would reach them as well: the core would
/// go before it hears of the cancelled task, and the run would have no end.
#[test]
fn ctrl_c_leaves_no_process_and_no_directory() {
    let Some(python) = test_python() else { return };
    let mut local = Local::start(&python, "int", &[&flow("sleeps")]);
    local.until("sleeper#1 | sleeping");
    local.look();
    local.interrupt();
    let (status, printed, errors) = local.end();
    assert_eq!((status, errors.as_str()), (130, ""), "{printed}");
    in_order(
        &printed,
        &[
            "interrupted: cancelling the run",
            "the run is being cancelled\n",
            "sleeper#1 cancelled after ",
            "run cancelled after ",
            "stopping the worker, which ends what still runs\n",
            "ending the core",
        ],
    );
}

#[test]
fn a_second_ctrl_c_leaves_nothing_behind_either() {
    let Some(python) = test_python() else { return };
    let mut local = Local::start(&python, "int2", &[&flow("ignores_the_soft_signal")]);
    local.until("deaf#1 | not listening");
    local.look();
    local.interrupt();
    local.until("interrupted: cancelling the run");
    local.interrupt();
    local.until("stopping the worker");
    local.interrupt();
    let (status, printed, errors) = local.end();
    assert_eq!((status, errors.as_str()), (130, ""), "{printed}");
}

#[test]
fn a_killed_supervisor_leaves_no_process() {
    let Some(python) = test_python() else { return };
    let mut local = Local::start(&python, "kill", &[&flow("ignores_the_soft_signal")]);
    local.until("deaf#1 | not listening");
    local.look();
    local.child.kill().unwrap();
    local.child.wait().unwrap();
    let deadline = Instant::now() + GRACE + Duration::from_secs(20);
    while !local.left().is_empty() {
        assert!(Instant::now() < deadline, "still running: {:?}", local.left());
        std::thread::sleep(Duration::from_millis(100));
    }
    // Nobody is left to remove it: the README says so.
    assert_eq!(local.directories().len(), 1);
}

/// The next worker on a cluster ends what the records of a dead one name. Here there is no next one, so the command
/// does. The runner's process of an attempt ends by itself, but a program that it started does not notice.
#[test]
fn a_worker_that_dies_ends_the_run_and_its_tasks() {
    let Some(python) = test_python() else { return };
    let captured = |yes: bool| vec![flow("starts_a_program"), "--param".into(), format!("captured={yes}")];
    for (name, arguments, printed, program) in [
        ("dead", vec![flow("ignores_the_soft_signal")], "deaf#1 | not listening", 0),
        ("dead2", captured(true), "runs_a_program#1 | the program runs", 1),
        ("dead3", captured(false), "runs_a_program#1 | the program runs", 1),
    ] {
        let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
        let mut local = Local::start(&python, name, &arguments);
        local.until(printed);
        local.look();
        assert_eq!(local.count("sleep 600"), program, "{:#?}", local.seen);
        let is_agent = |command: &str| command.split(' ').next().unwrap().ends_with("/ostro-agent");
        let (worker, _) = local.seen.iter().find(|(_, command)| is_agent(command)).unwrap();
        assert!(Command::new("kill").args(["-s", "KILL", &worker.to_string()]).status().unwrap().success());
        let (status, printed, errors) = local.end();
        assert_eq!(status, 2, "{printed}\n{errors}");
        assert!(errors.contains("the worker ended before the run did. Its log ends with\n"), "{errors}");
        assert!(!printed.contains("has ended"), "{printed}");
    }
}

/// The kit's own tests of real runs. Discovery names their module `kit_runs`, after a directory that it added to its
/// own path: the compiler and the runner find it only where the kit tells them to look.
#[test]
fn the_test_kit_runs_a_flow_for_real() {
    let Some(python) = test_python() else { return };
    let file = std::fs::read_to_string(python_project().join("tests/flows/kit_runs.py")).unwrap();
    let count = file.lines().filter(|line| line.trim_start().starts_with("def test_")).count();
    assert!(count > 0);
    let arguments = ["unittest", "discover", "-s", "tests/flows", "-p", "kit_runs.py"];
    let (status, printed, errors) = Local::start_module(&python, "kit", &arguments, None).end();
    assert_eq!((status, printed.as_str()), (0, ""), "{errors}");
    // A skipped one would be told after the `OK`.
    assert!(errors.contains(&format!("\nRan {count} tests in ")) && errors.ends_with("\nOK\n"), "{errors}");
}

/// What the journal says of the run, as a path of its own and one of each task, for a comparison. Every field that is
/// left out has its reason here; a fact or a field that is new does not compile until somebody decides. `say` puts the
/// outputs of an attempt into words.
fn paths(journal: &[Fact], flow: &Flow, say: impl Fn(&Token, &[Data]) -> String) -> BTreeMap<String, Vec<String>> {
    let mut paths: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut add = |task: Option<u16>, step: String| {
        let whose = task.map_or("the run".to_owned(), |task| flow.task(task).unwrap().id.clone());
        paths.entry(whose).or_default().push(step);
    };
    for fact in journal {
        let kind = fact.kind();
        // `at`: the two runs are at different times. `run`: the core numbers runs by its epoch.
        match fact {
            // `version` is a hash that covers the image, `key` names one run in all of a cluster's.
            Fact::RunCreated { at: _, run: _, flow, version: _, key: _, partition, generation, params, trigger } => {
                add(None, format!("{kind} {flow} {partition:?} {generation} {params} {trigger:?}"));
            }
            Fact::RunStarted { at: _, run: _ } | Fact::RunCancelling { at: _, run: _ } => add(None, kind.into()),
            Fact::RunFinished { at: _, run: _, end } => add(None, format!("{kind} {end:?}")),
            // `nonce` is random. `agent`: a worker has the name that whoever starts it gives it.
            Fact::TaskAssigned { at: _, token: Token { run: _, task, attempt, nonce: _ }, agent: _ } => {
                add(Some(*task), format!("{kind} {attempt}"));
            }
            Fact::TaskSucceeded { at: _, token: token @ Token { run: _, task, attempt, nonce: _ }, outputs } => {
                add(Some(*task), format!("{kind} {attempt} {}", say(token, outputs)));
            }
            // The wait and not the time it ends at.
            Fact::TaskFailed { at, run: _, task, cause, retry_at, reason } => {
                add(Some(*task), format!("{kind} {cause:?} {:?} {reason:?}", retry_at.map(|retry| retry - at)));
            }
            Fact::AttemptSuspected { at, run: _, task, retry_at } => {
                add(Some(*task), format!("{kind} {:?}", retry_at.map(|retry| retry - at)));
            }
            Fact::TaskSkipped { at: _, run: _, task, reason } => add(Some(*task), format!("{kind} {reason:?}")),
            Fact::TaskReady { at: _, run: _, task }
            | Fact::AssignmentAbandoned { at: _, run: _, task }
            | Fact::TaskRunning { at: _, run: _, task }
            | Fact::TaskCancelling { at: _, run: _, task }
            | Fact::TaskCancelled { at: _, run: _, task } => add(Some(*task), kind.into()),
            // Not of the run. The flows, the features and the limits are compared on their own.
            Fact::LimitSet { .. }
            | Fact::FlowRegistered { .. }
            | Fact::FlowActivated { .. }
            | Fact::FlowDeactivated { .. }
            | Fact::Fired { .. }
            | Fact::FeatureEnabled { .. }
            | Fact::SchedulePaused { .. } => {}
        }
    }
    paths
}

/// Outputs whose references are in the storage that `prefix` names, as far as two runs with other storage can agree.
fn apart(prefix: &str, token: &Token, outputs: &[Data]) -> String {
    let said = outputs.iter().map(|Data { name, value }| match value {
        Value::Inline(value) => format!("{name} = {value}"),
        // `version_id`: a store makes one up, and of a file it is the time it was written. `checksum`: a store's tag,
        // or one made of that time; the readers' digests compare the bytes.
        Value::Ref(Ref { uri, version_id: _, checksum: _, size, schema }) => {
            // The storage's name is not the run's, and the run id and the nonce differ, but must be this attempt's own.
            let key = uri.strip_prefix(prefix).unwrap_or_else(|| panic!("{uri} is not in {prefix}"));
            let (run, attempt) = (format!("/{}/", token.run), format!("/{}-{}/", token.attempt, token.nonce));
            assert!(key.contains(&run) && key.contains(&attempt), "{key} is not of {token:?}");
            let key = key.replacen(&run, "/RUN/", 1).replacen(&attempt, &format!("/{}-NONCE/", token.attempt), 1);
            format!("{name} -> {key}, {size} bytes, {schema}")
        }
    });
    said.collect::<Vec<_>>().join("; ")
}

/// The flow as it was published, without its image and the version, a hash that covers the image: a cluster's names
/// the workers' image, and a local run has none.
fn published(journal: &[Fact], id: &str) -> (Flow, Json) {
    let mut flows = journal.iter().filter_map(|fact| match fact {
        Fact::FlowRegistered { flow, .. } if flow.id() == id => Some(flow.clone()),
        _ => None,
    });
    let flow = flows.next().unwrap();
    let mut ir = serde_json::to_value(flow.ir()).unwrap();
    for name in ["image", "version"] {
        assert!(ir.as_object_mut().unwrap().remove(name).is_some());
    }
    (flow, ir)
}

/// When each of the two tasks that share the limit of one had it, from its assignment to its end, in order.
fn held(journal: &[Fact], flow: &Flow) -> Vec<(i64, i64)> {
    let holders = ["held_1", "held_2"].map(|id| flow.position(id).unwrap());
    let mut spans = holders.map(|holder| {
        let from = journal.iter().find(|fact| matches!(fact, Fact::TaskAssigned { token, .. } if token.task == holder));
        let to = journal.iter().find(|fact| matches!(fact, Fact::TaskSucceeded { token, .. } if token.task == holder));
        (from.unwrap().at(), to.unwrap().at())
    });
    spans.sort_unstable();
    spans.to_vec()
}

/// The features and the limits that the journal sets, but for when.
fn settings(journal: &[Fact]) -> BTreeSet<String> {
    let set = journal.iter().filter_map(|fact| match fact {
        Fact::FeatureEnabled { at: _, feature } => Some(format!("{feature:?}")),
        Fact::LimitSet { at: _, name, capacity } => Some(format!("{name}: {capacity}")),
        _ => None,
    });
    set.collect()
}

/// For each failure with another attempt: when that was due, and when it was assigned.
fn retried(journal: &[Fact]) -> Vec<(i64, i64)> {
    let failures = journal.iter().enumerate().filter_map(|(place, fact)| match fact {
        Fact::TaskFailed { task, retry_at: Some(due), .. } => Some((place, *task, *due)),
        _ => None,
    });
    let next = |(place, task, due)| {
        let assigned = |fact: &&Fact| matches!(fact, Fact::TaskAssigned { token, .. } if token.task == task);
        (due, journal[place..].iter().find(assigned).unwrap().at())
    };
    failures.map(next).collect()
}

/// The facts that `ostro run --json` printed.
fn facts(printed: &str) -> Vec<Fact> {
    let lines = printed.lines().enumerate().map(|(before, line)| {
        let line: Json = serde_json::from_str(line).unwrap();
        assert_eq!(line["seq"], json!(before + 1));
        let fact = &line["fact"];
        fact::decode(fact["kind"].as_str().unwrap(), fact.to_string().as_bytes()).unwrap()
    });
    lines.collect()
}

/// One run of the flow `id` on three servers with Postgres and an agent with the settings `env`, and the journal once
/// it has ended.
async fn on_a_cluster(
    python: &str,
    name: &str,
    id: &str,
    params: &str,
    env: &[(&str, String)],
) -> (Cluster, RealAgent, Vec<Fact>) {
    let cluster = Cluster::start(name, &[]).await.unwrap();
    let addresses = cluster.addresses();
    // A local run has every feature on, and a cluster has those its operators turned on.
    for feature in FEATURES {
        enable_feature(&addresses, feature.name()).await;
    }
    let (mut flows, limits) = compile(python, MODULE, "local", &cluster.directory.join("ir"));
    for (limit, capacity) in limits {
        set_limit(&addresses, &limit, capacity).await;
    }
    put_flow(&addresses, flows.remove(id).unwrap()).await;
    let mut agent = RealAgent::start(&cluster, python, MODULE, "local", 16, GRACE, env);
    let run = trigger_with(&addresses, id, "one", params).await.run;
    let deadline = Instant::now() + LONG;
    let journal = loop {
        let journal = cluster.journal().await;
        if ends(&journal).contains_key(&run) {
            break journal;
        }
        agent.check_alive();
        assert!(Instant::now() < deadline, "the run did not end, see {}", cluster.directory.display());
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    (cluster, agent, journal.into_iter().map(|(_, fact)| fact).collect())
}

/// Ends what [`on_a_cluster`] left up, once the test has found what it wanted.
fn take_down(cluster: &Cluster, agent: RealAgent) {
    let left = agent.stop();
    assert!(left.is_empty(), "left running: {left:?}, see {}", cluster.directory.display());
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// The gate of local runs: one flow with a limit, retries, a timeout, both reasons to skip and a program that the
/// worker refuses, run by `ostro run` and on three servers with Postgres. The two journals must tell the same of every
/// task: the kinds of facts in their order, attempts, causes, waits, reasons and outputs. The order in which facts of
/// different tasks mix is left out: tasks that run at once end in any order.
///
/// When it fails, the cluster's database and directory stay, as with the server's other suites: the logs in them are
/// what tells why. Of the local run nothing stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_local_run_takes_the_path_of_a_run_on_a_cluster() {
    if std::env::var_os("TEST_DATABASE_URL").is_none() {
        return skip("TEST_DATABASE_URL is not set");
    }
    let Some(python) = test_python() else { return };

    let command = Local::start(&python, "gate", &[&flow("paths"), "--param", "n=5", "--json"]);
    let (status, printed, errors) = tokio::task::spawn_blocking(|| command.end()).await.unwrap();
    assert_eq!(status, 1, "{errors}");
    let local = facts(&printed);
    let (cluster, agent, clustered) = on_a_cluster(&python, "local_run", "paths", r#"{"n": 5}"#, &[]).await;

    let ((flow, ir), (clustered_flow, clustered_ir)) = (published(&local, "paths"), published(&clustered, "paths"));
    assert_eq!(ir, clustered_ir);
    assert_eq!(settings(&local), settings(&clustered));
    assert_eq!(settings(&local).len(), FEATURES.len() + 1);
    let whole = |_: &Token, outputs: &[Data]| format!("{outputs:?}");
    let (paths_here, paths_there) = (paths(&local, &flow, whole), paths(&clustered, &clustered_flow, whole));
    assert_eq!(paths_here, paths_there);
    // The same is not enough: what the flow is there for did happen.
    let all: Vec<&String> = paths_here.values().flatten().collect();
    for (step, times) in [
        (r#"task_failed User Some(200) Some("RuntimeError: attempt 1 fails on purpose")"#, 1),
        (r#"task_failed User Some(400) Some("RuntimeError: attempt 2 fails on purpose")"#, 1),
        (r#"task_failed User None Some("it ran out of time: 1000 ms")"#, 1),
        ("task_skipped UpstreamFailed", 1),
        ("task_skipped NotTaken", 1),
        ("task_succeeded 3 ", 1),
        ("this worker does not run the program", 1),
        ("run_finished Failed", 1),
    ] {
        assert_eq!(all.iter().filter(|line| line.contains(step)).count(), times, "{step}: {paths_here:#?}");
    }
    assert_eq!(paths_here.len(), flow.tasks().len() + 1);
    for journal in [&local, &clustered] {
        let held = held(journal, &flow);
        assert!(held[0].1 <= held[1].0, "two tasks had a limit of one at once: {held:?}");
        let retried = retried(journal);
        assert_eq!(retried.len(), 2);
        assert!(retried.iter().all(|(due, assigned)| assigned >= due), "an attempt before its time: {retried:?}");
    }
    assert!(ends_as(&local, RunEnd::Failed), "{paths_here:#?}");

    take_down(&cluster, agent);
}

/// A table, a command's copy of it and a value that is no table, all by reference: as files in a local run, in a
/// bucket on a cluster. The journals must say the same but for what names the storage, and the readers must have read
/// the same bytes.
#[tokio::test(flavor = "multi_thread")]
async fn a_local_run_passes_references_as_a_cluster_does() {
    if std::env::var_os("TEST_DATABASE_URL").is_none() {
        return skip("TEST_DATABASE_URL is not set");
    }
    let Some(python) = test_python() else { return };
    let Some(store) = store() else { return };

    let arguments = [&flow("references"), "--param", "n=5", "--json"];
    let command = Local::start_listing(&python, "refs", &arguments, Some("sh"));
    let (status, printed, errors) = tokio::task::spawn_blocking(|| command.end()).await.unwrap();
    assert_eq!(status, 0, "{errors}");
    let local = facts(&printed);
    let (bucket, mut env) = bucket(&store, "local-run");
    env.push(("OSTRO_COMMANDS", "sh".to_owned()));
    let (cluster, agent, clustered) = on_a_cluster(&python, "local_run_ref", "references", r#"{"n": 5}"#, &env).await;

    let ((flow, ir), (clustered_flow, clustered_ir)) =
        (published(&local, "references"), published(&clustered, "references"));
    assert_eq!(ir, clustered_ir);
    assert_eq!(settings(&local), settings(&clustered));
    let paths_here = paths(&local, &flow, |token, outputs| apart("local://", token, outputs));
    let in_bucket = format!("s3://{bucket}/");
    let paths_there = paths(&clustered, &clustered_flow, |token, outputs| apart(&in_bucket, token, outputs));
    assert_eq!(paths_here, paths_there);
    // The same is not enough: three values did go by reference, each reader read one, and the copy is the table.
    let (rows, notes) = stored(5);
    let result = |task: &str| {
        let step = paths_here[task].iter().find(|step| step.starts_with("task_succeeded 1 "));
        step.unwrap_or_else(|| panic!("{task} did not succeed: {paths_here:#?}")).as_str()
    };
    for (task, size) in [("write_sales", rows.len()), ("copy_rows", rows.len()), ("write_notes", notes.len())] {
        let key = format!("return -> artifacts/test/references/RUN/{task}/1-NONCE/return, {size} bytes, {{");
        assert!(result(task).contains(&key), "no `{key}` in {}", result(task));
    }
    let read = format!(r#"{{"count":5,"digest":"{}"}}"#, ostro_blob::sha256(rows.as_bytes()));
    assert!(result("count_written").contains(&read), "{paths_here:#?}");
    assert_eq!(result("count_written"), result("count_copied"));
    assert!(result("read_notes").contains("note 0 note 1 note 2 note 3 note 4"), "{paths_here:#?}");
    assert_eq!(paths_here.len(), flow.tasks().len() + 1);
    assert!(ends_as(&local, RunEnd::Succeeded), "{paths_here:#?}");

    take_down(&cluster, agent);
}

/// One run, started by hand, with this end.
fn ends_as(journal: &[Fact], wanted: RunEnd) -> bool {
    let created: Vec<_> = journal.iter().filter(|fact| matches!(fact, Fact::RunCreated { .. })).collect();
    matches!(created[..], [Fact::RunCreated { trigger: Trigger::Manual, .. }])
        && matches!(journal.last(), Some(Fact::RunFinished { end, .. }) if *end == wanted)
}
