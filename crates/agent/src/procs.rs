//! Ends a task's processes and everything they started, and says so only once none of them is left.
//!
//! What a task started is found by its parent links while they hold, and by the process groups that its processes
//! lead, which keep a child started through a shell even after its parent is gone. A child in a session of its own
//! is found only while the process that started it lives: the agent therefore ends a task before it lets the task's
//! process go. Everything found is stopped before it is killed, so that nothing can start another process unseen.
//! The signals are system calls: no program is started to send one, which a machine short of processes, memory or
//! descriptors could not do.
//!
//! A process is told apart from a later one with the same pid by when it started. On Linux that is its start time in
//! clock ticks since boot, read from `/proc`, together with the boot's id: both come from the kernel's own count,
//! which a step of the wall clock does not move, and a record of another boot matches no live process. Elsewhere
//! (development only) it is the start date `ps` prints, to the second.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rustix::io::Errno;
use rustix::process::{Pid, Signal};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep};

/// How often the process table is read while processes are dying.
const POLL: Duration = Duration::from_millis(20);
/// How often it is read once nothing readable of them is left and only a process that cannot be read keeps the end
/// from being confirmed: a full read costs about 5 µs per process, and such a state may last.
const UNCONFIRMED_POLL: Duration = Duration::from_secs(1);
/// How often the agent repeats that it cannot confirm an end, while it cannot.
const UNCONFIRMED_LOG: Duration = Duration::from_secs(60);

/// A process, told apart from a later one with the same pid by when it started.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proc {
    pub pid: u32,
    /// On Linux `<boot id>/<start ticks>`; elsewhere as `ps` gives it.
    pub started: String,
    /// It led its process group when it was found. The group outlives it while any member lives, and its id is not
    /// given to another process meanwhile.
    pub leads_group: bool,
}

struct Row {
    pid: u32,
    ppid: u32,
    pgid: u32,
    started: String,
}

/// Every live process that could be read; a zombie has ended and only waits for its parent.
#[derive(Default)]
struct Table {
    rows: Vec<Row>,
    /// Processes that could not be read, and why. Any of them may be one to end: none is taken for gone, so no end
    /// is confirmed while there are any.
    unreadable: Vec<(u32, String)>,
}

/// The table as one read gives it, for this caller alone.
#[cfg(target_os = "linux")]
async fn read_table() -> io::Result<Table> {
    tokio::task::spawn_blocking(linux::table).await.map_err(io::Error::other)?
}

/// `ps` shows a process whose first thread has ended while others run as running, not as a zombie.
#[cfg(not(target_os = "linux"))]
async fn read_table() -> io::Result<Table> {
    let mut ps = tokio::process::Command::new("ps");
    ps.env("LC_ALL", "C").args(["-A", "-o", "pid=,ppid=,pgid=,stat=,lstart="]);
    let output = ps.output().await?;
    if !output.status.success() {
        return Err(io::Error::other(format!("ps failed: {}", output.status)));
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let row = |line: &str| {
        let mut fields = line.split_whitespace();
        let mut number = || fields.next().and_then(|field| field.parse().ok());
        let (pid, ppid, pgid) = (number()?, number()?, number()?);
        let state = fields.next()?;
        let started = fields.collect::<Vec<_>>().join(" ");
        (!state.starts_with('Z')).then_some(Row { pid, ppid, pgid, started })
    };
    Ok(Table { rows: text.lines().filter_map(row).collect(), unreadable: Vec::new() })
}

/// Reads of the table, one at a time, each shared by every caller that asked before it began.
///
/// A read costs about 5 µs per process on the machine. When every ending task read the table for itself, a thousand
/// tasks ending together spent that a thousand times a round, and the kill outlasted what the core waits for it.
///
/// No caller gets a read that began before it asked: an end takes a process for gone, or for stopped with nothing
/// new started, from the read after its last signal, and a read begun earlier may not show what that signal did or
/// what the process started just before it.
struct Reads {
    /// How many reads have begun. A caller notes it when it asks.
    begun: AtomicU64,
    /// The number of the last read that succeeded, and what it gave. Held for the whole of a read, so only one is
    /// waited for at a time. A read that fails is given to nobody else. A caller that is dropped while it reads lets
    /// the next one read (its own read may run on beside that one; what it gives is thrown away). A caller must be
    /// polled or dropped: the lock passes to the next in line even if nobody polls it, and then all others wait.
    last: tokio::sync::Mutex<(u64, Option<Arc<Table>>)>,
}

impl Reads {
    const fn new() -> Self {
        Self { begun: AtomicU64::new(0), last: tokio::sync::Mutex::const_new((0, None)) }
    }

    async fn read<F: Future<Output = io::Result<Table>>>(&self, read: impl FnOnce() -> F) -> io::Result<Arc<Table>> {
        let asked = self.begun.load(Ordering::SeqCst);
        let mut last = self.last.lock().await;
        if let (number, Some(table)) = &*last
            && *number > asked
        {
            return Ok(Arc::clone(table));
        }
        // Counted before it begins: whoever asks from here on does not get this read.
        let number = self.begun.fetch_add(1, Ordering::SeqCst) + 1;
        let table = Arc::new(read().await?);
        *last = (number, Some(Arc::clone(&table)));
        Ok(table)
    }
}

/// The table, from a read that began after this was first awaited (see `Reads`).
async fn table() -> io::Result<Arc<Table>> {
    static READS: Reads = Reads::new();
    READS.read(read_table).await
}

/// Whether the process was found in this boot. Only Linux tells boots apart.
#[cfg(target_os = "linux")]
fn this_boot(proc: &Proc, boot: &str) -> bool {
    proc.started.strip_prefix(boot).is_some_and(|rest| rest.starts_with('/'))
}

#[cfg(target_os = "linux")]
fn boot() -> io::Result<String> {
    linux::boot()
}

#[cfg(not(target_os = "linux"))]
fn this_boot(_: &Proc, _: &str) -> bool {
    true
}

#[cfg(not(target_os = "linux"))]
fn boot() -> io::Result<String> {
    Ok(String::new())
}

/// The live process with this pid, if `parent` (when given) is its parent: a pid that was reused meanwhile names
/// somebody else's process. It fails while the table cannot be read in full: a task whose end could not be confirmed
/// is not started.
pub async fn identify(pid: u32, parent: Option<u32>) -> io::Result<Option<Proc>> {
    identify_reading(pid, parent, table).await
}

/// A child of the agent that was started in a group of its own, to be given to `end`. One that has ended by now, and was
/// not waited for before this was called, still names its group, in which what it started may live. Tried again until
/// the table can be read: it cannot be ended before that either.
pub async fn led(pid: u32) -> Proc {
    loop {
        let found = identify(pid, Some(std::process::id())).await;
        match found.and_then(|found| Ok((found, boot()?))) {
            Ok((Some(found), _)) => return found,
            Ok((None, boot)) => return Proc { pid, started: format!("{boot}/"), leads_group: true },
            Err(error) => tracing::error!("cannot look up process {pid}, which the agent started: {error}"),
        }
        sleep(UNCONFIRMED_POLL).await;
    }
}

/// `identify`, with the table read by `read`. A read that missed some process is tried once more: it is shared by
/// every lookup that waited for it, and one process that could not be read for a moment would fail them all.
async fn identify_reading<T: Borrow<Table>, F: Future<Output = io::Result<T>>>(
    pid: u32,
    parent: Option<u32>,
    read: impl Fn() -> F,
) -> io::Result<Option<Proc>> {
    match find(read().await?.borrow(), pid, parent) {
        Err(_) => find(read().await?.borrow(), pid, parent),
        found => found,
    }
}

fn find(table: &Table, pid: u32, parent: Option<u32>) -> io::Result<Option<Proc>> {
    whole(table)?;
    let found = table.rows.iter().find(|row| row.pid == pid && parent.is_none_or(|parent| row.ppid == parent));
    Ok(found.map(|row| Proc { pid, leads_group: row.pgid == pid, started: row.started.clone() }))
}

/// Fails unless the agent can read every process, process 1 included, which a `/proc` mounted with `hidepid` hides
/// from an unprivileged agent or keeps it from reading. Without that no end could ever be confirmed. On Linux `/proc`
/// must also be mounted without `hidepid`: what it hides is not listed at all, so a full read cannot tell.
pub async fn readable() -> io::Result<()> {
    #[cfg(target_os = "linux")]
    linux::shows_all(&std::fs::read_to_string("/proc/self/mountinfo")?)?;
    whole(&read_table().await?)
}

fn whole(table: &Table) -> io::Result<()> {
    if !table.unreadable.is_empty() {
        let why: Vec<&str> = table.unreadable.iter().map(|(_, why)| why.as_str()).collect();
        return Err(io::Error::other(format!("cannot read every process: {}", why.join("; "))));
    }
    if !table.rows.iter().any(|row| row.pid == 1) {
        return Err(io::Error::other("cannot see process 1"));
    }
    Ok(())
}

/// Those of `known` that still live, and every live process they or the groups in `groups` started. Adds the groups
/// that new members lead. A group is kept with its leader's start: once its id belongs to a live process that started
/// otherwise, the group is gone (the kernel does not reuse the id of a group that has members) and is dropped.
///
/// Never the agent's own group, the group of pid 1, nor the ids 0 and 1, whatever a record says: the system call takes
/// 0 for the caller's own group and -1 for every process it may signal.
fn members(rows: &[Row], known: &[Proc], groups: &mut HashMap<u32, String>) -> Vec<Proc> {
    let me = std::process::id();
    let usable = |row: &&Row| row.pid > 1 && row.pid != me;
    let group_of = |pid: u32| rows.iter().find(|row| row.pid == pid).map(|row| row.pgid);
    let forbidden = [Some(0), Some(1), group_of(me), group_of(1)];
    groups.retain(|group, started| {
        !forbidden.contains(&Some(*group))
            && rows.iter().find(|row| row.pid == *group).is_none_or(|row| row.started == *started)
    });
    let mut found: HashMap<u32, Proc> = rows
        .iter()
        .filter(usable)
        .filter(|row| known.iter().any(|proc| proc.pid == row.pid && proc.started == row.started))
        .map(|row| (row.pid, Proc { pid: row.pid, started: row.started.clone(), leads_group: row.pid == row.pgid }))
        .collect();
    groups.extend(found.values().filter(|proc| proc.leads_group).map(|proc| (proc.pid, proc.started.clone())));
    loop {
        let before = found.len();
        for row in rows.iter().filter(usable) {
            if !found.contains_key(&row.pid) && (found.contains_key(&row.ppid) || groups.contains_key(&row.pgid)) {
                let leads_group = row.pid == row.pgid;
                if leads_group && !forbidden.contains(&Some(row.pid)) {
                    groups.insert(row.pid, row.started.clone());
                }
                found.insert(row.pid, Proc { pid: row.pid, started: row.started.clone(), leads_group });
            }
        }
        if found.len() == before {
            return found.into_values().collect();
        }
    }
}

/// Whom a signal is for: a process, or every process of a group, by its id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Target {
    Process(u32),
    Group(u32),
}

/// Sends one signal; a target that is gone by now is fine. Every signal that is sent passes here, and the ids that
/// must never get one are refused here, right before the calls, whatever was found or recorded: 0 and 1 (group 1 is
/// every process the agent may signal), the agent itself and its own group. An id too large for a pid is refused too:
/// made one, it would be negative, and name a group.
///
/// Without a signal it only asks whether one could be sent (signal 0): what is refused can be tested without harm.
fn send(target: Target, signal: Option<Signal>) -> io::Result<()> {
    let (Target::Process(id) | Target::Group(id)) = target;
    let own = match target {
        Target::Process(_) => rustix::process::getpid(),
        Target::Group(_) => rustix::process::getpgrp(),
    };
    let pid = i32::try_from(id).ok().and_then(Pid::from_raw);
    let Some(pid) = pid.filter(|pid| !pid.is_init() && *pid != own) else {
        return Err(io::Error::other("the agent never signals it"));
    };
    unless_gone(match (target, signal) {
        (Target::Process(_), Some(signal)) => rustix::process::kill_process(pid, signal),
        (Target::Group(_), Some(signal)) => rustix::process::kill_process_group(pid, signal),
        (Target::Process(_), None) => rustix::process::test_kill_process(pid),
        (Target::Group(_), None) => rustix::process::test_kill_process_group(pid),
    })
}

fn unless_gone(sent: Result<(), Errno>) -> io::Result<()> {
    match sent {
        Ok(()) | Err(Errno::SRCH) => Ok(()),
        Err(error) => Err(io::Error::from_raw_os_error(error.raw_os_error())),
    }
}

/// Sends the signal to each. One that cannot be signalled holds up no other.
fn signal(signal: Signal, targets: impl IntoIterator<Item = Target>) {
    /// When the agent last said that it could not send one: for all ends together, not every round of each.
    static UNSENT_SAID: std::sync::Mutex<Option<Instant>> = std::sync::Mutex::new(None);
    for target in targets {
        if let Err(error) = send(target, Some(signal)) {
            say_unsent(target, &error, &mut UNSENT_SAID.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
        }
    }
}

/// At most once every `UNCONFIRMED_LOG`; `said` is when it last said so.
fn say_unsent(target: Target, error: &io::Error, said: &mut Option<Instant>) {
    if said.is_none_or(|said| said.elapsed() >= UNCONFIRMED_LOG) {
        tracing::error!("cannot signal {target:?}, so its task may not end: {error}");
        *said = Some(Instant::now());
    }
}

/// Fails unless the agent can send signals and tell its own group from others: no task could be ended otherwise, and
/// every end would wait for ever. It asks about the agent itself, with signal 0, which sends nothing: a sandbox may
/// refuse the system call. This is the one call outside `send`, which refuses the agent.
pub async fn can_signal() -> io::Result<()> {
    knows_itself(&read_table().await?.rows, std::process::id())?;
    rustix::process::test_kill_process(rustix::process::getpid())
        .map_err(|error| io::Error::from_raw_os_error(error.raw_os_error()))
}

/// A table of another pid namespace does not show the agent. A group outside the agent's own namespace reads 0, which
/// `send` could not compare with: `getpgrp` must not be called then, as its result is taken for an id without a check.
fn knows_itself(rows: &[Row], me: u32) -> io::Result<()> {
    match rows.iter().find(|row| row.pid == me).map(|row| row.pgid) {
        None => Err(io::Error::other("the agent does not find itself in the process table")),
        Some(0) => Err(io::Error::other(
            "the agent's process group is outside its pid namespace: start the agent in a session of its own, for \
             example with setsid",
        )),
        Some(_) => Ok(()),
    }
}

fn processes(procs: &[Proc]) -> impl Iterator<Item = Target> + '_ {
    procs.iter().map(|proc| Target::Process(proc.pid))
}

/// Asks the processes to stop, kills what is left after `grace`, and returns once none of them, and nothing they
/// started, lives. It fails only before it has sent anything, so trying it again does not restart the grace.
pub async fn end(roots: &[Proc], grace: Duration) -> io::Result<()> {
    end_reading(roots, grace, table).await
}

/// `end`, with the table read by `read`. What can be read is signalled every round, even while some process cannot
/// be read: one unreadable process must not hold up the kill of every task. Only the end is not confirmed then.
async fn end_reading<T: Borrow<Table>, F: Future<Output = io::Result<T>>>(
    roots: &[Proc],
    grace: Duration,
    read: impl Fn() -> F,
) -> io::Result<()> {
    // Nothing can be linked to no process, not even one that cannot be read.
    if roots.is_empty() {
        return Ok(());
    }
    let boot = boot()?;
    // The group of a root of another boot is not that root's: its id may be anybody's now.
    let mut groups: HashMap<u32, String> = roots
        .iter()
        .filter(|proc| proc.leads_group && this_boot(proc, &boot))
        .map(|proc| (proc.pid, proc.started.clone()))
        .collect();
    let mut said = None;
    // Only this read may fail the end: nothing was sent yet, so the caller may start the end again. Every later read
    // is tried again in place (`reread`): an end that sent the soft signal goes on from where it was.
    let table = read().await?;
    let table = table.borrow();
    let mut failed = None;
    let mut seen_all = complete(table, &mut said);
    let mut known = still(table, roots, &mut groups);
    signal(Signal::TERM, processes(&seen(table, &known)));
    let soft_until = Instant::now() + grace;
    loop {
        if known.is_empty() && seen_all {
            return Ok(());
        }
        if Instant::now() >= soft_until {
            break;
        }
        sleep(POLL).await;
        let table = reread(&read, &mut failed).await;
        let table = table.borrow();
        seen_all = complete(table, &mut said);
        known = still(table, &known, &mut groups);
    }
    // Stopped, a process cannot start another one, so a few rounds find them all.
    let mut stopped: Vec<Proc> = Vec::new();
    loop {
        let all: Vec<Proc> = known.iter().chain(&stopped).cloned().collect();
        let table = reread(&read, &mut failed).await;
        let table = table.borrow();
        let found = still(table, &all, &mut groups);
        let unseen: Vec<Proc> = found.into_iter().filter(|proc| !stopped.contains(proc)).collect();
        if unseen.is_empty() {
            break;
        }
        signal(Signal::STOP, processes(&seen(table, &unseen)));
        stopped.extend(unseen);
    }
    loop {
        let table = reread(&read, &mut failed).await;
        let table = table.borrow();
        let seen_all = complete(table, &mut said);
        stopped = still(table, &stopped, &mut groups);
        if stopped.is_empty() && seen_all {
            return Ok(());
        }
        let readable = seen(table, &stopped);
        signal(Signal::KILL, kill_targets(&table.rows, &groups, &readable));
        sleep(if readable.is_empty() { UNCONFIRMED_POLL } else { POLL }).await;
    }
}

/// A read of the table, tried again every `UNCONFIRMED_POLL` until it succeeds (descriptors run short, say). Said when
/// it starts failing, then every `UNCONFIRMED_LOG` while it lasts; `failed` is when it last said so.
async fn reread<T, F: Future<Output = io::Result<T>>>(read: &impl Fn() -> F, failed: &mut Option<Instant>) -> T {
    loop {
        match read().await {
            Ok(table) => return table,
            Err(error) => {
                if failed.is_none_or(|failed| failed.elapsed() >= UNCONFIRMED_LOG) {
                    tracing::error!("cannot read the process table while ending processes (trying again): {error}");
                    *failed = Some(Instant::now());
                }
                sleep(UNCONFIRMED_POLL).await;
            }
        }
    }
}

/// Only what this read verified: a pid that could not be read may be somebody else's by now.
fn seen(table: &Table, procs: &[Proc]) -> Vec<Proc> {
    procs.iter().filter(|proc| table.rows.iter().any(|row| row.pid == proc.pid)).cloned().collect()
}

/// `members`, and those of `tracked` that could not be read this time: not seen is not gone. They block the
/// confirmation only: they are signalled once a read verifies them again.
fn still(table: &Table, tracked: &[Proc], groups: &mut HashMap<u32, String>) -> Vec<Proc> {
    let mut found = members(&table.rows, tracked, groups);
    let unreadable = |proc: &&Proc| table.unreadable.iter().any(|(pid, _)| *pid == proc.pid);
    let hidden: Vec<Proc> = tracked.iter().filter(unreadable).filter(|proc| !found.contains(proc)).cloned().collect();
    found.extend(hidden);
    found
}

/// Whether the read saw every process. When it did not, it says which it could not read, loudly: when that starts,
/// then every `UNCONFIRMED_LOG` while it lasts. `said` is when it last said so.
fn complete(table: &Table, said: &mut Option<Instant>) -> bool {
    if table.unreadable.is_empty() {
        *said = None;
        return true;
    }
    if said.is_none_or(|said| said.elapsed() >= UNCONFIRMED_LOG) {
        let why: Vec<&str> = table.unreadable.iter().map(|(_, why)| why.as_str()).collect();
        tracing::error!(
            "cannot confirm that the processes are gone while some cannot be read (still signalling the rest): {}",
            why.join("; ")
        );
        *said = Some(Instant::now());
    }
    false
}

/// The groups that have members in this read, then the processes. An empty group's id may soon be another
/// process's.
fn kill_targets(rows: &[Row], groups: &HashMap<u32, String>, stopped: &[Proc]) -> Vec<Target> {
    let live =
        groups.keys().filter(|group| rows.iter().any(|row| row.pgid == **group)).map(|group| Target::Group(*group));
    live.chain(processes(stopped)).collect()
}

#[cfg(target_os = "linux")]
mod linux {
    use std::fs;
    use std::io;

    use super::{Row, Table};

    /// Fails unless the mount at `/proc`, in `/proc/self/mountinfo`, is a `proc` mount with `hidepid` absent or off.
    /// A line is `id parent dev root point options [optional...] - type source super-options`: `hidepid` is a super
    /// option, and paths have their spaces escaped. Of several mounts at `/proc`, the one on top is seen: the one no
    /// other is mounted on.
    pub fn shows_all(mountinfo: &str) -> io::Result<()> {
        let at_proc: Vec<&str> = mountinfo.lines().filter(|line| line.split(' ').nth(4) == Some("/proc")).collect();
        let id = |line: &str, field: usize| line.split(' ').nth(field).map(str::to_owned);
        let line = at_proc
            .iter()
            .find(|line| !at_proc.iter().any(|other| id(other, 1) == id(line, 0)))
            .ok_or_else(|| io::Error::other("nothing is mounted at /proc"))?;
        let mut fields = line.split_once(" - ").map(|(_, after)| after.split(' ')).into_iter().flatten();
        if fields.next() != Some("proc") {
            return Err(io::Error::other(format!("/proc is not a proc mount: {line}")));
        }
        let options = fields.nth(1).unwrap_or_default();
        match options.split(',').find_map(|option| option.strip_prefix("hidepid=")) {
            None | Some("0" | "off") => Ok(()),
            Some(hidden) => Err(io::Error::other(format!("/proc is mounted with hidepid={hidden}"))),
        }
    }

    pub fn boot() -> io::Result<String> {
        Ok(fs::read_to_string("/proc/sys/kernel/random/boot_id")?.trim().to_owned())
    }

    /// No such process: the error a read of its `/proc` file gives once it has ended.
    const ESRCH: i32 = 3;

    /// From `/proc/<pid>/stat`: whether it lives, the parent, the group and the start ticks. The command name, in
    /// parentheses, may hold any bytes, not only UTF-8 (the kernel cuts it at 15 bytes, inside a letter too), so the
    /// fields are counted from the last `)`; what follows it is ASCII.
    ///
    /// The state is its first thread's: once that thread has ended it reads `Z` while the other threads still run.
    /// Such a process lives; it counts its threads with the first one, so a real zombie is the one with one thread.
    pub fn parse(stat: &[u8]) -> Option<(bool, u32, u32, u64)> {
        let tail = std::str::from_utf8(stat.get(stat.iter().rposition(|byte| *byte == b')')? + 1..)?).ok()?;
        let fields: Vec<&str> = tail.split_whitespace().collect();
        let state = fields.first()?.chars().next()?;
        let threads: u32 = fields.get(17)?.parse().ok()?;
        let lives = !matches!(state, 'Z' | 'X') || threads > 1;
        Some((lives, fields.get(1)?.parse().ok()?, fields.get(2)?.parse().ok()?, fields.get(19)?.parse().ok()?))
    }

    /// None once the process has ended. A stat that does not parse was seen once on Linux, not again in many runs:
    /// it is read again before the read is given up.
    fn read_stat(pid: u32) -> io::Result<Option<(bool, u32, u32, u64)>> {
        let path = format!("/proc/{pid}/stat");
        let mut length = 0;
        for _ in 0..3 {
            let stat = match fs::read(&path) {
                Ok(stat) => stat,
                // It ended between the listing and the read.
                Err(error) if error.kind() == io::ErrorKind::NotFound || error.raw_os_error() == Some(ESRCH) => {
                    return Ok(None);
                }
                Err(error) => return Err(io::Error::new(error.kind(), format!("{path}: {error}"))),
            };
            if let Some(parsed) = parse(&stat) {
                return Ok(Some(parsed));
            }
            length = stat.len();
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        Err(io::Error::other(format!("{path} does not parse ({length} bytes)")))
    }

    /// Only a process that has ended is left out. One that cannot be read for another reason is listed as such: left
    /// out, it would count as gone while it may run.
    pub fn table() -> io::Result<Table> {
        let boot = boot()?;
        let mut table = Table::default();
        for entry in fs::read_dir("/proc")? {
            let Some(pid) = entry?.file_name().to_str().and_then(|name| name.parse::<u32>().ok()) else { continue };
            match read_stat(pid) {
                Ok(Some((true, ppid, pgid, ticks))) => {
                    table.rows.push(Row { pid, ppid, pgid, started: format!("{boot}/{ticks}") });
                }
                Ok(_) => {}
                Err(error) => table.unreadable.push((pid, error.to_string())),
            }
        }
        Ok(table)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::process::Stdio;
    use std::sync::OnceLock;

    use tokio::process::Command;

    fn alive(pid: u32) -> bool {
        let state = std::process::Command::new("ps").args(["-o", "stat=", "-p", &pid.to_string()]).output().unwrap();
        let state = String::from_utf8(state.stdout).unwrap();
        !state.trim().is_empty() && !state.trim().starts_with('Z')
    }

    async fn descendants(pid: u32) -> Vec<u32> {
        let rows = read_table().await.unwrap().rows;
        let mut found = vec![pid];
        loop {
            let more: Vec<u32> =
                rows.iter().filter(|r| found.contains(&r.ppid) && !found.contains(&r.pid)).map(|r| r.pid).collect();
            if more.is_empty() {
                return found;
            }
            found.extend(more);
        }
    }

    /// Starts `sh -c script` and waits until it has `count` processes in its tree.
    async fn tree(script: &str, count: usize) -> (tokio::process::Child, Vec<u32>) {
        let child = Command::new("sh").args(["-c", script]).stdin(Stdio::null()).spawn().unwrap();
        let pid = child.id().unwrap();
        for _ in 0..500 {
            let found = descendants(pid).await;
            if found.len() >= count {
                return (child, found);
            }
            sleep(POLL).await;
        }
        panic!("{script} did not start its children");
    }

    async fn ended_within(roots: &[Proc], grace: Duration) -> Duration {
        let started = Instant::now();
        tokio::time::timeout(Duration::from_secs(20), end(roots, grace)).await.unwrap().unwrap();
        started.elapsed()
    }

    #[tokio::test]
    async fn a_child_through_a_shell_and_one_in_a_session_of_its_own_end_with_the_task() {
        let script = "sleep 301 & perl -MPOSIX -e 'if (!fork) { POSIX::setsid(); exec qw(sleep 302) } wait' & wait";
        let (_child, pids) = tree(script, 4).await;
        let root = identify(pids[0], None).await.unwrap().unwrap();
        ended_within(&[root], Duration::from_secs(5)).await;
        let left: Vec<u32> = pids.into_iter().filter(|pid| alive(*pid)).collect();
        assert!(left.is_empty(), "still alive: {left:?}");
    }

    #[tokio::test]
    async fn what_ignores_the_soft_signal_is_killed_after_the_grace() {
        let (_child, pids) = tree("trap '' TERM; sleep 303 & wait", 2).await;
        let root = identify(pids[0], None).await.unwrap().unwrap();
        let took = ended_within(&[root], Duration::from_millis(300)).await;
        assert!(pids.iter().all(|pid| !alive(*pid)), "survived the kill");
        assert!(took >= Duration::from_millis(300), "killed before the grace was over: {took:?}");
    }

    /// After a restart the task's process may be gone; a child through a shell stays in its group.
    #[tokio::test]
    async fn the_group_of_a_task_that_is_gone_is_still_ended() {
        // Three seconds for the test to find the task's process before it goes, also on a loaded machine.
        let script = "perl -MPOSIX -e 'setpgid(0, 0); if (!fork) { exec qw(sleep 304) } sleep 3'; :";
        let (_child, pids) = tree(script, 3).await;
        let task = identify(pids[1], None).await.unwrap().unwrap();
        assert!(task.leads_group);
        while alive(task.pid) {
            sleep(POLL).await;
        }
        assert!(alive(pids[2]), "the test needs the orphan alive");
        ended_within(&[task], Duration::from_secs(5)).await;
        assert!(!alive(pids[2]), "the orphan in the task's group survived");
    }

    /// The task's process has ended and another one got its pid.
    #[tokio::test]
    async fn a_kill_spares_a_process_that_only_has_the_pid_of_the_task() {
        let (_child, pids) = tree("exec sleep 305", 1).await;
        let mut stranger = identify(pids[0], None).await.unwrap().unwrap();
        stranger.started = "Thu Jan  1 00:00:00 1970".into();
        ended_within(&[stranger], Duration::from_secs(5)).await;
        let survived = alive(pids[0]);
        signal(Signal::KILL, pids.iter().copied().map(Target::Process));
        assert!(survived, "killed a process that is not the attempt's");
    }

    /// The same, when the stranger leads a group: the recorded task led a group with that id once, but the id is
    /// another group's now.
    #[tokio::test]
    async fn a_kill_spares_the_group_of_a_process_that_only_has_the_pid_of_the_task() {
        let mut child = Command::new("sleep").arg("306").process_group(0).spawn().unwrap();
        let pid = child.id().unwrap();
        let mut stranger = identify(pid, None).await.unwrap().unwrap();
        assert!(stranger.leads_group, "the test needs a group leader");
        stranger.started = format!("{}1", stranger.started);
        ended_within(&[stranger], Duration::from_secs(5)).await;
        let survived = alive(pid);
        drop(child.kill().await);
        assert!(survived, "killed the group of a process that only has the pid of the task");
    }

    #[tokio::test]
    async fn a_process_is_found_only_under_its_own_parent() {
        let (_child, pids) = tree("sleep 307 & wait", 2).await;
        let own = identify(pids[1], Some(pids[0])).await.unwrap();
        let other = identify(pids[1], Some(std::process::id())).await.unwrap();
        signal(Signal::KILL, pids.iter().copied().map(Target::Process));
        assert!(own.is_some());
        assert!(other.is_none(), "found under another parent");
    }

    fn row(pid: u32, ppid: u32, pgid: u32) -> Row {
        Row { pid, ppid, pgid, started: format!("s{pid}") }
    }

    /// A record may name any group: one that is ours or pid 1's is never taken, nor are the ids that the system
    /// call reads as "my group" and "everybody". Rows only: nothing is signalled.
    #[test]
    fn the_agents_own_group_and_that_of_pid_1_are_never_taken() {
        let (me, ours, theirs) = (std::process::id(), 4_000_000_001, 4_000_000_010);
        let rows = [
            Row { pid: me, ppid: 4_000_000_000, pgid: ours, started: "me".into() },
            row(4_000_000_002, 4_000_000_000, ours),
            row(1, 0, 1),
            row(2, 0, 0),
            row(4_000_000_011, 1, theirs),
        ];
        let mut groups: HashMap<u32, String> =
            [(0, "x".into()), (1, "s1".into()), (ours, "gone".into()), (theirs, "gone".into())].into();
        let found = members(&rows, &[], &mut groups);
        let found: Vec<u32> = found.iter().map(|proc| proc.pid).collect();
        assert_eq!(found, [4_000_000_011], "took a process of a group that is not the task's");
        assert_eq!(groups.keys().copied().collect::<Vec<_>>(), [theirs]);
    }

    #[test]
    fn only_groups_with_members_in_the_latest_read_are_killed() {
        let rows = [row(4_000_000_021, 1, 4_000_000_020)];
        let groups: HashMap<u32, String> = [(4_000_000_020, "a".into()), (4_000_000_030, "b".into())].into();
        assert_eq!(kill_targets(&rows, &groups, &[]), [Target::Group(4_000_000_020)]);
    }

    /// Whatever a caller asks for. Asked with signal 0, so that only this test fails when the refusal is gone, and
    /// nothing is signalled.
    #[test]
    fn what_must_never_be_signalled_is_refused_right_before_the_call() {
        let (me, ours) = (std::process::id(), rustix::process::getpgrp().as_raw_pid().cast_unsigned());
        let mut refused = vec![Target::Process(me), Target::Group(ours)];
        // `-1` and `-2` as an unsigned id, and the first id that is too large.
        for id in [0, 1, u32::MAX, u32::MAX - 1, 1 << 31] {
            refused.extend([Target::Process(id), Target::Group(id)]);
        }
        let reached: Vec<Target> = refused
            .into_iter()
            // An error of the system has a number: then the call was made.
            .filter(|target| !matches!(send(*target, None), Err(error) if error.raw_os_error().is_none()))
            .collect();
        assert_eq!(reached, [], "a call was made for these");
    }

    /// The other side of the refusals: a process and a group that are not the agent's are signalled, and once they are
    /// gone that is no error.
    #[tokio::test]
    async fn a_process_and_a_group_of_others_are_signalled_and_gone_is_no_error() {
        for target in [Target::Process, Target::Group] {
            let mut child = Command::new("sleep").arg("348").process_group(0).spawn().unwrap();
            let target = target(child.id().unwrap());
            send(target, Some(Signal::KILL)).unwrap();
            let ended = tokio::time::timeout(Duration::from_secs(5), child.wait()).await.unwrap().unwrap();
            assert!(!ended.success());
            // Asked with signal 0: the id is free now, and may be somebody else's.
            send(target, None).unwrap();
        }
    }

    #[test]
    fn an_agent_that_does_not_know_itself_or_its_group_is_told_why() {
        let rows = [row(1, 0, 1), row(70, 1, 0), row(71, 1, 1)];
        assert!(knows_itself(&rows, 71).is_ok());
        let said = knows_itself(&rows, 70).unwrap_err().to_string();
        assert!(said.contains("outside its pid namespace") && said.contains("setsid"), "{said}");
        let said = knows_itself(&rows, 72).unwrap_err().to_string();
        assert!(said.contains("does not find itself"), "{said}");
    }

    /// Gone is what every end is after. Anything else, above all "not permitted", keeps a task alive: it is said, once
    /// a minute.
    #[test]
    fn a_signal_that_is_not_sent_is_an_error_unless_its_target_is_gone_and_said_once_a_minute() {
        assert!(unless_gone(Err(Errno::SRCH)).is_ok());
        let refused = unless_gone(Err(Errno::PERM)).unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::PermissionDenied);
        let mut said = None;
        say_unsent(Target::Process(4_000_000_100), &refused, &mut said);
        let first = said;
        assert!(first.is_some(), "not said");
        say_unsent(Target::Group(4_000_000_101), &refused, &mut said);
        assert_eq!(said, first, "said again within a minute");
    }

    /// A process that cannot be read holds up only the confirmation: everything that can be read is signalled.
    #[tokio::test]
    async fn an_unreadable_process_holds_up_no_signal_only_the_confirmation() {
        let (_child, pids) = tree("exec sleep 343", 1).await;
        let root = identify(pids[0], None).await.unwrap().unwrap();
        let readable = std::sync::atomic::AtomicBool::new(false);
        let read = || async {
            let mut table = read_table().await?;
            if !readable.load(std::sync::atomic::Ordering::SeqCst) {
                table.unreadable.push((4_000_000_050, "made up".into()));
            }
            Ok(table)
        };
        let end = end_reading(std::slice::from_ref(&root), Duration::from_millis(100), read);
        tokio::pin!(end);
        let deadline = Instant::now() + Duration::from_secs(5);
        while alive(pids[0]) || Instant::now() + Duration::from_secs(4) < deadline {
            tokio::select! {
                ended = &mut end => {
                    let left = alive(pids[0]);
                    signal(Signal::KILL, [Target::Process(pids[0])]);
                    panic!("ended while a process could not be read ({ended:?}); the task's process alive: {left}");
                }
                () = sleep(POLL) => {}
            }
            assert!(Instant::now() < deadline, "not signalled while a process could not be read");
        }
        readable.store(true, std::sync::atomic::Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(5), end).await.unwrap().unwrap();
    }

    fn made_up(rows: Vec<Row>, unreadable: &[u32]) -> Table {
        Table { rows, unreadable: unreadable.iter().map(|pid| (*pid, format!("/proc/{pid}/stat: made up"))).collect() }
    }

    /// The made-up table of the read with this number: its one row has the number for a pid.
    fn numbered(number: u32) -> io::Result<Table> {
        Ok(made_up(vec![row(number, 0, number)], &[]))
    }

    /// Polls the caller until it waits: for its own read, or for the read before it.
    async fn waits<T>(caller: &mut (impl Future<Output = T> + Unpin)) {
        assert!(tokio::time::timeout(Duration::from_millis(20), caller).await.is_err());
    }

    /// A thousand tasks ending together must not read the table a thousand times a round: the first caller reads,
    /// and all that asked while it read share the next read.
    #[tokio::test]
    async fn callers_that_ask_together_share_a_read() {
        let reads = Arc::new(Reads::new());
        let count = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let mut callers = tokio::task::JoinSet::new();
        for _ in 0..100 {
            let (reads, count) = (Arc::clone(&reads), Arc::clone(&count));
            callers.spawn(async move {
                let read = || async {
                    sleep(Duration::from_millis(20)).await;
                    numbered(count.fetch_add(1, Ordering::SeqCst) + 1)
                };
                reads.read(read).await.unwrap().rows[0].pid
            });
        }
        let mut got = callers.join_all().await;
        got.sort_unstable();
        assert_eq!(count.load(Ordering::SeqCst), 2, "100 callers made this many reads");
        assert_eq!((got[0], got[1], got[99]), (1, 2, 2), "one caller read alone, the others share the next read");
    }

    /// An end takes a process for gone from the read after its last signal. A read that was already under way when
    /// it asked may not show what the signal did: the caller waits for a read of its own time.
    #[tokio::test]
    async fn a_caller_that_asks_during_a_read_does_not_get_that_read() {
        let reads = Reads::new();
        let (release, gate) = tokio::sync::oneshot::channel::<()>();
        let mut first = Box::pin(reads.read(|| async {
            gate.await.ok();
            numbered(1)
        }));
        waits(&mut first).await;
        let mut second = Box::pin(reads.read(|| async { numbered(2) }));
        waits(&mut second).await;
        release.send(()).unwrap();
        assert_eq!(first.await.unwrap().rows[0].pid, 1);
        assert_eq!(second.await.unwrap().rows[0].pid, 2, "it got the read that began before it asked");
    }

    /// An end may be dropped while it reads (the agent is dropped, a test's time runs out): the others go on.
    #[tokio::test]
    async fn a_caller_that_goes_away_while_it_reads_holds_up_nobody() {
        let reads = Reads::new();
        let mut first = Box::pin(reads.read(std::future::pending::<io::Result<Table>>));
        waits(&mut first).await;
        let mut second = Box::pin(reads.read(|| async { numbered(2) }));
        waits(&mut second).await;
        drop(first);
        let table = tokio::time::timeout(Duration::from_secs(5), second).await.expect("it still waits").unwrap();
        assert_eq!(table.rows[0].pid, 2);
    }

    /// A read that fails fails its own caller only: whoever waited behind it reads again, and gets neither the
    /// error nor the table of the read before.
    #[tokio::test]
    async fn a_failed_read_is_given_to_nobody_else() {
        let reads = Reads::new();
        let (release, gate) = tokio::sync::oneshot::channel::<()>();
        let mut before = Box::pin(reads.read(|| async {
            gate.await.ok();
            numbered(1)
        }));
        waits(&mut before).await;
        let mut failing = Box::pin(reads.read(|| async { Err(io::Error::other("made up")) }));
        waits(&mut failing).await;
        let mut behind = Box::pin(reads.read(|| async { numbered(3) }));
        waits(&mut behind).await;
        release.send(()).unwrap();
        assert_eq!(before.await.unwrap().rows[0].pid, 1);
        assert_eq!(failing.await.err().map(|error| error.to_string()), Some("made up".to_owned()));
        assert_eq!(behind.await.unwrap().rows[0].pid, 3);
    }

    /// What the agent's ends and lookups read is shared: many asking together make a few reads, not one each. Other
    /// tests read through the same static meanwhile, which can add a read or two.
    #[tokio::test]
    async fn ends_and_lookups_share_their_reads() {
        let mut callers = tokio::task::JoinSet::new();
        for _ in 0..50 {
            callers.spawn(table());
        }
        let tables = callers.join_all().await;
        let reads: std::collections::HashSet<*const Table> =
            tables.iter().map(|table| Arc::as_ptr(table.as_ref().unwrap())).collect();
        assert!(reads.len() <= 5, "50 callers made {} reads", reads.len());
    }

    /// A lookup shares its read with others. One process that could not be read for a moment must not fail them
    /// all: the lookup reads once more, and fails only if that read is not whole either.
    #[tokio::test]
    async fn a_lookup_reads_once_more_when_a_process_could_not_be_read() {
        let reads = std::sync::atomic::AtomicU32::new(0);
        let passing = || async {
            let first = reads.fetch_add(1, Ordering::SeqCst) == 0;
            Ok(made_up(vec![row(1, 0, 1), row(70, 1, 70)], if first { &[4_000_000_071] } else { &[] }))
        };
        let found = identify_reading(70, None, passing).await.unwrap();
        assert_eq!(found.map(|proc| proc.pid), Some(70));
        assert_eq!(reads.load(Ordering::SeqCst), 2);
        let lasting = || async { Ok(made_up(vec![row(1, 0, 1), row(70, 1, 70)], &[4_000_000_071])) };
        assert!(identify_reading(70, None, lasting).await.is_err());
    }

    /// At start and for every new task: a table with a process that cannot be read, or without process 1 (hidden
    /// by `hidepid`), is refused, and no process is identified in it.
    #[test]
    fn a_table_that_cannot_be_read_in_full_is_refused() {
        let rows = || vec![row(1, 0, 1), row(4_000_000_060, 1, 4_000_000_060)];
        assert!(whole(&made_up(rows(), &[])).is_ok());
        let unreadable = whole(&made_up(rows(), &[4_000_000_061])).unwrap_err().to_string();
        assert!(unreadable.contains("/proc/4000000061/stat"), "{unreadable}");
        let hidden = made_up(vec![row(4_000_000_060, 1, 4_000_000_060)], &[]);
        assert!(whole(&hidden).is_err(), "a table without process 1 was taken");
        let found = find(&made_up(rows(), &[4_000_000_061]), 4_000_000_060, None);
        assert!(found.is_err(), "a process was identified while another could not be read: {found:?}");
    }

    /// Nothing tracked, nothing to confirm: also with a process that cannot be read.
    #[tokio::test]
    async fn an_end_of_nothing_returns_at_once() {
        let read = || async { Ok(made_up(vec![row(1, 0, 1)], &[4_000_000_070])) };
        let ended = tokio::time::timeout(Duration::from_secs(1), end_reading(&[], Duration::from_millis(100), read));
        assert!(matches!(ended.await, Ok(Ok(()))), "an end of nothing did not return");
    }

    /// A record's pid that cannot be read may be somebody else's by now: it is not signalled, and the end is not
    /// confirmed while it cannot be read. Read again, it shows another process, and the end is confirmed.
    #[tokio::test]
    async fn a_pid_that_cannot_be_read_is_not_signalled() {
        let mut stranger = Command::new("sleep").arg("347").spawn().unwrap();
        let pid = stranger.id().unwrap();
        let mut stale = identify(pid, None).await.unwrap().unwrap();
        stale.started = format!("{}1", stale.started);
        stale.leads_group = false;
        let readable = std::sync::atomic::AtomicBool::new(false);
        let read = || async {
            let mut table = read_table().await?;
            if !readable.load(std::sync::atomic::Ordering::SeqCst) {
                table.rows.retain(|row| row.pid != pid);
                table.unreadable.push((pid, "made up".into()));
            }
            Ok(table)
        };
        let end = end_reading(std::slice::from_ref(&stale), Duration::from_millis(100), read);
        tokio::pin!(end);
        let confirmed = tokio::time::timeout(Duration::from_secs(2), &mut end).await.is_ok();
        let signalled = stranger.try_wait().unwrap();
        readable.store(true, std::sync::atomic::Ordering::SeqCst);
        let ended = tokio::time::timeout(Duration::from_secs(5), end).await;
        let signalled = signalled.or(stranger.try_wait().unwrap());
        drop(stranger.kill().await);
        assert_eq!(signalled, None, "signalled a pid it could not read");
        assert!(!confirmed, "confirmed while the pid could not be read");
        assert!(matches!(ended, Ok(Ok(()))), "not confirmed once the pid showed another process: {ended:?}");
    }

    /// A process of the task that cannot be read for a while is not taken for gone: once it can be read again, it
    /// is still ended. Here it ignores the soft signal and leads no group, so nothing else finds it again.
    #[tokio::test]
    async fn a_process_that_could_not_be_read_for_a_while_is_still_ended() {
        let (_child, pids) = tree("trap '' TERM; exec sleep 345", 1).await;
        let root = identify(pids[0], None).await.unwrap().unwrap();
        assert!(!root.leads_group, "the test needs a process that leads no group");
        let reads = std::sync::atomic::AtomicUsize::new(0);
        let read = || async {
            let mut table = read_table().await?;
            if reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2 {
                table.rows.retain(|row| row.pid != root.pid);
                table.unreadable.push((root.pid, "made up".into()));
            }
            Ok(table)
        };
        let ended = tokio::time::timeout(
            Duration::from_secs(10),
            end_reading(std::slice::from_ref(&root), Duration::from_millis(300), read),
        );
        ended.await.unwrap().unwrap();
        let left = alive(pids[0]);
        signal(Signal::KILL, [Target::Process(pids[0])]);
        assert!(!left, "confirmed gone while it lived");
    }

    /// An end that only a process that cannot be read keeps from being confirmed reads the table about once a
    /// second, not every 20 ms.
    #[tokio::test]
    async fn an_end_that_cannot_be_confirmed_reads_the_table_about_once_a_second() {
        let (_child, pids) = tree("exec sleep 346", 1).await;
        let root = identify(pids[0], None).await.unwrap().unwrap();
        let reads = std::sync::atomic::AtomicUsize::new(0);
        let read = || async {
            reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut table = read_table().await?;
            table.unreadable.push((4_000_000_080, "made up".into()));
            Ok(table)
        };
        let end = end_reading(std::slice::from_ref(&root), Duration::from_millis(100), read);
        let ended = tokio::time::timeout(Duration::from_secs(3), end).await;
        let reads = reads.load(std::sync::atomic::Ordering::SeqCst);
        let left = alive(pids[0]);
        signal(Signal::KILL, [Target::Process(pids[0])]);
        assert!(ended.is_err(), "confirmed while a process could not be read");
        assert!(!left, "the task's process was not ended");
        // The soft phase (100 ms at 20 ms), the search for what to stop, then one read a second.
        assert!(reads <= 15, "read the table {reads} times in 3 s");
    }

    /// A read that fails once the soft signal was sent (descriptors running short, say) is tried again in place: the
    /// soft signal is not sent again and the grace is not waited again. Driven as the agent drives an end: again from
    /// the start while it fails.
    #[tokio::test]
    async fn a_read_that_fails_after_the_soft_signal_restarts_neither_the_signal_nor_the_grace() {
        let directory = std::env::temp_dir().join(format!("ostro-agent-term-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let terms = directory.join("terms");
        drop(std::fs::remove_file(&terms));
        let script = format!("trap 'echo >> {}' TERM; while :; do sleep 0.05; done", terms.display());
        let (_child, pids) = tree(&script, 2).await;
        let root = identify(pids[0], None).await.unwrap().unwrap();
        let grace = Duration::from_secs(3);
        // The reads so far; when the first one after the soft signal began, which is the second; which one failed; and
        // the state of the task three reads later.
        let reads = AtomicU64::new(0);
        let (asked, failed, stopped) = (OnceLock::new(), OnceLock::new(), OnceLock::new());
        // When the last read was done, and the longest time from one read to the next.
        let (done, gap) = (Cell::new(Instant::now()), Cell::new(Duration::ZERO));
        let read = || async {
            gap.set(gap.get().max(done.get().elapsed()));
            let number = reads.fetch_add(1, Ordering::SeqCst) + 1;
            if number >= 2 {
                // So late in the grace that it is over when the read is tried again, a second later.
                let asked: &Instant = asked.get_or_init(Instant::now);
                if asked.elapsed() >= grace * 3 / 4 && failed.set(number).is_ok() {
                    done.set(Instant::now());
                    return Err(io::Error::other("made up: too many open files"));
                }
            }
            // The first read after the failure ends the wait, the second finds whom to stop, and the third comes after
            // they were stopped. In a grace that began again none is stopped yet. Counted in reads and not in time:
            // outside Linux a read starts a program, which on a busy machine takes seconds in all.
            if failed.get().is_some_and(|failed| number == failed + 3) {
                let state =
                    std::process::Command::new("ps").args(["-o", "stat=", "-p", &root.pid.to_string()]).output();
                stopped.set(String::from_utf8(state.unwrap().stdout).unwrap()).unwrap();
            }
            let table = read_table().await;
            done.set(Instant::now());
            table
        };
        let ended = tokio::time::timeout(Duration::from_secs(20), async {
            while end_reading(std::slice::from_ref(&root), grace, read).await.is_err() {}
        });
        ended.await.unwrap();
        let left: Vec<u32> = pids.iter().copied().filter(|pid| alive(*pid)).collect();
        signal(Signal::KILL, left.iter().copied().map(Target::Process));
        let terms = std::fs::read_to_string(&terms).unwrap_or_default().lines().count();
        std::fs::remove_dir_all(&directory).unwrap();
        assert!(left.is_empty(), "still alive: {left:?}");
        assert_eq!(terms, 1, "the soft signal was sent {terms} times");
        let stopped = stopped.get().expect("it ended before the third read after the failure");
        assert!(stopped.starts_with('T'), "the grace was waited again: the task is in state {stopped:?}");
        // Nor was it waited without reading. Between two reads there is at most the pause of a second after the
        // failed one.
        assert!(gap.get() < grace, "the grace was waited again, without a read: {:?}", gap.get());
    }

    /// Known gap: a task that does the usual daemon double fork (a child calls `setsid`, forks again, and exits)
    /// leaves a process in a session and group of its own whose parent the agent never saw. It is not found, so it
    /// outlives the end of its task. Closing this needs a cgroup per attempt; this test fails the day it is closed.
    #[tokio::test]
    async fn known_gap_a_daemon_of_a_task_outlives_the_end_of_the_task() {
        let directory = std::env::temp_dir().join(format!("ostro-agent-daemon-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let (pid_file, reaped) = (directory.join("daemon"), directory.join("reaped"));
        drop(std::fs::remove_file(&pid_file));
        drop(std::fs::remove_file(&reaped));
        // The root marks when it has reaped the middle process, then lives on (perl's own sleep, no child) until it
        // is ended.
        let script = format!(
            "exec perl -MPOSIX -e 'if (!fork) {{ POSIX::setsid(); if (!fork) {{ open(F, \">{}\"); print F $$; \
             close F; open(STDIN, \"</dev/null\"); open(STDOUT, \">/dev/null\"); open(STDERR, \">/dev/null\"); \
             exec qw(sleep 371) }} exit 0 }} wait; open(M, \">{}\"); close M; sleep 372'",
            pid_file.display(),
            reaped.display()
        );
        let (_child, pids) = tree(&script, 1).await;
        let deadline = Instant::now() + Duration::from_secs(10);
        let daemon = loop {
            let pid = std::fs::read_to_string(&pid_file).unwrap_or_default().trim().parse::<u32>();
            if let Ok(pid) = pid
                && reaped.exists()
            {
                break pid;
            }
            assert!(Instant::now() < deadline, "the daemon did not start");
            sleep(POLL).await;
        };
        if !alive(daemon) || descendants(pids[0]).await.contains(&daemon) {
            // Left alive, they would keep the test's output open.
            signal(Signal::KILL, [Target::Process(daemon), Target::Process(pids[0])]);
            panic!("the test needs a daemon apart from the task");
        }
        let root = identify(pids[0], None).await.unwrap().unwrap();
        ended_within(&[root], Duration::from_secs(1)).await;
        let survived = alive(daemon);
        signal(Signal::KILL, [Target::Process(daemon)]);
        std::fs::remove_dir_all(&directory).unwrap();
        assert!(survived, "the daemon was ended with its task: the gap is closed, so update the ADR and this test");
    }

    /// While the end cannot be confirmed, it says so once, then once a minute: not on every read, nor whenever the
    /// list of what cannot be read changes.
    #[test]
    fn that_an_end_cannot_be_confirmed_is_said_once_a_minute() {
        let mut said = None;
        assert!(!complete(&made_up(vec![], &[4_000_000_090]), &mut said));
        let first = said;
        assert!(first.is_some(), "not said");
        for pid in 4_000_000_091..4_000_000_191 {
            assert!(!complete(&made_up(vec![], &[pid]), &mut said));
        }
        assert_eq!(said, first, "said again within a minute");
        assert!(complete(&made_up(vec![], &[]), &mut said));
        assert_eq!(said, None);
    }

    #[cfg(target_os = "linux")]
    mod on_linux {
        use super::*;

        #[test]
        fn the_start_is_read_after_the_last_parenthesis() {
            let stat = "42 (a) b (c) d) S 7 9 9 0 -1 4194560 1 0 0 0 0 0 0 0 20 0 1 0 123456 8 9";
            assert_eq!(linux::parse(stat.as_bytes()), Some((true, 7, 9, 123_456)));
            assert_eq!(linux::parse(b"42 (no end"), None);
        }

        /// Recorded on Linux 7.0: a process whose first thread called `pthread_exit` while a second one sleeps (its
        /// stat reads `Z`, two threads), and a real zombie (`Z`, one thread). The first lives.
        #[test]
        fn a_process_whose_first_thread_has_ended_lives_while_another_runs() {
            let first_ended = "14 (probe) Z 7 1 1 0 -1 4227340 91 0 0 0 0 0 0 0 20 0 2 0 4190759 0 0 18446744073709551615 \
                0 0 0 0 0 0 0 0 0 0 0 0 17 11 0 0 0 0 0 0 0 0 0 0 0 0 0";
            let zombie = "26 (sleep) Z 24 1 1 0 -1 4227084 76 0 0 0 0 0 0 0 20 0 1 0 4190859 0 0 18446744073709551615 \
                0 0 0 0 0 0 0 6 0 1 0 0 17 7 0 0 0 0 0 0 0 0 0 0 0 0 0";
            assert_eq!(linux::parse(first_ended.as_bytes()), Some((true, 7, 1, 4_190_759)), "taken for gone");
            assert_eq!(linux::parse(zombie.as_bytes()), Some((false, 24, 1, 4_190_859)), "a zombie taken for alive");
        }

        /// Lines recorded on Linux 7.0 in a container: its own `/proc` with submounts, and a fresh `proc` mounted on
        /// top with each `hidepid` (the kernel writes the names, and nothing for 0 or off; the `0`/`off` lines are
        /// written by hand, as an older kernel may show them).
        #[test]
        fn proc_must_be_mounted_without_hidepid() {
            let below = "156 155 0:99 / /proc rw,nosuid,nodev,noexec,relatime - proc proc rw\n\
                174 156 0:99 /bus /proc/bus ro,nosuid,nodev,noexec,relatime - proc proc rw,hidepid=invisible\n\
                179 156 0:100 /null /proc/kcore rw,nosuid - tmpfs tmpfs rw,size=65536k,mode=755\n";
            let on_top = |options: &str| format!("{below}204 156 0:78 / /proc rw,relatime - proc proc {options}\n");
            for options in ["rw", "rw,hidepid=0", "rw,hidepid=off"] {
                assert!(linux::shows_all(&on_top(options)).is_ok(), "refused {options}");
            }
            for options in ["rw,hidepid=noaccess", "rw,hidepid=invisible", "rw,hidepid=ptraceable", "rw,hidepid=2"] {
                assert!(linux::shows_all(&on_top(options)).is_err(), "took {options}");
            }
            // What counts is the mount on top, wherever its line is; one elsewhere does not.
            let top_first = format!("204 156 0:78 / /proc rw,relatime - proc proc rw,hidepid=invisible\n{below}");
            assert!(linux::shows_all(&top_first).is_err(), "took a hidepid mount listed before the one below it");
            let hidden_below = format!(
                "{}204 156 0:78 / /proc rw,relatime - proc proc rw\n",
                below.replace(" rw\n", " rw,hidepid=invisible\n")
            );
            assert!(linux::shows_all(&hidden_below).is_ok(), "refused for a mount that is covered");
            let elsewhere = format!("{below}300 156 0:81 / /tmp/other\\040proc rw - proc proc rw,hidepid=invisible\n");
            assert!(linux::shows_all(&elsewhere).is_ok(), "refused for a proc mount elsewhere");
            assert!(
                linux::shows_all("179 156 0:100 /null /proc/kcore rw - tmpfs tmpfs rw\n").is_err(),
                "nothing at /proc"
            );
            assert!(linux::shows_all("204 156 0:78 / /proc rw - tmpfs tmpfs rw\n").is_err(), "not a proc mount");
        }

        /// The kernel's own count since boot, with the boot's id: not a date, so a step of the wall clock cannot move
        /// it.
        #[tokio::test]
        async fn a_process_is_known_by_the_boot_and_its_start_ticks() {
            let (_child, pids) = tree("exec sleep 308", 1).await;
            let proc = identify(pids[0], None).await.unwrap().unwrap();
            let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").unwrap();
            let stat = std::fs::read_to_string(format!("/proc/{}/stat", pids[0])).unwrap();
            let ticks = stat[stat.rfind(')').unwrap() + 1..].split_whitespace().nth(19).unwrap().to_owned();
            let again = identify(pids[0], None).await.unwrap();
            signal(Signal::KILL, pids.iter().copied().map(Target::Process));
            assert_eq!(proc.started, format!("{}/{ticks}", boot.trim()));
            assert_eq!(again, Some(proc), "the same process read twice differs");
        }

        /// After a reboot, a record names nothing that lives: neither the process with its pid nor that pid's group.
        #[tokio::test]
        async fn a_record_of_another_boot_signals_nothing() {
            // A group whose leader is gone, so no live process tells that the record is not its leader's.
            let shell = Command::new("sh")
                .args(["-c", "sleep 309 >/dev/null 2>&1 & echo $!"])
                .process_group(0)
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            let leader = shell.id().unwrap();
            let output = shell.wait_with_output().await.unwrap();
            let member: u32 = String::from_utf8(output.stdout).unwrap().trim().parse().unwrap();
            let earlier =
                Proc { pid: leader, started: "00000000-0000-0000-0000-000000000000/1".into(), leads_group: true };
            ended_within(&[earlier], Duration::from_secs(5)).await;
            let survived = alive(member);
            signal(Signal::KILL, [Target::Process(member)]);
            assert!(survived, "a record of another boot killed a live process");
        }

        /// The kernel cuts the name at 15 bytes, here inside a two-byte letter: such a process is still seen, and
        /// ended.
        #[tokio::test]
        async fn a_process_whose_name_is_not_utf8_is_found_and_ended() {
            let directory = std::env::temp_dir().join(format!("ostro-agent-name-{}", std::process::id()));
            std::fs::create_dir_all(&directory).unwrap();
            let program = directory.join("сон_сон_сон");
            // A link, not a copy: a copy still open for writing when another test forks cannot be run. The kernel
            // takes the name from the path that is run. The shell runs under any name, which the `sleep` of some
            // systems refuses, and waits for input that does not come while the test holds the other end.
            drop(std::fs::remove_file(&program));
            std::os::unix::fs::symlink("/bin/sh", &program).unwrap();
            let mut child =
                Command::new(&program).stdin(std::process::Stdio::piped()).process_group(0).spawn().unwrap();
            let pid = child.id().unwrap();
            let comm = format!("/proc/{pid}/comm");
            for _ in 0..500 {
                if std::fs::read(&comm).unwrap().starts_with("сон_сон_".as_bytes()) {
                    break;
                }
                sleep(POLL).await;
            }
            assert!(
                std::str::from_utf8(&std::fs::read(&comm).unwrap()).is_err(),
                "the test needs a name cut in a letter"
            );
            assert!(child.try_wait().unwrap().is_none(), "the test needs a process that runs");
            let found = identify(pid, None).await.unwrap();
            if let Some(found) = &found {
                ended_within(std::slice::from_ref(found), Duration::from_secs(5)).await;
            }
            let survived = alive(pid);
            drop(child.kill().await);
            std::fs::remove_dir_all(directory).unwrap();
            assert!(found.is_some(), "a process whose name is not UTF-8 is not seen");
            assert!(!survived, "a process whose name is not UTF-8 outlived its end");
        }
    }
}
