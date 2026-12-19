//! Ends a task's processes and everything they started, and says so only once none of them is left.
//!
//! What a task started is found by its parent links while they hold, and by the process groups that its processes
//! lead, which keep a child started through a shell even after its parent is gone. A child in a session of its own
//! is found only while the process that started it lives: the agent therefore ends a task before it lets the task's
//! process go. Everything found is stopped before it is killed, so that nothing can start another process unseen.
//! `ps` and `kill` do the work, as the agent has no other safe way to signal processes it did not start itself.

use std::collections::{HashMap, HashSet};
use std::io;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::process::Command;
use tokio::time::{Instant, sleep};

/// How often the process table is read while processes are dying.
const POLL: Duration = Duration::from_millis(20);

/// A process, told apart from a later one with the same pid by when it started.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proc {
    pub pid: u32,
    /// As `ps` gives it, to the second.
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

/// Every live process; a zombie has ended and only waits for its parent.
async fn table() -> io::Result<Vec<Row>> {
    let output = Command::new("ps").args(["-A", "-o", "pid=,ppid=,pgid=,stat=,lstart="]).output().await?;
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
    Ok(text.lines().filter_map(row).collect())
}

/// The live process with this pid.
pub async fn identify(pid: u32) -> io::Result<Option<Proc>> {
    let rows = table().await?;
    let found = rows.into_iter().find(|row| row.pid == pid);
    Ok(found.map(|row| Proc { pid, leads_group: row.pgid == pid, started: row.started }))
}

/// Those of `known` that still live, and every live process they or the groups in `groups` started. Adds the groups
/// that new members lead.
fn members(rows: &[Row], known: &[Proc], groups: &mut HashSet<u32>) -> Vec<Proc> {
    let me = std::process::id();
    let usable = |row: &&Row| row.pid > 1 && row.pid != me;
    let mut found: HashMap<u32, Proc> = rows
        .iter()
        .filter(usable)
        .filter(|row| known.iter().any(|proc| proc.pid == row.pid && proc.started == row.started))
        .map(|row| (row.pid, Proc { pid: row.pid, started: row.started.clone(), leads_group: row.pid == row.pgid }))
        .collect();
    groups.extend(found.values().filter(|proc| proc.leads_group).map(|proc| proc.pid));
    loop {
        let before = found.len();
        for row in rows.iter().filter(usable) {
            if !found.contains_key(&row.pid) && (found.contains_key(&row.ppid) || groups.contains(&row.pgid)) {
                let leads_group = row.pid == row.pgid;
                if leads_group {
                    groups.insert(row.pid);
                }
                found.insert(row.pid, Proc { pid: row.pid, started: row.started.clone(), leads_group });
            }
        }
        if found.len() == before {
            return found.into_values().collect();
        }
    }
}

/// Sends the signal to each; some may be gone by now, which is fine.
async fn signal(name: &str, targets: impl IntoIterator<Item = String>) {
    let targets: Vec<String> = targets.into_iter().collect();
    if targets.is_empty() {
        return;
    }
    let sent = Command::new("kill").args(["-s", name, "--"]).args(&targets).output().await;
    if let Err(error) = sent {
        tracing::warn!("cannot run kill: {error}");
    }
}

fn pids(procs: &[Proc]) -> impl Iterator<Item = String> + '_ {
    procs.iter().map(|proc| proc.pid.to_string())
}

/// Asks the processes to stop, kills what is left after `grace`, and returns once none of them, and nothing they
/// started, lives.
pub async fn end(roots: &[Proc], grace: Duration) -> io::Result<()> {
    let mut groups: HashSet<u32> = roots.iter().filter(|proc| proc.leads_group).map(|proc| proc.pid).collect();
    let mut known = members(&table().await?, roots, &mut groups);
    signal("TERM", pids(&known)).await;
    let soft_until = Instant::now() + grace;
    loop {
        if known.is_empty() {
            return Ok(());
        }
        if Instant::now() >= soft_until {
            break;
        }
        sleep(POLL).await;
        known = members(&table().await?, &known, &mut groups);
    }
    // Stopped, a process cannot start another one, so a few rounds find them all.
    let mut stopped: Vec<Proc> = Vec::new();
    loop {
        let all: Vec<Proc> = known.iter().chain(&stopped).cloned().collect();
        let found = members(&table().await?, &all, &mut groups);
        let unseen: Vec<Proc> = found.into_iter().filter(|proc| !stopped.contains(proc)).collect();
        if unseen.is_empty() {
            break;
        }
        signal("STOP", pids(&unseen)).await;
        stopped.extend(unseen);
    }
    loop {
        signal("KILL", groups.iter().map(|group| format!("-{group}")).chain(pids(&stopped))).await;
        stopped = members(&table().await?, &stopped, &mut groups);
        if stopped.is_empty() {
            return Ok(());
        }
        sleep(POLL).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Stdio;

    fn alive(pid: u32) -> bool {
        let state = std::process::Command::new("ps").args(["-o", "stat=", "-p", &pid.to_string()]).output().unwrap();
        let state = String::from_utf8(state.stdout).unwrap();
        !state.trim().is_empty() && !state.trim().starts_with('Z')
    }

    async fn descendants(pid: u32) -> Vec<u32> {
        let rows = table().await.unwrap();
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
        let root = identify(pids[0]).await.unwrap().unwrap();
        ended_within(&[root], Duration::from_secs(5)).await;
        let left: Vec<u32> = pids.into_iter().filter(|pid| alive(*pid)).collect();
        assert!(left.is_empty(), "still alive: {left:?}");
    }

    #[tokio::test]
    async fn what_ignores_the_soft_signal_is_killed_after_the_grace() {
        let (_child, pids) = tree("trap '' TERM; sleep 303 & wait", 2).await;
        let root = identify(pids[0]).await.unwrap().unwrap();
        let took = ended_within(&[root], Duration::from_millis(300)).await;
        assert!(pids.iter().all(|pid| !alive(*pid)), "survived the kill");
        assert!(took >= Duration::from_millis(300), "killed before the grace was over: {took:?}");
    }

    /// After a restart the task's process may be gone; a child through a shell stays in its group.
    #[tokio::test]
    async fn the_group_of_a_task_that_is_gone_is_still_ended() {
        let script = "perl -MPOSIX -e 'setpgid(0, 0); if (!fork) { exec qw(sleep 304) } sleep 1'; :";
        let (_child, pids) = tree(script, 3).await;
        let task = identify(pids[1]).await.unwrap().unwrap();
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
        let (_child, pids) = tree("sleep 305", 1).await;
        let mut stranger = identify(pids[0]).await.unwrap().unwrap();
        stranger.started = "Thu Jan  1 00:00:00 1970".into();
        ended_within(&[stranger], Duration::from_secs(5)).await;
        let survived = alive(pids[0]);
        signal("KILL", pids.iter().map(u32::to_string)).await;
        assert!(survived, "killed a process that is not the attempt's");
    }
}
