//! Three real server processes that keep run history, in a database of its own beside the journal's, while they are
//! killed and while that database is away. The agents are played by the test.
#![allow(clippy::unwrap_used, clippy::panic)]

mod cluster;

use std::collections::BTreeMap;
use std::time::Duration;

use ostro_core::fact::Fact;
use ostro_core::state::{State, Task};
use ostro_proto::v2::Token;
use serde_json::json;
use tokio::time::{Instant, sleep};

use crate::cluster::{
    Cluster, Forwarder, HistoryDatabase, LIMIT, Load, TASKS, TestAgent, ends, flow, put_flow, set_limit, settle,
    trigger,
};

fn work(_: &Token) -> Duration {
    Duration::from_millis(150)
}

/// The kit's flow, and two agents for it.
async fn agents(cluster: &Cluster) -> Vec<TestAgent> {
    let addresses = cluster.addresses();
    set_limit(&addresses, "shared", LIMIT).await;
    put_flow(&addresses, flow("f", &TASKS, Some("shared"))).await;
    (0..2).map(|n| TestAgent::start(&format!("agent{n}"), 10, addresses.clone(), work, cluster.db.clone())).collect()
}

/// Every run of the journal, which have all ended, is in history as the servers' state had it just before its end.
async fn assert_as_folded(history: &HistoryDatabase, journal: &[(i64, Fact)]) {
    let word = |value: serde_json::Value| value.as_str().unwrap().to_owned();
    let (mut state, mut runs, mut tasks, mut assigned) = (State::default(), vec![], vec![], 0);
    for (_, fact) in journal {
        if let Fact::RunFinished { run, end, .. } = fact {
            let row = state.run(*run).unwrap();
            let done = row.tasks.iter().filter(|task| task.state.is_final()).count() as i64;
            assert_eq!(done, row.tasks.len() as i64, "every task of these runs ends");
            runs.push((*run, word(json!(end)), done, done));
            let failures = |task: &Task| (i64::from(task.user_failures), i64::from(task.infra_failures));
            tasks.extend((0..).zip(&row.tasks).map(|(position, task)| {
                let (user, infra) = failures(task);
                (*run, position, word(json!(task.state)), i64::from(task.attempts), user, infra)
            }));
        }
        assigned += i64::from(matches!(fact, Fact::TaskAssigned { .. }));
        state.fold(fact).unwrap();
    }
    runs.sort_unstable();
    tasks.sort_unstable();
    let sql = "select run, state, tasks, tasks_done from history.run order by run";
    let held: Vec<(i64, String, i64, i64)> = sqlx::query_as(sql).fetch_all(&history.db).await.unwrap();
    assert_eq!(held, runs);
    let sql = "select run, position, state, attempts, user_failures, infra_failures from history.task order by 1, 2";
    let held: Vec<(i64, i32, String, i64, i64, i64)> = sqlx::query_as(sql).fetch_all(&history.db).await.unwrap();
    assert_eq!(held, tasks);
    let sql = "select count(*), count(ended_at_ms), count(outcome) from history.attempt";
    let held: (i64, i64, i64) = sqlx::query_as(sql).fetch_one(&history.db).await.unwrap();
    assert_eq!(held, (assigned, assigned, assigned));
}

/// How often each server has said that it took to writing history.
fn took_over(cluster: &Cluster) -> [usize; 3] {
    [0, 1, 2].map(|server| cluster.log(server).matches("this server writes history").count())
}

/// The next server to say so after `before`.
async fn writer(cluster: &Cluster, before: [usize; 3]) -> usize {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let now = took_over(cluster);
        if let Some(server) = (0..3).find(|&server| now[server] > before[server]) {
            return server;
        }
        assert!(Instant::now() < deadline, "nobody writes history, see {}", cluster.directory.display());
        sleep(Duration::from_millis(20)).await;
    }
}

/// The server that writes history is killed, and stays away until another one writes it.
#[tokio::test(flavor = "multi_thread")]
async fn history_goes_on_when_the_server_that_projects_is_killed() {
    let Some(history) = HistoryDatabase::make("projector_kills").await else { return };
    let env = [("OSTRO_HISTORY_URL", history.url.as_str())];
    let Some(mut cluster) = Cluster::start("projector_kills", &env).await else { return };
    let addresses = cluster.addresses();
    let agents = agents(&cluster).await;
    let load = Load::start(&addresses, Duration::from_millis(50));
    let (mut writes, mut first) = (writer(&cluster, [0; 3]).await, None);
    for kill in 0..3 {
        history.reaches(cluster.last_seq().await).await;
        // Somewhere inside a batch, at a different moment each time.
        sleep(Duration::from_millis(500 + kill * 137)).await;
        let before = took_over(&cluster);
        first.get_or_insert(Instant::now());
        cluster.servers[writes].kill();
        let next = writer(&cluster, before).await;
        load.burst(&addresses, &format!("burst{kill}")).await;
        history.reaches(cluster.last_seq().await).await;
        cluster.servers[writes] = cluster.server(writes);
        writes = next;
    }
    let runs = load.stop().await;
    // The steady load ran beside the 24 runs of the bursts.
    assert!(runs.len() > 24, "{} runs", runs.len());
    settle(&cluster, &runs, &agents, first.unwrap()).await;

    // Nothing is under way any more, so the journal stays as it is.
    let (journal, last) = (cluster.journal().await, cluster.last_seq().await);
    history.reaches(last).await;
    assert_eq!(history.seq().await, last);
    assert_eq!(ends(&journal).len(), runs.len());
    assert_as_folded(&history, &journal).await;
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// How often each server said each thing about history that is not good news, without the time it was said.
fn complaints(cluster: &Cluster) -> [BTreeMap<String, usize>; 3] {
    [0, 1, 2].map(|server| {
        let mut said = BTreeMap::new();
        for line in cluster.log(server).lines().filter(|line| line.contains("cannot write history")) {
            *said.entry(line[line.find("cannot").unwrap()..].to_owned()).or_default() += 1;
        }
        said
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_history_database_that_is_away_stops_nothing() {
    let Some(history) = HistoryDatabase::make("away").await else { return };
    // `postgres://WHO@HOST:PORT/NAME`: the same through a port of the test's own, which leads nowhere at first.
    let (who, place) = history.url.split_once('@').unwrap();
    let (host, name) = place.split_once('/').unwrap();
    let postgres: u16 = host.rsplit_once(':').map_or(5432, |(_, port)| port.parse().unwrap());
    let nowhere = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let forwarder = Forwarder::start(nowhere).await;
    let url = format!("{who}@127.0.0.1:{}/{name}", forwarder.port);
    let Some(cluster) = Cluster::start("away", &[("OSTRO_HISTORY_URL", &url)]).await else { return };
    let _agents = agents(&cluster).await;
    let ended = async |key: &str| {
        let run = trigger(&cluster.addresses(), "f", key).await.run;
        let deadline = Instant::now() + Duration::from_secs(30);
        while !ends(&cluster.journal().await).contains_key(&run) {
            assert!(Instant::now() < deadline, "{key} does not end, see {}", cluster.directory.display());
            sleep(Duration::from_millis(50)).await;
        }
        run
    };

    let first = ended("first").await;
    // Every server has tried for the third time by then: they try 5 s after each failure.
    sleep(Duration::from_secs(12)).await;
    for said in complaints(&cluster) {
        assert!(!said.is_empty() && said.values().all(|&times| times == 1), "not each once: {said:?}");
    }
    assert_eq!(history.seq().await, 0);

    forwarder.repoint(postgres);
    history.reaches(cluster.last_seq().await).await;
    assert_eq!(history.ends().await.into_keys().collect::<Vec<_>>(), [first]);

    // Every server has asked again by then, and found history there.
    sleep(Duration::from_secs(7)).await;
    let count = || complaints(&cluster).map(|said| said.values().sum::<usize>());
    let heard = count();
    forwarder.repoint(nowhere);
    let second = ended("second").await;
    let end = cluster.last_seq().await;
    // Another outage, so every server is heard again, in the words of the first one or not.
    let deadline = Instant::now() + Duration::from_secs(30);
    while count().iter().zip(heard).any(|(&now, before)| now == before) {
        assert!(Instant::now() < deadline, "not all say that history is away again: {heard:?}, {:?}", count());
        sleep(Duration::from_millis(100)).await;
    }
    assert!(history.seq().await < end);

    forwarder.repoint(postgres);
    history.reaches(end).await;
    let kept = history.ends().await;
    assert!(kept.len() == 2 && kept.contains_key(&second), "{kept:?}");
    assert_eq!(kept, ends(&cluster.journal().await));
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_address_of_history_that_cannot_be_read_stops_the_start() {
    // The second has no `//`: read as it stands, it names no host, and the server would go to one on its own machine.
    for (name, url) in [
        ("history_port", "postgres://someone:secret@localhost:port/history"),
        ("history_slashes", "postgres:secret@localhost/history"),
    ] {
        let Some(mut cluster) = Cluster::start(name, &[("OSTRO_HISTORY_URL", url)]).await else { return };
        for server in 0..3 {
            let status = cluster.servers[server].wait(Duration::from_secs(30));
            assert!(status.is_some_and(|status| !status.success()), "{status:?}");
            let log = cluster.log(server);
            assert!(log.contains("OSTRO_HISTORY_URL") && !log.contains("secret"), "{log}");
        }
        std::fs::remove_dir_all(&cluster.directory).unwrap();
    }
}
