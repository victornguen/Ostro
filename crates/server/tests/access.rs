//! Who may do what, asked of real servers: what each call needs, roles and grants that change while they run, and who
//! has the last word.
#![allow(clippy::unwrap_used, clippy::panic, clippy::disallowed_types)] // starts the binaries, as the test kit does

mod cluster;

use std::sync::{Arc, Mutex};

use ostro_core::fact::{Fact, RunEnd};
use ostro_proto::console;
use ostro_proto::prost::Message as _;
use ostro_proto::v2::{self as proto, FromAgent, from_agent, to_agent};
use serde_json::{Value as Json, json};
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant, sleep, timeout};
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::client::Grpc;
use tonic::transport::Endpoint;
use tonic::{Code, Status};
use tonic_prost::ProstCodec;

use crate::cluster::{
    Cluster, Forwarder, SERVER_NAME, Service, Tokens, app, browser, client, command, done, ends, flow, from,
    not_started, random, refused, web,
};

/// What a change of roles may take to reach every server.
const SOON: Duration = Duration::from_secs(3);

/// The path of every call that the two services declare.
fn calls() -> Vec<String> {
    let files = prost_types::FileDescriptorSet::decode(ostro_proto::DESCRIPTORS).unwrap().file;
    let services = files.iter().flat_map(|file| file.service.iter().map(|service| (file.package(), service)));
    let calls = services.flat_map(|(package, service)| {
        service.method.iter().map(move |method| format!("/{package}.{}/{}", service.name(), method.name()))
    });
    calls.collect()
}

/// What a caller needs no permission for.
const FREE: [&str; 3] = ["v2.Control/Leader", "v2.Control/GetMyAccess", "console.v1.Console/WhoAmI"];

/// Makes the call of this path at a server, with these messages, which are all empty: no call changes anything for one.
async fn call(
    cluster: &Cluster,
    server: usize,
    path: &str,
    token: &str,
    messages: impl Stream<Item = ()> + Send + 'static,
) -> Result<(), Status> {
    let (codec, request) = (ProstCodec::<(), ()>::default(), from(token, messages));
    let named = path.parse().unwrap();
    let answer = async {
        if path.starts_with("/ostro.console.v1.Console/") {
            let console = &cluster.consoles()[server];
            let mut grpc = Grpc::with_origin(web(console, true), console.parse().unwrap());
            grpc.ready().await.map_err(|error| Status::unavailable(error.to_string()))?;
            grpc.client_streaming(request, named, codec).await.map(drop)
        } else {
            let address = cluster.addresses()[server].clone();
            let mut grpc = Grpc::new(Endpoint::from_shared(address).unwrap().connect_lazy());
            grpc.ready().await.map_err(|error| Status::unavailable(error.to_string()))?;
            grpc.client_streaming(request, named, codec).await.map(drop)
        }
    };
    timeout(Duration::from_secs(10), answer).await.unwrap_or_else(|_| panic!("{path} is not answered"))
}

async fn empty_call(cluster: &Cluster, server: usize, path: &str, token: &str) -> Result<(), Status> {
    call(cluster, server, path, token, tokio_stream::once(())).await
}

/// Waits until this server's console passes calls on to a leader: a server can be up well after the one that leads.
/// Nobody is asked about `root`.
async fn passes_on(cluster: &Cluster, server: usize, root: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while let Err(early) = empty_call(cluster, server, "/ostro.console.v1.Console/Trigger", root).await {
        // `Unknown` is a connection that nobody takes yet.
        if ![Code::Unavailable, Code::Unknown].contains(&early.code()) {
            return;
        }
        assert!(Instant::now() < deadline, "{early}: {}", logs(cluster));
        sleep(Duration::from_millis(50)).await;
    }
}

/// Whether the call got past the question who may make it. Whatever a handler says to an empty message is fine.
fn allowed(answer: &Result<(), Status>) -> bool {
    match answer {
        Ok(()) => true,
        Err(status) => {
            // The second would be a call that is declared and mapped, and not there.
            let other = [Code::Unauthenticated, Code::Unimplemented].contains(&status.code());
            assert!(!other, "{status}");
            status.code() != Code::PermissionDenied
        }
    }
}

/// Repeats a request until it is answered so, which has to be soon. How long it took.
async fn soon(what: &str, answered: impl AsyncFn() -> bool) -> Duration {
    let start = Instant::now();
    while !answered().await {
        assert!(start.elapsed() < SOON, "{what}: not within {SOON:?}");
        sleep(Duration::from_millis(20)).await;
    }
    assert!(start.elapsed() < SOON, "{what}: {:?}", start.elapsed());
    start.elapsed()
}

/// What needs `read` and every server answers: a run, which there is not.
async fn read(cluster: &Cluster, server: usize, token: &str) -> Result<(), Status> {
    let request = from(token, proto::GetRunRequest { run: 0 });
    match client(&cluster.addresses()[server]).get_run(request).await {
        Err(status) if status.code() == Code::NotFound => Ok(()),
        answer => answer.map(drop),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_without_a_role_is_refused_every_call_before_its_body_is_read() {
    let app = app("nobody");
    let tokens = Tokens::with("nobody", &[("root", &[]), ("nobody", &["data-eng"])]);
    let more = [("OSTRO_ADMINS", "user:token:root"), ("OSTRO_CONSOLE_DIR", app.to_str().unwrap())];
    let Some(cluster) = tokens.cluster("nobody", &more).await else { return };
    done(&cluster, tokens.of("root"), &["set-limit", "waits for a leader", "1"]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    passes_on(&cluster, (leader + 1) % 3, tokens.of("root")).await;
    let nobody = tokens.of("nobody");
    for server in [leader, (leader + 1) % 3] {
        for path in calls() {
            if FREE.contains(&path.trim_start_matches("/ostro.")) {
                empty_call(&cluster, server, &path, nobody).await.unwrap();
                continue;
            }
            // A body that never comes: a server that read it would not answer.
            let answer = call(&cluster, server, &path, nobody, tokio_stream::pending()).await;
            let status = refused(answer, Code::PermissionDenied);
            assert!(status.message().contains("\"nobody\""), "{path}: {status}");
            assert!(!status.message().contains("data-eng"), "{path}: {status}");
        }
    }
    let refusals = |server| {
        let log = cluster.log(server);
        let refusals = log.lines().filter(|line| line.contains("refused a call") && line.contains("WARN"));
        assert!(refusals.clone().all(|line| line.contains("caller=\"nobody\"") && line.contains("proven=\"token\"")));
        assert!(refusals.clone().all(|line| !line.contains("data-eng")), "{log}");
        assert!(refusals.clone().any(|line| line.contains("Console/GetSource") && line.contains("read-data")), "{log}");
        refusals.count()
    };
    assert_eq!([leader, (leader + 1) % 3].map(refusals), [calls().len() - FREE.len(); 2]);
    // A call that no server has is not passed to anything either.
    let unknown = empty_call(&cluster, leader, "/ostro.v2.Control/DropEverything", nobody).await;
    refused(unknown, Code::Unimplemented);
    tokens.unsaid(&cluster);
    std::fs::remove_dir_all(&app).unwrap();
}

/// What each permission is for, written down a second time.
const PERMITTED: [(&str, &[&str]); 6] = [
    (
        "read",
        &[
            "v2.Control/GetAgents",
            "v2.Control/GetRun",
            "console.v1.Console/GetOverview",
            "console.v1.Console/GetFlow",
            "console.v1.Console/GetRun",
            "console.v1.Console/ListEndedRuns",
            "console.v1.Console/GetPastRun",
            "console.v1.Console/GetRecentRuns",
        ],
    ),
    ("read-data", &["console.v1.Console/GetTaskData", "console.v1.Console/GetSource", "console.v1.Console/GetTaskLog"]),
    ("run", &["v2.Control/Trigger", "v2.Control/Cancel", "console.v1.Console/Trigger", "console.v1.Console/Cancel"]),
    (
        "operate",
        &["v2.Control/SetPaused", "console.v1.Console/SetPaused", "v2.Control/SetLimit", "v2.Control/AgentGone"],
    ),
    ("publish", &["v2.Control/PutFlow", "v2.Control/Deactivate"]),
    (
        "admin",
        &[
            "v2.Control/GetState",
            "v2.Control/EnableFeature",
            "v2.Control/PutRole",
            "v2.Control/DeleteRole",
            "v2.Control/Grant",
            "v2.Control/Revoke",
            "v2.Control/GetAccess",
            "v2.Control/GetAudit",
            "v2.Control/Cleanup",
        ],
    ),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_role_of_one_permission_allows_its_calls_and_no_others() {
    let app = app("each");
    let callers: [(_, &[_]); 7] = [
        ("root", &[]),
        ("read", &["can-read"]),
        ("read-data", &["can-read-data"]),
        ("run", &["can-run"]),
        ("operate", &["can-operate"]),
        ("publish", &["can-publish"]),
        ("admin", &["can-admin"]),
    ];
    let tokens = Tokens::with("each", &callers);
    let more = [("OSTRO_ADMINS", "user:token:root"), ("OSTRO_CONSOLE_DIR", app.to_str().unwrap())];
    let Some(cluster) = tokens.cluster("each", &more).await else { return };
    for (permission, _) in PERMITTED {
        let role = format!("only-{permission}");
        done(&cluster, tokens.of("root"), &["put-role", &role, permission]).await;
        done(&cluster, tokens.of("root"), &["grant", &format!("group:can-{permission}"), &role]).await;
    }
    let (leader, _) = cluster.lease().await.unwrap();
    let calls = calls();
    let listed: usize = PERMITTED.iter().map(|(_, calls)| calls.len()).sum();
    assert_eq!(listed + FREE.len() + 1, calls.len(), "a call is not listed here, or no longer there");
    for (permission, permitted) in PERMITTED {
        for path in &calls {
            let answer = empty_call(&cluster, leader, path, tokens.of(permission)).await;
            let name = path.trim_start_matches("/ostro.");
            let expected = permitted.contains(&name) || FREE.contains(&name);
            assert_eq!(allowed(&answer), expected, "{path} with {permission}: {answer:?}");
        }
    }
    std::fs::remove_dir_all(&app).unwrap();
}

/// The whole state has what tasks returned and what runs were given, which `read` is not for.
#[tokio::test(flavor = "multi_thread")]
async fn a_viewer_is_refused_the_whole_state() {
    let callers: [(_, &[_]); 3] = [("root", &[]), ("alice", &["data-eng"]), ("bob", &["ops"])];
    let tokens = Tokens::with("state", &callers);
    let Some(cluster) = tokens.cluster("state", &[("OSTRO_ADMINS", "user:token:root")]).await else { return };
    done(&cluster, tokens.of("root"), &["grant", "group:data-eng", "viewer"]).await;
    done(&cluster, tokens.of("root"), &["grant", "group:ops", "operator"]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let whole = async |name| {
        let request = from(tokens.of(name), proto::GetStateRequest {});
        client(&cluster.addresses()[leader]).get_state(request).await
    };
    for name in ["alice", "bob"] {
        read(&cluster, leader, tokens.of(name)).await.unwrap();
        let status = refused(whole(name).await, Code::PermissionDenied);
        assert!(status.message().contains("`admin`"), "{status}");
    }
    whole("root").await.unwrap();
}

/// A sign-in service that knows these tokens, and the settings that name it.
async fn webhook(people: &[(&str, &str, &[&str])]) -> (Service, String) {
    let people: Vec<(String, Json)> = people
        .iter()
        .map(|(token, name, groups)| {
            let who = json!({"authenticated": true, "name": name, "groups": groups, "expires_s": 60});
            ((*token).to_owned(), who)
        })
        .collect();
    let service = Service::start(move |_, body| {
        let token = serde_json::from_str::<Json>(body).unwrap()["token"].as_str().unwrap().to_owned();
        let known = people.iter().find(|(known, _)| *known == token).map(|(_, who)| who.clone());
        (200, known.unwrap_or(json!({"authenticated": false})))
    })
    .await;
    let url = format!("{}/whose", service.address);
    (service, url)
}

#[tokio::test(flavor = "multi_thread")]
async fn an_administrator_of_the_settings_is_known_by_the_name_with_its_proof_or_by_a_group() {
    let [namesake, member] = [(); 2].map(|()| random());
    let (_service, url) =
        webhook(&[(&namesake, "root", &["system:agents"]), (&member, "alice", &["platform-admins", "system:agents"])])
            .await;
    let tokens =
        Tokens::with("admins", &[("root", &[]), ("alice", &["platform-admins"]), ("bob", &["Platform-admins"])]);
    let more = [
        ("OSTRO_ADMINS", "user:token:root, group:platform-admins"),
        ("OSTRO_AUTH", "webhook"),
        ("OSTRO_AUTH_WEBHOOK", &*url),
        ("OSTRO_AUTH_WEBHOOK_INSECURE_HTTP", "yes"),
    ];
    let Some(cluster) = tokens.cluster("admins", &more).await else { return };
    done(&cluster, tokens.of("root"), &["set-limit", "by root", "1"]).await;
    done(&cluster, tokens.of("alice"), &["set-limit", "by a group", "1"]).await;
    done(&cluster, &member, &["set-limit", "by a group from outside", "1"]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    for token in [&namesake, tokens.of("bob")] {
        let (succeeded, said) = command(&cluster, &[("OSTRO_TOKEN", token)], &["set-limit", "refused", "1"]);
        assert!(!succeeded && said.contains("needs the permission `operate`"), "{said}");
        refused(read(&cluster, leader, token).await, Code::PermissionDenied);
    }
    // Neither the group's name from outside nor the role `admin` makes a worker, nor a server.
    for token in [&namesake, &member, tokens.of("root"), tokens.of("alice"), tokens.of(SERVER_NAME)] {
        let status = refused(attached(&cluster, leader, token).await, Code::PermissionDenied);
        assert!(status.message().contains("system:agents"), "{status}");
    }
    let mut speaks = from(tokens.of("root"), proto::SetLimitRequest { name: "for another".into(), capacity: 1 });
    let person = r#"{"name": "root", "groups": [], "proven": "token"}"#;
    speaks.metadata_mut().insert("x-ostro-for", person.parse().unwrap());
    let status = refused(client(&cluster.addresses()[leader]).set_limit(speaks).await, Code::PermissionDenied);
    assert!(status.message().contains("system:servers"), "{status}");
    let named = |(_, fact): &(i64, Fact)| match fact {
        Fact::LimitSet { name, .. } => Some(name.clone()),
        _ => None,
    };
    let limits: Vec<_> = cluster.journal().await.iter().filter_map(named).collect();
    assert_eq!(limits, ["by root", "by a group", "by a group from outside"]);
    // How many there are, and not who.
    let log = cluster.log(leader);
    assert!(log.contains("admins=2") && !log.contains("platform-admins"), "{log}");
    tokens.unsaid(&cluster);
}

type Link = (mpsc::Sender<FromAgent>, tonic::Streaming<proto::ToAgent>);

/// Attaches as an agent does, with this token.
async fn attach(cluster: &Cluster, server: usize, token: &str) -> Result<Link, Status> {
    let (to_core, messages) = mpsc::channel(10);
    let up = proto::Up { agent: "a".into(), pool: "p".into(), capacity: 1, ..Default::default() };
    to_core.send(FromAgent { message: Some(from_agent::Message::Up(up)) }).await.unwrap();
    let request = from(token, ReceiverStream::new(messages));
    let from_core = client(&cluster.addresses()[server]).attach(request).await?.into_inner();
    Ok((to_core, from_core))
}

async fn attached(cluster: &Cluster, server: usize, token: &str) -> Result<(), Status> {
    attach(cluster, server, token).await.map(drop)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_attaches_with_a_token_of_its_group_and_not_without_the_group() {
    let mut tokens = Tokens::with("workers", &[("root", &[])]);
    let Some(cluster) = tokens.cluster("workers", &[("OSTRO_ADMINS", "user:token:root")]).await else { return };
    let file = cluster.directory.join("f.json");
    std::fs::write(&file, flow("f", &[("a", &[])], None)).unwrap();
    done(&cluster, tokens.of("root"), &["put-flow", file.to_str().unwrap()]).await;
    let (leader, _) = cluster.lease().await.unwrap();

    // No role makes up for the group, which the file gives and takes.
    done(&cluster, tokens.of("root"), &["grant", "user:token:agents", "admin"]).await;
    let system = tokens.groups.insert("agents", vec!["data-eng"]).unwrap();
    tokens.write(|_| true);
    sleep(Duration::from_secs(2)).await; // the file is read every second
    refused(attached(&cluster, leader, tokens.of("agents")).await, Code::PermissionDenied);
    tokens.groups.insert("agents", system);
    tokens.write(|_| true);
    sleep(Duration::from_secs(2)).await;

    let (to_core, mut from_core) = attach(&cluster, leader, tokens.of("agents")).await.unwrap();
    let run = done(&cluster, tokens.of("root"), &["trigger", "f", "k"]).await;
    let run: i64 = run.split('\t').next().unwrap().parse().unwrap();
    let say = async |message| to_core.send(FromAgent { message: Some(message) }).await.unwrap();
    let worked = async {
        loop {
            match from_core.message().await.unwrap().unwrap().message.unwrap() {
                to_agent::Message::Assign(assign) => say(from_agent::Message::Accepted(assign.token.unwrap())).await,
                to_agent::Message::Start(token) => {
                    let outcome = Some(proto::result::Outcome::Success(proto::Success::default()));
                    say(from_agent::Message::Result(proto::Result { token: Some(token), outcome })).await;
                }
                to_agent::Message::Settled(_) => return,
                _ => {}
            }
        }
    };
    timeout(Duration::from_secs(20), worked).await.unwrap();
    assert_eq!(ends(&cluster.journal().await).get(&run), Some(&RunEnd::Succeeded));
    tokens.unsaid(&cluster);
}

/// From now on the counter stays where it is, whatever is changed: the servers that only look at it learn of nothing.
/// The leader reads what it has changed itself.
async fn hold_the_counter(cluster: &Cluster) {
    let sql = "create function held() returns trigger language plpgsql as $$ begin return old; end $$;
               create trigger held before update on access_version for each row execute function held()";
    sqlx::raw_sql(sql).execute(&cluster.db).await.unwrap();
}

/// The lines of this server's log that refuse `caller` this call.
fn refusals(cluster: &Cluster, server: usize, caller: &str, call: &str) -> usize {
    let log = cluster.log(server);
    let of = [format!("caller={caller:?}"), format!("/{call}\"")];
    log.lines().filter(|line| line.contains("refused a call") && of.iter().all(|what| line.contains(what))).count()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_change_of_grants_reaches_a_standby_soon_and_the_leader_has_the_last_word() {
    let app = app("reaches");
    let tokens = Tokens::with("reaches", &[("root", &[]), ("alice", &[]), ("bob", &["data-eng"])]);
    let more = [("OSTRO_ADMINS", "user:token:root"), ("OSTRO_CONSOLE_DIR", app.to_str().unwrap())];
    let Some(cluster) = tokens.cluster("reaches", &more).await else { return };
    let [root, alice, bob] = ["root", "alice", "bob"].map(|name| tokens.of(name));
    let file = cluster.directory.join("f.json");
    std::fs::write(&file, flow("f", &[("a", &[])], None)).unwrap();
    done(&cluster, root, &["put-flow", file.to_str().unwrap()]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let standby = (leader + 1) % 3;
    passes_on(&cluster, standby, root).await;
    let mut at_leader = client(&cluster.addresses()[leader]);
    let mut at_standby = client(&cluster.addresses()[standby]);
    let (group, name) = ("group:data-eng", "user:token:alice");
    let grant = |subject: &str, role: &str| proto::GrantRequest { subject: subject.into(), role: role.into() };
    let revoke = |subject: &str, role: &str| proto::RevokeRequest { subject: subject.into(), role: role.into() };

    refused(read(&cluster, standby, bob).await, Code::PermissionDenied);
    at_leader.grant(from(root, grant(group, "operator"))).await.unwrap();
    read(&cluster, leader, bob).await.unwrap(); // there at once
    let granted = soon("granted", async || read(&cluster, standby, bob).await.is_ok()).await;
    at_leader.revoke(from(root, revoke(group, "operator"))).await.unwrap();
    refused(read(&cluster, leader, bob).await, Code::PermissionDenied);
    let revoked = soon("revoked", async || read(&cluster, standby, bob).await.is_err()).await;
    println!("a grant reached the standby after {granted:?}, a revoke after {revoked:?}");

    // A standby refuses by itself whoever it knows to have no right, and sends an administrator to the leader.
    refused(at_standby.grant(from(bob, grant(name, "admin"))).await, Code::PermissionDenied);
    assert_eq!([standby, leader].map(|server| refusals(&cluster, server, "bob", "Grant")), [1, 0]);
    let sent = at_standby.grant(from(root, grant(name, "admin"))).await.unwrap_err();
    let named = sent.metadata().get(ostro_proto::LEADER).and_then(|leader| leader.to_str().ok());
    assert!(ostro_proto::is_standby(&sent) && named == Some(&cluster.addresses()[leader]), "{sent:?}");

    // What a standby's console passes on, it passes on in the caller's name.
    for subject in [group, name] {
        done(&cluster, root, &["grant", subject, "admin"]).await;
    }
    let mut console = browser(&cluster.consoles()[standby], false);
    let trigger = |key: &str| console::TriggerRequest { flow: "f".into(), key: key.into(), ..Default::default() };
    for (token, key) in [(alice, "alice's"), (bob, "bob's")] {
        soon("granted again", async || read(&cluster, standby, token).await.is_ok()).await;
        console.trigger(from(token, trigger(key))).await.unwrap();
    }

    // One that has not heard of the revoke lets both of them pass, and the leader does not.
    hold_the_counter(&cluster).await;
    for subject in [group, name] {
        done(&cluster, root, &["revoke", subject, "admin"]).await;
    }
    sleep(SOON).await;
    for (who, token) in [("alice", alice), ("bob", bob)] {
        read(&cluster, standby, token).await.unwrap();
        let status = refused(console.trigger(from(token, trigger("late"))).await, Code::PermissionDenied);
        assert!(status.message().contains(&format!("{who:?}")) && status.message().contains("`run`"), "{status}");
        assert_eq!([standby, leader].map(|server| refusals(&cluster, server, who, "Trigger")), [0, 1]);
        let sent = at_standby.grant(from(token, grant(name, "admin"))).await.unwrap_err();
        assert!(ostro_proto::is_standby(&sent), "{sent}");
        refused(at_leader.grant(from(token, grant(name, "admin"))).await, Code::PermissionDenied);
    }
    let runs = |(_, fact): &(i64, Fact)| match fact {
        Fact::RunCreated { key, .. } => Some(key.clone()),
        _ => None,
    };
    assert_eq!(cluster.journal().await.iter().filter_map(runs).collect::<Vec<_>>(), ["alice's", "bob's"]);
    tokens.unsaid(&cluster);
    std::fs::remove_dir_all(&app).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn servers_that_ask_nobody_check_nothing() {
    let app = app("open");
    let Some(cluster) = Cluster::start("open", &[("OSTRO_CONSOLE_DIR", app.to_str().unwrap())]).await else { return };
    let deadline = Instant::now() + Duration::from_secs(60);
    while !command(&cluster, &[], &["set-limit", "by anybody", "1"]).0 {
        assert!(Instant::now() < deadline, "nobody takes a change");
        sleep(Duration::from_millis(50)).await;
    }
    let (leader, _) = cluster.lease().await.unwrap();
    for path in calls() {
        // A token that nobody knows is not looked at either.
        let answer = empty_call(&cluster, leader, &path, "whatever").await;
        assert!(allowed(&answer), "{path}: {answer:?}");
    }
    // Roles can be made ready before anybody is asked.
    let (succeeded, said) = command(&cluster, &[], &["grant", "group:platform-admins", "admin"]);
    assert!(succeeded, "{said}");
    let (_, said) = command(&cluster, &[], &["whoami"]);
    assert!(said.contains("anonymous") && said.contains("read-data"), "{said}");
    // It keeps no copy of them, so one that it could not read is no news, neither to the log nor to the caller.
    sqlx::raw_sql("alter table access_role rename to elsewhere").execute(&cluster.db).await.unwrap();
    let (succeeded, said) = command(&cluster, &[], &["grant", "group:data-eng", "viewer"]);
    assert!(succeeded, "{said}");
    for log in (0..3).map(|server| cluster.log(server)) {
        assert!(!log.contains("read the roles and grants"), "{log}");
    }
    std::fs::remove_dir_all(&app).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_commands_make_roles_give_them_and_show_them() {
    let tokens = Tokens::with("commands", &[("root", &[]), ("alice", &["data-eng", "ops"])]);
    let Some(cluster) = tokens.cluster("commands", &[("OSTRO_ADMINS", "user:token:root")]).await else { return };
    let [root, alice] = ["root", "alice"].map(|name| tokens.of(name));
    let as_root = |arguments: &[&str]| command(&cluster, &[("OSTRO_TOKEN", root)], arguments);
    let good = |arguments: &[&str]| {
        let (succeeded, said) = as_root(arguments);
        assert!(succeeded, "{arguments:?}: {said}");
        said
    };
    let wrong = |arguments: &[&str], why: &str| {
        let (succeeded, said) = as_root(arguments);
        assert!(!succeeded && said.contains(why), "{arguments:?}: {said}");
    };
    done(&cluster, root, &["put-role", "nightly", "run", "read"]).await;
    for _ in 0..2 {
        good(&["grant", "group:data-eng", "nightly"]);
    }
    good(&["grant", "user:oidc:alice", "viewer"]);
    wrong(&["put-role", "nightly", "write"], "is no permission: there are read, read-data, run");
    wrong(&["put-role", "Nightly", "read"], "lower-case");
    wrong(&["put-role", "viewer", "admin"], "built in");
    wrong(&["put-role", "nightly"], "usage:");
    wrong(&["delete-role", "viewer"], "built in");
    wrong(&["delete-role", "nightly"], "given by 1 grants");
    wrong(&["grant", "alice", "viewer"], "group:NAME");
    wrong(&["grant", "group:system:agents", "viewer"], "system:");
    wrong(&["grant", "group:ops", "nobody-made-it"], "there is no role");
    wrong(&["revoke", "group:ops", "nobody-made-it"], "there is no role");

    let shown = good(&["access"]);
    let lines: Vec<_> = shown.lines().collect();
    assert_eq!(
        lines,
        [
            "role\tviewer\tbuilt in\tread",
            "role\toperator\tbuilt in\tread, read-data, run, operate",
            "role\tpublisher\tbuilt in\tread, read-data, run, publish",
            "role\tadmin\tbuilt in\tread, read-data, run, operate, publish, admin",
            "role\tnightly\tmade\tread, run",
            "grant\tgroup:data-eng\tnightly",
            "grant\tuser:oidc:alice\tviewer",
            "OSTRO_ADMINS\t1 there",
            "changes\t3",
            "decided by\troles",
        ]
    );
    // At whichever server is asked first.
    let as_alice = async || command(&cluster, &[("OSTRO_TOKEN", alice)], &["whoami"]).1;
    soon("the role", async || as_alice().await.contains("roles\tnightly\n")).await;
    let whoami = "name\talice\nproven\ttoken\ngroups\tdata-eng, ops\nroles\tnightly\npermissions\tread, run\n\
                  decided by\troles\n";
    assert_eq!(as_alice().await, whoami);
    let (succeeded, said) = command(&cluster, &[("OSTRO_TOKEN", alice)], &["access"]);
    assert!(!succeeded && said.contains("`admin`") && said.contains("ostro-server whoami"), "{said}");

    for _ in 0..2 {
        good(&["revoke", "group:data-eng", "nightly"]);
    }
    for _ in 0..2 {
        good(&["delete-role", "nightly"]);
    }
    assert!(!good(&["access"]).contains("nightly"));
    let log = cluster.log(0) + &cluster.log(1) + &cluster.log(2);
    let changed: Vec<_> = log.lines().filter(|line| line.contains("changed who may do what")).collect();
    assert_eq!(changed.len(), 5, "{changed:?}");
    assert!(changed.iter().all(|line| line.contains("INFO") && line.contains("caller=\"root\"")), "{changed:?}");
    assert!(changed[1].contains("Grant") && changed[1].contains("group:data-eng"), "{changed:?}");

    // Everybody who has a role has at once what takes its place, so the log says what it was and how many they are.
    good(&["put-role", "nightly", "run", "read"]);
    good(&["grant", "group:data-eng", "nightly"]);
    good(&["put-role", "nightly", "operate"]);
    let log = cluster.log(0) + &cluster.log(1) + &cluster.log(2);
    let replaced = log.lines().find(|line| line.contains("PutRole") && line.contains("\"operate\"")).unwrap();
    assert!(replaced.contains(r#"before=["read", "run"]"#) && replaced.contains("grants=1"), "{replaced}");
    tokens.unsaid(&cluster);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_is_granted_is_bounded_and_whatever_is_there_can_be_revoked() {
    let tokens = Tokens::with("bounded", &[("root", &[])]);
    let Some(cluster) = tokens.cluster("bounded", &[("OSTRO_ADMINS", "user:token:root")]).await else { return };
    let root = tokens.of("root");
    done(&cluster, root, &["set-limit", "waits for a leader", "1"]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let mut at_leader = client(&cluster.addresses()[leader]);
    let long = "x".repeat(1 << 20);
    for role in ["", "a\0b", "A b", &long] {
        let grant = proto::GrantRequest { subject: "group:g".into(), role: role.into() };
        refused(at_leader.grant(from(root, grant)).await, Code::InvalidArgument);
    }
    for (subject, role) in [("group:g", ""), ("group:g", "a\0b"), ("group:g", &long), ("", "viewer")]
        .into_iter()
        .chain([("group:a\0b", "viewer"), (&*long, "viewer")])
    {
        let revoke = proto::RevokeRequest { subject: subject.into(), role: role.into() };
        refused(at_leader.revoke(from(root, revoke)).await, Code::InvalidArgument);
    }
    // As a newer build left it before a roll-back.
    let newer = "insert into access_grant values (0, 'user:newproof:alice', 'viewer')";
    sqlx::raw_sql(newer).execute(&cluster.db).await.unwrap();
    let as_root = |arguments: &[&str]| command(&cluster, &[("OSTRO_TOKEN", root)], arguments);
    let (succeeded, said) = as_root(&["revoke", "user:newproof:alice", "viewer"]);
    assert!(succeeded && cluster.count("select count(*) from access_grant").await == 0, "{said}");

    // As many as there can be, with the longest names: they are still shown.
    let full = "insert into access_role select 0, rpad(n::text, 63, 'r'),
                    array['read', 'read-data', 'run', 'operate', 'publish', 'admin'] from generate_series(1, 1000) n;
                insert into access_grant select 0, 'user:webhook:' || rpad(n::text, 256, 's'), rpad('1', 63, 'r')
                    from generate_series(1, 10000) n";
    sqlx::raw_sql(full).execute(&cluster.db).await.unwrap();
    let (succeeded, said) = as_root(&["access"]);
    assert!(succeeded && said.lines().count() == 4 + 1000 + 10_000 + 3, "{}", &said[..200]);
    for (arguments, most) in [(["put-role", "more", "read"], "1000"), (["grant", "group:more", "viewer"], "10000")] {
        let (succeeded, said) = as_root(&arguments);
        assert!(!succeeded && said.contains(most) && said.contains("not in a state"), "{arguments:?}: {said}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn roles_outlive_the_leader_and_the_next_one_takes_changes() {
    let tokens = Tokens::with("outlive", &[("root", &[]), ("alice", &["data-eng"])]);
    let Some(mut cluster) = tokens.cluster("outlive", &[("OSTRO_ADMINS", "user:token:root")]).await else { return };
    let [root, alice] = ["root", "alice"].map(|name| tokens.of(name));
    done(&cluster, root, &["put-role", "nightly", "read", "admin"]).await;
    done(&cluster, root, &["grant", "group:data-eng", "nightly"]).await;
    let (leader, epoch) = cluster.lease().await.unwrap();
    cluster.servers[leader].kill();
    let (next, _) = cluster.leader(epoch).await;
    assert_ne!(next, leader);
    // By the right that was given under the leader before.
    done(&cluster, alice, &["grant", "user:oidc:bob", "nightly"]).await;
    let shown = done(&cluster, alice, &["access"]).await;
    for what in ["role\tnightly\tmade\tread, admin", "group:data-eng\tnightly", "user:oidc:bob\tnightly"] {
        assert!(shown.contains(what), "without {what}: {shown}");
    }
}

/// How often this server warned that it cannot read the roles, and what of it.
fn unread(log: &str, what: &str) -> usize {
    let warned = log.lines().filter(|line| line.contains("WARN") && line.contains("cannot read the roles and grants"));
    warned.filter(|line| line.contains(what)).count()
}

/// Whether this is what a server says that has not read the roles: it leaves a client free to ask the next one.
fn is_unread(status: &Status) -> bool {
    status.code() == Code::Unavailable && status.metadata().contains_key(ostro_proto::ROLES_UNREAD)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_cannot_read_the_roles_goes_by_those_it_read_or_by_the_settings_alone() {
    let tokens = Tokens::with("unread", &[("root", &[]), ("alice", &["data-eng"])]);
    let Some(mut cluster) = tokens.cluster("unread", &[("OSTRO_ADMINS", "user:token:root")]).await else { return };
    let [root, alice] = ["root", "alice"].map(|name| tokens.of(name).to_owned());
    done(&cluster, &root, &["grant", "group:data-eng", "operator"]).await;
    cluster.up(&root).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let (kept, fresh) = ((leader + 1) % 3, (leader + 2) % 3);
    soon("granted", async || read(&cluster, kept, &alice).await.is_ok()).await;
    sqlx::raw_sql("alter table access_version rename to elsewhere").execute(&cluster.db).await.unwrap();
    cluster.servers[fresh].kill();
    let before = cluster.log(fresh).len();
    cluster.servers[fresh] = cluster.server(fresh);
    let start = Instant::now();
    loop {
        let status = read(&cluster, fresh, &alice).await.unwrap_err();
        // Until its port is open.
        if is_unread(&status) {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(20), "{status}");
        sleep(Duration::from_millis(50)).await;
    }
    let mut at_fresh = client(&cluster.addresses()[fresh]);
    at_fresh.leader(from(&alice, proto::LeaderRequest {})).await.unwrap();
    assert!(is_unread(&at_fresh.get_my_access(from(&alice, proto::GetMyAccessRequest {})).await.unwrap_err()));
    // Those of the settings need no row.
    read(&cluster, fresh, &root).await.unwrap();
    let mine = at_fresh.get_my_access(from(&root, proto::GetMyAccessRequest {})).await.unwrap().into_inner();
    assert_eq!((&*mine.roles, mine.permissions.len()), (&["admin".to_owned()][..], 6));
    // A worker needs no role, and is told where the leader is.
    let sent = attached(&cluster, fresh, tokens.of("agents")).await.unwrap_err();
    assert!(ostro_proto::is_standby(&sent), "{sent}");
    // The command line asks the next server, and only after that refusal.
    let addresses = cluster.addresses();
    let order = [fresh, kept, leader].map(|server| &*addresses[server]).join(",");
    let env = [("OSTRO_TOKEN", &*alice), ("OSTRO_SERVERS", &*order)];
    for arguments in [&["set-limit", "by alice", "1"][..], &["whoami"]] {
        let (succeeded, said) = command(&cluster, &env, arguments);
        assert!(succeeded, "{arguments:?}: {said}");
    }
    sleep(Duration::from_secs(5)).await; // more than two looks
    read(&cluster, kept, &alice).await.unwrap();
    assert_eq!(unread(&cluster.log(kept), "still count"), 1, "{}", cluster.log(kept));
    assert_eq!(unread(&cluster.log(fresh)[before..], "is refused"), 1, "{}", cluster.log(fresh));

    sqlx::raw_sql("alter table elsewhere rename to access_version").execute(&cluster.db).await.unwrap();
    soon("read again", async || read(&cluster, fresh, &alice).await.is_ok()).await;
    // The one that was replaced may have had a line of its own.
    assert_eq!([unread(&cluster.log(kept), ""), unread(&cluster.log(fresh)[before..], "")], [1, 1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_knows_of_a_change_it_cannot_read_obeys_nothing_from_before() {
    let tokens = Tokens::with("known", &[("root", &[]), ("alice", &["data-eng"])]);
    let Some(cluster) = tokens.cluster("known", &[("OSTRO_ADMINS", "user:token:root")]).await else { return };
    let [root, alice] = ["root", "alice"].map(|name| tokens.of(name));
    done(&cluster, root, &["grant", "group:data-eng", "admin"]).await;
    cluster.up(root).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let standby = (leader + 1) % 3;
    for server in [leader, standby] {
        soon("granted", async || read(&cluster, server, alice).await.is_ok()).await;
    }
    // The change does not touch this one, and to read it is part of reading them all.
    sqlx::raw_sql("alter table access_role rename to elsewhere").execute(&cluster.db).await.unwrap();
    let mut at_leader = client(&cluster.addresses()[leader]);
    let revoke = proto::RevokeRequest { subject: "group:data-eng".into(), role: "admin".into() };
    let told = refused(at_leader.revoke(from(root, revoke)).await, Code::Unavailable);
    assert!(told.message().contains("the change was made"), "{told}");
    // It is not to be made again elsewhere.
    assert!(!is_unread(&told) && !ostro_proto::is_standby(&told), "{told:?}");
    let grant = proto::GrantRequest { subject: "user:token:alice".into(), role: "admin".into() };
    let status = at_leader.grant(from(alice, grant)).await.unwrap_err();
    assert!(is_unread(&status), "{status}");
    // A standby sees that the counter moved.
    let refuses = async || read(&cluster, standby, alice).await.is_err_and(|status| is_unread(&status));
    soon("refused at a standby", refuses).await;
    done(&cluster, root, &["set-limit", "by root", "1"]).await;
    sqlx::raw_sql("alter table elsewhere rename to access_role").execute(&cluster.db).await.unwrap();
    for server in [leader, standby] {
        let known = async || read(&cluster, server, alice).await.is_err_and(|s| s.code() == Code::PermissionDenied);
        soon("read again", known).await;
    }
    assert_eq!(cluster.count("select count(*) from access_grant").await, 0);
}

/// The lines of this log that say what somebody changed, or may have.
fn changes(log: &str, what: &str) -> Vec<String> {
    log.lines().filter(|line| line.contains(what) && line.contains("caller=\"root\"")).map(str::to_owned).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_change_whose_client_goes_away_is_made_logged_and_read() {
    let tokens = Tokens::with("gone", &[("root", &[]), ("alice", &["data-eng"])]);
    let Some(cluster) = tokens.cluster("gone", &[("OSTRO_ADMINS", "user:token:root")]).await else { return };
    let [root, alice] = ["root", "alice"].map(|name| tokens.of(name));
    done(&cluster, root, &["put-role", "nightly", "read"]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let slow = "create function at_the_commit() returns trigger language plpgsql as
                    $$ begin perform pg_sleep(0.8); return null; end $$;
                create constraint trigger at_the_commit after update on access_version deferrable initially deferred
                    for each row execute function at_the_commit()";
    sqlx::raw_sql(slow).execute(&cluster.db).await.unwrap();
    let mut at_leader = client(&cluster.addresses()[leader]);
    let grant = |role: &str| {
        let grant = proto::GrantRequest { subject: "group:data-eng".into(), role: role.into() };
        from(root, grant)
    };
    timeout(Duration::from_millis(300), at_leader.grant(grant("nightly"))).await.unwrap_err();
    soon("made", async || cluster.count("select count(*) from access_grant").await == 1).await;
    let logged = async || changes(&cluster.log(leader), "changed who may do what").len() == 2;
    soon("logged", logged).await;
    let line = changes(&cluster.log(leader), "changed who may do what").remove(1);
    assert!(line.contains("Grant") && line.contains("group:data-eng") && line.contains("nightly"), "{line}");
    soon("read", async || read(&cluster, leader, alice).await.is_ok()).await;

    // Nobody can say what became of this one, but somebody asked for it.
    let fails = "create or replace function at_the_commit() returns trigger language plpgsql as
                     $$ begin raise exception 'not now'; end $$;
                 alter table access_role rename to elsewhere";
    sqlx::raw_sql(fails).execute(&cluster.db).await.unwrap();
    refused(at_leader.grant(grant("operator")).await, Code::Unavailable);
    let unknown = changes(&cluster.log(leader), "the outcome of a change of roles or grants is unknown");
    let named = |line: &String| line.contains("WARN") && line.contains("operator") && line.contains("group:data-eng");
    assert!(unknown.len() == 1 && unknown.iter().all(named), "{unknown:?}");
    // It may be there, so what was read before it does not count either.
    assert!(is_unread(&read(&cluster, leader, alice).await.unwrap_err()));
}

#[test]
fn a_wrong_administrator_stops_the_start() {
    let tokens = Tokens::with("wrong_admin", &[]);
    let file = ("OSTRO_TOKENS", tokens.file.to_str().unwrap());
    for wrong in ["", "alice", "group:data-eng,alice", "group:system:servers", "user:saml:alice"] {
        for asked in [&[file][..], &[]] {
            let said = not_started(&[asked, &[("OSTRO_ADMINS", wrong)]].concat());
            assert!(said.contains("OSTRO_ADMINS") && !said.contains("127.0.0.1:1"), "{wrong}: {said}");
        }
    }
    // Nobody is asked there, so nobody can be found to be one.
    let said = not_started(&[("OSTRO_ADMINS", "group:platform-admins")]);
    assert!(said.contains("OSTRO_ADMINS") && said.contains("asks nobody"), "{said}");
}

/// What decides instead of the roles: a service that the test gives its rules.
struct Policy {
    service: Service,
    /// What it answers to the question it is asked.
    rules: Arc<Mutex<Rules>>,
}

type Rules = Box<dyn Fn(&Json) -> (u16, Json) + Send>;

impl Policy {
    async fn start(rules: impl Fn(&Json) -> (u16, Json) + Send + 'static) -> Self {
        let rules: Arc<Mutex<Rules>> = Arc::new(Mutex::new(Box::new(rules)));
        let service = Service::start({
            let rules = rules.clone();
            move |_, body| rules.lock().unwrap()(&serde_json::from_str(body).unwrap())
        })
        .await;
        Self { service, rules }
    }

    fn change(&self, rules: impl Fn(&Json) -> (u16, Json) + Send + 'static) {
        *self.rules.lock().unwrap() = Box::new(rules);
    }

    /// Its address, with what nobody is to read in a log.
    fn url(&self) -> String {
        format!("{}/may?key={QUERY}", self.service.address)
    }

    /// The questions since the last time.
    fn questions(&self) -> Vec<Json> {
        let asked = std::mem::take(&mut *self.service.asked.lock().unwrap());
        asked.iter().map(|(_, body)| serde_json::from_str(body).unwrap()).collect()
    }
}

const QUERY: &str = "in-the-query";
const NO_ANSWER: &str = "the service that decides who may do what did not answer";

/// The settings with which such a service decides, and `root` is an administrator in any case.
fn decided_at(url: &str) -> [(&'static str, &str); 4] {
    [
        ("OSTRO_AUTHZ", "webhook"),
        ("OSTRO_AUTHZ_WEBHOOK", url),
        ("OSTRO_AUTHZ_WEBHOOK_INSECURE_HTTP", "yes"),
        ("OSTRO_ADMINS", "user:token:root"),
    ]
}

/// The three servers' logs.
fn logs(cluster: &Cluster) -> String {
    (0..3).map(|server| format!("server {server}:\n{}", cluster.log(server))).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_service_decides_every_call_that_needs_a_permission() {
    let app = app("policy");
    // `asker` alone may do what the service is asked, and the groups are of no use to anybody.
    let policy = Policy::start(|question| {
        let allowed = question["caller"]["name"] == "asker";
        (200, if allowed { json!({"allowed": true}) } else { json!({"allowed": false, "reason": "not on a holiday"}) })
    })
    .await;
    let tokens = Tokens::with("policy", &[("root", &[]), ("asker", &["data-eng"]), ("nobody", &["data-eng"])]);
    let (own, own_file, url) = (random(), tokens.file.with_extension("own"), policy.url());
    std::fs::write(&own_file, format!("{own}\n")).unwrap();
    let more = [("OSTRO_CONSOLE_DIR", app.to_str().unwrap())];
    let more = [&decided_at(&url)[..], &more, &[("OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE", own_file.to_str().unwrap())]];
    let Some(cluster) = tokens.cluster("policy", &more.concat()).await else { return };
    done(&cluster, tokens.of("root"), &["set-limit", "waits for a leader", "1"]).await;
    // A role is worth nothing here.
    done(&cluster, tokens.of("root"), &["grant", "group:data-eng", "admin"]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    passes_on(&cluster, (leader + 1) % 3, tokens.of("root")).await;
    policy.questions();
    for server in [leader, (leader + 1) % 3] {
        for path in calls() {
            let name = path.trim_start_matches("/ostro.");
            let permission =
                PERMITTED.iter().find(|(_, calls)| calls.contains(&name)).map(|(permission, _)| permission);
            let Some(permission) = permission else {
                // What needs none, and what is for workers: neither is for the service to say.
                for name in ["asker", "nobody"] {
                    let answer = empty_call(&cluster, server, &path, tokens.of(name)).await;
                    if path.ends_with("/Attach") {
                        assert!(refused(answer, Code::PermissionDenied).message().contains("system:agents"));
                    } else {
                        answer.unwrap();
                    }
                }
                // To show what a caller may do is another matter.
                let shows = |one: &Json| one["call"] == "" && FREE[1..].contains(&name);
                assert!(policy.questions().iter().all(shows), "{path}");
                continue;
            };
            let (service, method) = name.rsplit_once('/').unwrap();
            let of = |name: &str| {
                json!({
                    "caller": {"name": name, "proven": "token", "groups": ["data-eng"]},
                    "service": service.rsplit('.').next().unwrap(), "call": method, "permission": permission,
                })
            };
            // A body that never comes: a server that read it would not answer.
            let answer = call(&cluster, server, &path, tokens.of("nobody"), tokio_stream::pending()).await;
            let status = refused(answer, Code::PermissionDenied);
            let ends = "the service that decides who may do what said no: not on a holiday";
            let said = [format!("may not call {method}: it needs the permission `{permission}`"), "\"nobody\"".into()];
            assert!(status.message().ends_with(ends), "{path}: {status}");
            assert!(said.iter().all(|what| status.message().contains(what)), "{path}: {status}");
            assert!(!status.message().contains("whoami") && !status.message().contains("data-eng"), "{path}: {status}");
            assert_eq!(policy.questions(), [of("nobody")], "{path}");

            let answer = empty_call(&cluster, server, &path, tokens.of("asker")).await;
            assert!(allowed(&answer), "{path}: {answer:?}\n{}", logs(&cluster));
            let mut asked = policy.questions();
            assert_eq!(asked.remove(0), of("asker"), "{path}");
            // What a standby's console passes on, the leader asks about too.
            let mut again = of("asker");
            again["service"] = "Control".into();
            again["caller"]["passed_on_by"] = SERVER_NAME.into();
            let passes_on = server != leader && service.ends_with("Console");
            assert!(asked.is_empty() || passes_on && asked == [again], "{path}: {asked:?}");
        }
        let unknown = empty_call(&cluster, server, "/ostro.v2.Control/DropEverything", tokens.of("asker")).await;
        refused(unknown, Code::Unimplemented);
    }
    let log = cluster.log(leader);
    let said = log.lines().find(|line| line.contains("refused a call") && line.contains("Control/Trigger")).unwrap();
    for what in ["WARN", "caller=\"nobody\"", "proven=\"token\"", "needed=\"run\"", "not on a holiday"] {
        assert!(said.contains(what), "without {what}: {said}");
    }
    let started: Vec<_> = log.lines().filter(|line| line.contains("a service says who may do what")).collect();
    assert!(started.len() == 1 && started[0].contains("host=\"127.0.0.1\""), "{log}");
    assert!(started[0].contains("roles and grants in the database are not asked"), "{log}");
    // The change of the roles above was made, and nothing has read them for it.
    assert_eq!(cluster.count("select count(*) from access_grant").await, 1);
    let log = logs(&cluster);
    assert!(!log.contains("read the roles") && !log.contains(QUERY) && !log.contains(&own), "{log}");
    assert!(log.lines().filter(|line| line.contains("refused a call")).all(|line| !line.contains("data-eng")), "{log}");
    tokens.unsaid(&cluster);
    std::fs::remove_file(&own_file).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_that_a_standby_passes_on_is_asked_about_at_both_and_the_leader_has_the_last_word() {
    let app = app("both");
    let policy = Policy::start(|_| (200, json!({"allowed": true, "expires_s": 300}))).await;
    let tokens = Tokens::with("both", &[("root", &[]), ("alice", &["data-eng"]), ("bob", &["ops"])]);
    let (own, own_file, url) = (random(), tokens.file.with_extension("own"), policy.url());
    std::fs::write(&own_file, format!("{own}\n")).unwrap();
    let more = [("OSTRO_CONSOLE_DIR", app.to_str().unwrap())];
    let more = [&decided_at(&url)[..], &more, &[("OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE", own_file.to_str().unwrap())]];
    let Some(cluster) = tokens.cluster("both", &more.concat()).await else { return };
    let file = cluster.directory.join("f.json");
    std::fs::write(&file, flow("f", &[("a", &[])], None)).unwrap();
    done(&cluster, tokens.of("root"), &["put-flow", file.to_str().unwrap()]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    passes_on(&cluster, (leader + 1) % 3, tokens.of("root")).await;
    assert_eq!(policy.questions(), [] as [Json; 0]);
    let mut console = browser(&cluster.consoles()[(leader + 1) % 3], false);
    let mut trigger = async |who: &str, key: &str| {
        let request = console::TriggerRequest { flow: "f".into(), key: key.into(), ..Default::default() };
        console.trigger(from(tokens.of(who), request)).await.map(drop)
    };
    let of = |service: &str, name: &str, groups: &[&str], by: Option<&str>| {
        let mut caller = json!({"name": name, "proven": "token", "groups": groups});
        if let Some(by) = by {
            caller["passed_on_by"] = by.into();
        }
        json!({"caller": caller, "service": service, "call": "Trigger", "permission": "run"})
    };
    // Each server remembers for itself, so the second call asks at neither.
    for key in ["first", "second"] {
        trigger("alice", key).await.unwrap();
    }
    // A server presents its own token, and tells nobody the caller's.
    let sent = [&own, tokens.of("alice"), tokens.of(SERVER_NAME)].map(|token| policy.service.times(token));
    assert_eq!(sent, [2, 0, 0]);
    let both = [of("Console", "alice", &["data-eng"], None), of("Control", "alice", &["data-eng"], Some(SERVER_NAME))];
    assert_eq!(policy.questions(), both);

    // What the standby lets pass the leader may refuse, and that is what the caller is told.
    policy.change(|question| {
        let allowed = question["caller"].get("passed_on_by").is_none();
        (200, json!({"allowed": allowed, "reason": "not through a console"}))
    });
    let status = refused(trigger("bob", "third").await, Code::PermissionDenied);
    assert!(status.message().contains("\"bob\"") && status.message().ends_with(": not through a console"), "{status}");
    let both = [of("Console", "bob", &["ops"], None), of("Control", "bob", &["ops"], Some(SERVER_NAME))];
    assert_eq!(policy.questions(), both);
    assert_eq!([(leader + 1) % 3, leader].map(|server| refusals(&cluster, server, "bob", "Trigger")), [0, 1]);
    let runs = cluster.journal().await.iter().filter(|(_, fact)| matches!(fact, Fact::RunCreated { .. })).count();
    assert_eq!(runs, 2);
    tokens.unsaid(&cluster);
    std::fs::remove_file(&own_file).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

/// How often this server warned that the service does not answer.
fn silences(log: &str) -> usize {
    log.lines().filter(|line| line.contains("WARN") && line.contains("OSTRO_AUTHZ_WEBHOOK: ")).count()
}

#[tokio::test(flavor = "multi_thread")]
async fn without_the_service_only_the_administrators_of_the_settings_and_the_workers_get_through() {
    let policy = Policy::start(|_| (200, json!({"allowed": true}))).await;
    // The servers ask at an address that stays, whatever becomes of the service behind it.
    let front = Forwarder::start(policy.service.address.replace("http://", "")).await;
    let url = format!("http://127.0.0.1:{}/may?key={QUERY}", front.port);
    let tokens = Tokens::with("down", &[("root", &[]), ("alice", &["data-eng"])]);
    let Some(cluster) = tokens.cluster("down", &decided_at(&url)).await else { return };
    let [root, alice] = ["root", "alice"].map(|name| tokens.of(name));
    done(&cluster, alice, &["set-limit", "by the service", "1"]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    read(&cluster, leader, alice).await.unwrap();
    assert_eq!(silences(&cluster.log(leader)), 0, "{}", logs(&cluster));

    drop(policy);
    let mine = async |token| {
        let request = from(token, proto::GetMyAccessRequest {});
        client(&cluster.addresses()[leader]).get_my_access(request).await.map(tonic::Response::into_inner)
    };
    for _ in 0..3 {
        let status = refused(read(&cluster, leader, alice).await, Code::Unavailable);
        assert_eq!(status.message(), NO_ANSWER);
        assert_eq!(refused(mine(alice).await, Code::Unavailable).message(), NO_ANSWER);
    }
    let (succeeded, said) = command(&cluster, &[("OSTRO_TOKEN", alice)], &["set-limit", "refused", "1"]);
    assert!(!succeeded && said.contains(NO_ANSWER), "{said}");
    done(&cluster, root, &["set-limit", "by the settings", "1"]).await;
    assert_eq!(mine(root).await.unwrap().permissions.len(), 6);
    attached(&cluster, leader, tokens.of("agents")).await.unwrap();
    client(&cluster.addresses()[leader]).leader(from(alice, proto::LeaderRequest {})).await.unwrap();
    let agents = from(tokens.of(SERVER_NAME), proto::GetAgentsRequest {});
    client(&cluster.addresses()[leader]).get_agents(agents).await.unwrap();
    assert_eq!(silences(&cluster.log(leader)), 1, "{}", logs(&cluster));

    // It is back, and nobody told the servers.
    let policy = Policy::start(|_| (200, json!({"allowed": true}))).await;
    front.repoint(policy.service.address.replace("http://", ""));
    read(&cluster, leader, alice).await.unwrap_or_else(|status| panic!("{status}: {}", logs(&cluster)));
    policy.change(|_| (503, json!({"allowed": true})));
    refused(read(&cluster, leader, alice).await, Code::Unavailable);
    assert_eq!(silences(&cluster.log(leader)), 2, "{}", logs(&cluster));
    assert!(!logs(&cluster).contains(QUERY), "{}", logs(&cluster));
    let named = |(_, fact): &(i64, Fact)| match fact {
        Fact::LimitSet { name, .. } => Some(name.clone()),
        _ => None,
    };
    let limits: Vec<_> = cluster.journal().await.iter().filter_map(named).collect();
    assert_eq!(limits, ["by the service", "by the settings"]);
    tokens.unsaid(&cluster);
}

#[tokio::test(flavor = "multi_thread")]
async fn another_answer_of_the_service_counts_once_the_one_before_is_no_longer_remembered() {
    const REMEMBERED: Duration = Duration::from_secs(4);
    let says = |allowed: bool| move |_: &Json| (200, json!({"allowed": allowed, "expires_s": REMEMBERED.as_secs()}));
    let policy = Policy::start(says(true)).await;
    let tokens = Tokens::with("late", &[("root", &[]), ("alice", &["data-eng"])]);
    let url = policy.url();
    let Some(cluster) = tokens.cluster("late", &decided_at(&url)).await else { return };
    done(&cluster, tokens.of("root"), &["set-limit", "waits for a leader", "1"]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    for allowed in [true, false] {
        policy.change(says(allowed));
        // Whatever it said before, and it may still count.
        let deadline = Instant::now() + Duration::from_secs(60);
        let asked = loop {
            let asked = Instant::now();
            let answer = read(&cluster, leader, tokens.of("alice")).await;
            if answer.is_ok() == allowed && !policy.questions().is_empty() {
                break asked;
            }
            assert!(Instant::now() < deadline, "{allowed}: {answer:?}: {}", logs(&cluster));
            sleep(Duration::from_millis(20)).await;
        };
        policy.change(says(!allowed));
        // The answer before counts for as long as nobody asks again, and that is not before its time.
        loop {
            let answer = read(&cluster, leader, tokens.of("alice")).await;
            let questions = policy.questions().len();
            assert_eq!((answer.is_ok(), questions), if questions == 0 { (allowed, 0) } else { (!allowed, 1) });
            if questions == 1 {
                break;
            }
            assert!(Instant::now() < deadline, "{allowed}: {answer:?}: {}", logs(&cluster));
            sleep(Duration::from_millis(20)).await;
        }
        assert!(asked.elapsed() >= REMEMBERED, "{:?}", asked.elapsed());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_commands_say_that_a_service_decides() {
    let policy = Policy::start(|question| {
        let allowed = ["read", "admin"].contains(&question["permission"].as_str().unwrap());
        (200, json!({"allowed": allowed}))
    })
    .await;
    let tokens = Tokens::with("shows", &[("root", &[]), ("alice", &["data-eng", "ops"])]);
    let url = policy.url();
    let Some(cluster) = tokens.cluster("shows", &decided_at(&url)).await else { return };
    let [root, alice] = ["root", "alice"].map(|name| tokens.of(name));
    done(&cluster, alice, &["grant", "group:data-eng", "operator"]).await;
    policy.questions();
    let whoami = "name\talice\nproven\ttoken\ngroups\tdata-eng, ops\nroles\t\npermissions\tread, admin\n\
                  decided by\twebhook\n";
    assert_eq!(done(&cluster, alice, &["whoami"]).await, whoami);
    let asked = policy.questions();
    assert!(asked.len() == 6 && asked.iter().all(|one| one["service"] == "" && one["call"] == ""), "{asked:?}");
    let whoami = done(&cluster, root, &["whoami"]).await;
    let all = "roles\tadmin\npermissions\tread, read-data, run, operate, publish, admin\ndecided by\twebhook\n";
    assert!(whoami.ends_with(all), "{whoami}");
    let access = done(&cluster, alice, &["access"]).await;
    assert!(access.contains("grant\tgroup:data-eng\toperator\n"), "{access}");
    assert!(access.ends_with("OSTRO_ADMINS\t1 there\nchanges\t1\ndecided by\twebhook\n"), "{access}");
}

#[test]
fn a_wrong_way_to_decide_stops_the_start_with_the_reason() {
    let tokens = Tokens::with("wrong_way", &[]);
    let file = ("OSTRO_TOKENS", tokens.file.to_str().unwrap());
    let webhook = ("OSTRO_AUTHZ", "webhook");
    let url = ("OSTRO_AUTHZ_WEBHOOK", "https://policy.example.com/may?key=in-the-query");
    for way in ["", "Webhook", "none", "opa"] {
        for asked in [&[file][..], &[]] {
            let said = not_started(&[asked, &[("OSTRO_AUTHZ", way), url]].concat());
            assert!(said.contains("OSTRO_AUTHZ is one of roles or webhook"), "{way}: {said}");
        }
    }
    // Nobody is known there, so there is nobody to ask about.
    for open in [&[][..], &[("OSTRO_NO_AUTH", "yes")]] {
        let said = not_started(&[open, &[webhook, url]].concat());
        assert!(said.contains("OSTRO_AUTHZ=webhook") && said.contains("OSTRO_TOKENS"), "{said}");
    }
    let and = |more: &[(&str, &str)]| not_started(&[&[file, webhook], more].concat());
    assert!(and(&[]).contains("OSTRO_AUTHZ=webhook needs OSTRO_AUTHZ_WEBHOOK"));
    let said = and(&[("OSTRO_AUTHZ_WEBHOOK", "http://policy.example.com/may?key=in-the-query")]);
    assert!(said.contains("OSTRO_AUTHZ_WEBHOOK_INSECURE_HTTP") && said.contains("allow every call"), "{said}");
    assert!(!said.contains(QUERY), "{said}");
    let said = and(&[url, ("OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE", "/nowhere/SECRET")]);
    assert!(said.contains("OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE") && !said.contains("SECRET"), "{said}");
    let said = and(&[url, ("OSTRO_CA_FILE", "/nowhere/ca.pem")]);
    assert!(said.contains("OSTRO_CA_FILE") && said.contains("No such file"), "{said}");
}

#[test]
fn settings_of_a_service_that_does_not_decide_are_named_at_the_start() {
    let tokens = Tokens::with("unused", &[]);
    let file = ("OSTRO_TOKENS", tokens.file.to_str().unwrap());
    let url = ("OSTRO_AUTHZ_WEBHOOK", "https://policy.example.com/may?key=in-the-query");
    let more = [url, ("OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE", "/nowhere/SECRET")];
    let unused = "set and not used, as OSTRO_AUTHZ is roles: OSTRO_AUTHZ_WEBHOOK, OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE";
    let warned = |said: &str, of: &str| said.lines().filter(|line| line.contains("WARN") && line.contains(of)).count();
    for chosen in [&[][..], &[("OSTRO_AUTHZ", "roles")]] {
        let said = not_started(&[&[file][..], chosen, &more].concat());
        assert_eq!(warned(&said, unused), 1, "{said}");
        assert!(!said.contains(QUERY) && !said.contains("SECRET"), "{said}");
    }
    // Both services are asked with one set of certificates, which is read and told of once. An administrator in the
    // settings is not required.
    let sign_in = [("OSTRO_AUTH", "webhook"), ("OSTRO_AUTH_WEBHOOK", "https://sign-in.example.com/whose")];
    let said = not_started(&[&[file, url, ("OSTRO_AUTHZ", "webhook")], &sign_in[..]].concat());
    assert_eq!((warned(&said, "not used"), said.matches("root certificate").count()), (0, 1), "{said}");
}
