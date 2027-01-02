//! Gateway and core in one binary, and a small command line for both.

mod access;
mod clock;
mod console;
mod decider;
mod gateway;
mod hub;
mod identity;
mod keep;
// Of the store's suites: what sees in either database that a session waits.
#[cfg(test)]
#[path = "../../store/tests/kit/mod.rs"]
mod kit;
mod leader;
mod local;
mod logs;
mod node;
mod oidc;
mod outside;
mod past;
mod projector;
mod signin;
mod standby;
mod views;
mod webhook;
mod wire;

use std::collections::HashSet;
use std::io::Read as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::{Context, bail, ensure};
use ostro_blob::{MOST_CODE_BYTES, Storage, code_digest, code_key, is_sha256, longer_than, sha256};
use ostro_core::ir::Kind;
use ostro_http::Client;
use ostro_proto::v2::control_client::ControlClient;
use ostro_proto::v2::control_server::ControlServer;
use ostro_proto::v2::{self as proto};
use ostro_proto::{Bearer, MAX_MESSAGE_BYTES, OwnToken};
use ostro_store::{History, Store};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{mpsc, watch};
use tonic::service::Routes;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, Endpoint, Server};

use crate::access::Access;
use crate::decider::Decider;
use crate::identity::{Callers, SignIn};
use crate::keep::{Ages, Keep};
use crate::oidc::{Oidc, Web};
use crate::signin::Browsers;
use crate::webhook::Webhook;

/// How long a hand-off, and then requests in flight, may take after a signal to stop.
const GRACE: Duration = Duration::from_secs(5);
/// Reads the node has not answered yet.
const READS: usize = 1000;
/// How long a command waits for one server, until that has taken the connection and answered a first question. An agent
/// waits as long. Above what that question may cost a server that is well: `outside::WITHIN`, for the service that says
/// whose a token is, and `gateway::LEASE_READ`. Whoever raises one of them looks here too.
const REACHED: Duration = Duration::from_secs(5);
/// What is logged when `RUST_LOG` is not set. sqlx warns there of a key it does not know in a database's URL, with its
/// value, and of a line it cannot read in a `.pgpass` file, with the line: either may be a password.
const LOGGED: &str = "info,sqlx=warn,sqlx_postgres::options=error";

const USAGE: &str = r#"usage:
  ostro-server serve                    needs OSTRO_DATABASE_URL; OSTRO_LISTEN (127.0.0.1:7400), OSTRO_SHARD (0),
                                        OSTRO_ADDRESS (http:// and the listen address), OSTRO_SNAPSHOT_SECS (300)
                                        other addresses need OSTRO_TOKENS or OSTRO_AUTH, or OSTRO_NO_AUTH=yes:
                                        nobody is asked who they are. It contradicts the other two
                                        OSTRO_TOKENS, a regular file of who may call, on both ports: a JSON list of
                                        {"sha256": SHA-256 of a token in hex, "name": "...", "groups": ["..."]}, read
                                        again every second. The digest is of the token without a line end:
                                        printf %s "$TOKEN" | sha256sum (or shasum -a 256)
                                        The servers' own tokens are in the group system:servers, the agents' in
                                        system:agents. Tokens cross the network unencrypted
                                        OSTRO_TOKEN_FILE or OSTRO_TOKEN, the token this server presents to the leader
                                        OSTRO_AUTH (none), who says whose a token is that OSTRO_TOKENS does not have:
                                        oidc, an OpenID Connect provider that signed it; or webhook, another service.
                                        The servers' own tokens are always in OSTRO_TOKENS
                                        for oidc: OSTRO_OIDC_ISSUER, its `iss`, where discovery is asked too;
                                        OSTRO_OIDC_JWKS_URL, where its keys are, instead of discovery;
                                        OSTRO_OIDC_AUDIENCES and OSTRO_OIDC_CLIENTS, one or both, separated by
                                        commas: what its `aud` and `azp` may be, and with both it must pass both;
                                        OSTRO_OIDC_NAME_CLAIMS (preferred_username,sub), the first that is there
                                        names the caller, `email` only if the token says email_verified: true;
                                        OSTRO_OIDC_UNVERIFIED_EMAIL=yes lifts that, for a provider that does not say
                                        it although it controls every address;
                                        OSTRO_OIDC_GROUPS_CLAIM (groups), or a path as realm_access.roles;
                                        OSTRO_OIDC_LEEWAY_S (60), between the clocks;
                                        OSTRO_OIDC_INSECURE_HTTP=yes allows http://
                                        and for people who sign in at the console with it: OSTRO_OIDC_CLIENT_ID, the
                                        console's own client there, which needs OSTRO_SESSION_KEY_FILE below and
                                        whose tokens OSTRO_OIDC_CLIENTS need not allow;
                                        OSTRO_OIDC_CLIENT_SECRET_FILE, a file of its secret (unset: it has none);
                                        OSTRO_OIDC_SCOPES (openid profile email), separated by spaces;
                                        OSTRO_OIDC_AUTH_URL and OSTRO_OIDC_TOKEN_URL, the two endpoints, instead of
                                        discovery. With both the secret goes in the header: leave one to discovery
                                        for a provider that takes it only in the body
                                        for webhook: OSTRO_AUTH_WEBHOOK, the URL that is sent {"token": "..."} and
                                        answers {"authenticated": true, "name": "...", "groups": ["..."],
                                        "expires_s": 60} or {"authenticated": false};
                                        OSTRO_AUTH_WEBHOOK_TOKEN_FILE, a file of the token to present there;
                                        OSTRO_AUTH_WEBHOOK_INSECURE_HTTP=yes allows http://
                                        OSTRO_ADMINS, who has the role admin whatever the grants say: subjects
                                        (see `grant`) separated by commas. A server that asks who calls allows
                                        nothing that no role gives, so this is the way in for the first administrator
                                        OSTRO_AUTHZ (roles), what says who may do what: the roles and grants, or
                                        webhook, another service, which is asked about each call in their place.
                                        People are let through without it only if OSTRO_ADMINS names them, also when
                                        it is down; agents are not asked about
                                        for webhook: OSTRO_AUTHZ_WEBHOOK, the URL that is sent {"caller": {"name":
                                        "...", "proven": "...", "groups": ["..."]}, "service": "Control",
                                        "call": "Trigger", "permission": "run"} and answers {"allowed": true,
                                        "expires_s": 30} or {"allowed": false, "reason": "...", "expires_s": 30};
                                        OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE, a file of the token to present there;
                                        OSTRO_AUTHZ_WEBHOOK_INSECURE_HTTP=yes allows http://
                                        OSTRO_CA_FILE, a PEM file of certificate authorities to trust besides the
                                        system's, for every HTTPS request of a server
                                        OSTRO_HISTORY_URL, a Postgres database for the runs that ended (unset: none
                                        are kept). On a server of its own it leaves scheduling as it is; on the
                                        journal's it shares the disk and the load
                                        How long data is kept, in whole days, the same for every server. Where they
                                        differ, the shortest counts for the journal, as every server lets go of its
                                        days, and the leader's for the rest. In YugabyteDB the leader's counts for all.
                                        The leader removes what is older each hour, and nothing while the clock of the
                                        database is over a day from its own:
                                        OSTRO_KEEP_JOURNAL_DAYS (30), 30 to 3650, the days of the journal. One goes
                                        only once snapshots cover it. Run keys are never removed;
                                        OSTRO_KEEP_HISTORY_DAYS (unset: for ever), 1 to 3650, a run that ended, with
                                        its tasks and attempts, after its end. Needs OSTRO_HISTORY_URL;
                                        OSTRO_KEEP_AUDIT_DAYS (unset: for ever), 1 to 3650, the days of the record of
                                        who did what
                                        and for the browser console, on a port of its own (unset: none):
                                        OSTRO_CONSOLE_LISTEN, an address under the same rule: if nobody is asked who
                                        they are, whoever reaches it may read, trigger, cancel and pause, and else
                                        whom a role or the service allows it; OSTRO_CONSOLE_DIR, the built app;
                                        OSTRO_CONSOLE_HOSTS (localhost:PORT,127.0.0.1:PORT,[::1]:PORT), what a
                                        browser may have in its address bar, HOST:PORT separated by commas.
                                        On port 80 or 443, or behind a proxy, a browser may send the host alone:
                                        name it as it is sent, without a port
                                        People sign in there with OSTRO_OIDC_CLIENT_ID or a token of OSTRO_TOKENS if
                                        there is OSTRO_SESSION_KEY_FILE, a regular file of 32 random bytes or more
                                        that signs their sessions, the same for every server, read at the start:
                                        head -c 32 /dev/urandom > FILE. It needs OSTRO_CONSOLE_URL, the console's
                                        address in a browser, https:// and one of OSTRO_CONSOLE_HOSTS, both without
                                        a port that is the default (:443, :80); the provider has to know it with
                                        /auth/callback after it;
                                        OSTRO_CONSOLE_INSECURE_HTTP=yes allows http:// beyond this machine;
                                        OSTRO_SESSION_HOURS (8), 1 to 168, how long a session lasts
                                        and OSTRO_S3_ENDPOINT, _BUCKET, _REGION, _KEY, _SECRET (all or none): where
                                        the console reads the tasks' source and logs
  ostro-server check-flow IR_JSON_FILE ...   needs no server
  ostro-server local DIR FLOW REQUEST_FILE  runs FLOW once from DIR, which `compile` wrote, for a program that starts
                                        an agent: needs no database, reads no setting of a server and keeps nothing.
                                        The file, because others can read a command line, is one that only you can
                                        read, by its mode 0600 or where it is, and holds
                                        {"params": {...}, "partition": null or "a date or time of its schedule"}.
                                        It prints {"listening": ADDRESS}, a socket beside DIR, then each fact of the
                                        journal. Nobody but this user may write in the directory that DIR is in, in
                                        one above unless that is sticky, as /tmp is, or in DIR if they can reach it:
                                        `mktemp -d` makes a good one. The line `cancel` on standard input cancels the
                                        run; the end of input stops the node. Exits with 0 if the run had ended,
                                        whatever its end, and all was printed
  ostro-server put-flow IR_JSON_FILE        with OSTRO_S3_* set, first stores the tasks' source, which `compile`
                                        wrote in source/ beside the file. A flow whose image is its packed code
                                        needs OSTRO_S3_*: the code, in code/ beside the file, is stored first, and
                                        the flow is not registered if that fails
  ostro-server deactivate FLOW
  ostro-server pause FLOW                   its schedule creates no runs until `resume`, also when the flow is
                                        published again
  ostro-server resume FLOW                  from the next due time on: none is made up for
  ostro-server set-limit NAME CAPACITY
  ostro-server trigger FLOW KEY [PARAMS_JSON]
  ostro-server cancel RUN
  ostro-server get-run RUN
  ostro-server agent-gone AGENT
  ostro-server enable-feature NAME          once every node runs a binary that knows it; cannot be undone
  ostro-server leader
  ostro-server put-role NAME PERMISSION ... makes a role, or replaces it: that changes the rights of everybody who has
                                        it, at once. The permissions are read; read-data (what tasks wrote, their source
                                        and logs); run (trigger and cancel); operate (pause, limits and agent-gone);
                                        publish (put-flow and deactivate); admin (roles, grants, enable-feature, audit
                                        and cleanup). The roles viewer, operator, publisher and admin are built in
  ostro-server delete-role NAME             once nobody has it
  ostro-server grant SUBJECT ROLE           to group:NAME, or to user:PROOF:NAME where PROOF is token (of OSTRO_TOKENS),
                                        oidc or webhook. Every server knows of it within seconds
  ostro-server revoke SUBJECT ROLE
  ostro-server access                       the roles, who has them, how many administrators OSTRO_ADMINS names, and
                                        whether the roles decide or a service (OSTRO_AUTHZ)
  ostro-server whoami                       the caller's own name, groups, roles and permissions, and what decides;
                                        needs no role
  ostro-server audit [--actor NAME] [--action CALL] [--target TEXT] [--since TIME] [--limit N] [--before PLACE]
                                        who changed what, the newest first, N at most (100, up to 1000): its number, the
                                        time, who, how the name was proven, the server that passed it on, the call as
                                        Trigger, what it was done to (a flow, run:ID, a limit, an agent, a feature, a
                                        role or a subject) and details. TIME is as 2027-01-31T09:00:00Z. Each filter is
                                        the whole text. If there are more, the last line has the PLACE to go on from
  ostro-server cleanup [--dry-run] [--journal-days N] [--history-days N] [--audit-days N]
                                        removes now what is older than it is kept (OSTRO_KEEP_*), which the leader does
                                        each hour; needs admin, and who asked is on the audit record. N is how many days
                                        to go by this time in place of the leader's setting, 30 to 3650 for the journal
                                        and 1 to 3650 for the others; a kind without either is kept for ever. The audit
                                        record goes no sooner than OSTRO_KEEP_AUDIT_DAYS of the leader says: a shorter N
                                        for it, or any while that is unset, is refused but with --dry-run. With
                                        --dry-run nothing goes: it says what would. A line for each kind: its days, how
                                        many days or runs went, and `more` if the time for one call ran out: run it again.
                                        With `stopped` and why, a kind could not go on, and the command fails once it
                                        has printed the lines. `more` alone is no failure
The others talk to the nodes in OSTRO_SERVERS (http://127.0.0.1:7400), separated by commas. To those that ask who
calls they present the token in the file OSTRO_TOKEN_FILE, without the line end, or else the one in OSTRO_TOKEN."#;

fn main() -> anyhow::Result<()> {
    let runtime = tokio::runtime::Runtime::new()?;
    let result = runtime.block_on(run());
    // A disk that does not answer must not keep a process that is done: its supervisor waits for the end.
    runtime.shutdown_timeout(Duration::from_secs(1));
    result
}

async fn run() -> anyhow::Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| LOGGED.into());
    tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).init();
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    match arguments.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["serve"] => serve().await,
        ["check-flow", files @ ..] => {
            files.iter().try_for_each(|file| check_flow(file).with_context(|| file.to_string()))
        }
        // One line, whatever it was caused by: a developer reads it.
        ["local", directory, flow, request] => local::run(Path::new(directory), flow, Path::new(request))
            .await
            .map_err(|error| anyhow::anyhow!("{error:#}")),
        ["local", ..] => bail!(USAGE),
        ["--help" | "-h"] => {
            println!("{USAGE}");
            Ok(())
        }
        [command, rest @ ..] => control(command, rest).await,
        [] => bail!(USAGE),
    }
}

/// What the server checks when a flow is published.
fn check_flow(file: &str) -> anyhow::Result<()> {
    wire::flow(&std::fs::read_to_string(file)?)?;
    Ok(())
}

async fn serve() -> anyhow::Result<()> {
    let url = std::env::var("OSTRO_DATABASE_URL").context("OSTRO_DATABASE_URL is not set")?;
    let access = Access::from(given)?;
    let (callers, http) = callers().await?;
    let access = deciding(access, &callers, http).await?;
    let callers = callers.who_may(access.clone());
    if !callers.are_asked() && access.admins() > 0 {
        tracing::warn!(
            "OSTRO_ADMINS is set and not used: this server asks nobody who calls, and everybody may do everything"
        );
    }
    let listen = address(&setting("OSTRO_LISTEN", "127.0.0.1:7400"), &callers).context("OSTRO_LISTEN")?;
    let console = console_settings(&callers)?;
    let browsers = browsers(&callers, console.as_ref().map(|(.., hosts)| &hosts[..])).await?;
    let open = [Some(listen), console.as_ref().map(|(listen, ..)| *listen)];
    if callers.are_asked() && open.into_iter().flatten().any(|listen| !listen.ip().is_loopback()) {
        tracing::warn!("tokens cross the network unencrypted: this server has no TLS, and listens beyond this machine");
    }
    let own_token = own_token();
    if !own_token.is_none() && !callers.are_asked() {
        tracing::warn!(
            "this server has a token of its own and neither OSTRO_TOKENS nor OSTRO_AUTH: it passes on to the leader \
             changes of callers it did not ask who they are, and a leader that asks refuses them"
        );
    }
    let storage = storage()?.map(Arc::new);
    let shard: i16 = setting("OSTRO_SHARD", "0").parse().context("OSTRO_SHARD")?;
    // Connects to nothing yet: a history database that is away must not keep a server from starting.
    let history = std::env::var_os("OSTRO_HISTORY_URL").map(|url| {
        let url = url.to_string_lossy();
        // It would be read as an address without a host, which is this machine.
        ensure!(url.contains("://"), "there is no `://` in it");
        Ok(History::new(&url, shard)?)
    });
    let history = history.transpose().context("OSTRO_HISTORY_URL")?;
    let ages = Ages::from(given)?;
    let keep = Keep::new(ages, history.clone());
    // Every standby writes snapshots, so a node that runs alone writes none. Electing one writer is left for later.
    let snapshots: u64 = setting("OSTRO_SNAPSHOT_SECS", "300").parse().context("OSTRO_SNAPSHOT_SECS")?;
    let started = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_millis();
    let holder = format!("{listen}/{}/{started}", std::process::id());
    // The leader writes on a connection of its own, and the journal's tail listens on one, with a second one on the
    // server that writes history. These are for reads, snapshots, upkeep and the gateway.
    let plain = Store::connect(&url, shard, 10).await?;
    if let Some(database) = plain.database() {
        let kind = if database.yugabyte { "YugabyteDB" } else { "Postgres" };
        tracing::info!(version = database.version, "the journal is in {kind}");
        if !plain.notifies() {
            tracing::info!(every = ?standby::POLL, "{kind} tells nobody of commits: followers look for them by themselves");
        }
    }
    // A name the database would refuse would keep the node from ever leading: refuse it now.
    drop(Store::connect_as(&url, shard, &holder).await.with_context(|| format!("the holder name {holder}"))?);
    plain.create().await?; // an existing schema is brought up to date beside the node's loop
    if let Some(decider) = access.decider() {
        tracing::info!(
            host = decider.host(),
            admins = access.admins(),
            "a service says who may do what, and OSTRO_ADMINS who may in any case: the roles and grants in the database \
             are not asked"
        );
    } else if callers.are_asked() {
        // Before the first call. One that fails is no reason to stop: the schema may still lack them.
        tracing::info!(admins = access.admins(), "roles say who may do what, and OSTRO_ADMINS who may in any case");
        access.look(&plain, true).await;
        tokio::spawn(access.keep(plain.clone()));
    }
    if let Some(history) = &history {
        // Nobody waits for it, not even at the end: a batch that is cut off leaves nothing behind.
        tokio::spawn(projector::run(plain.clone(), history.clone()));
    }
    let here = ages.history.is_none() || history.is_some();
    let kept = |days: Option<u32>| days.map_or("for ever".to_owned(), |days| format!("{days} days"));
    // There a standby lets go of nothing.
    let counts = if plain.database().is_some_and(|database| database.yugabyte) {
        "the leader's counts"
    } else {
        "the shortest counts for the journal, and the leader's for the rest"
    };
    tracing::info!(
        journal = kept(Some(ages.journal)),
        history = if here { kept(ages.history) } else { "does not apply here: no OSTRO_HISTORY_URL".to_owned() },
        audit = kept(ages.audit),
        "how long data is kept: where servers differ, {counts}"
    );
    if !here {
        tracing::warn!(
            "OSTRO_KEEP_HISTORY_DAYS is set and OSTRO_HISTORY_URL is not: while this server leads, no old runs leave the \
             history"
        );
    }
    let address = setting("OSTRO_ADDRESS", &format!("http://{listen}"));
    let node = node::Node {
        url: Some(url),
        shard,
        holder,
        address: address.clone(),
        plain: plain.clone(),
        snapshots: Duration::from_secs(snapshots.max(1)),
        keep: keep.clone(),
    };
    let (reads, read_inbox) = mpsc::channel(READS);
    let hub = Arc::new(hub::Hub::new(reads));
    let (stop, stopping) = watch::channel(false);
    let mut node = tokio::spawn({
        let hub = hub.clone();
        async move { node::run(node, &hub, read_inbox, stopping).await }
    });

    let gateway = gateway::Gateway { store: plain, hub: hub.clone(), keep };
    let service = ControlServer::new(gateway.clone()).max_decoding_message_size(MAX_MESSAGE_BYTES);
    let (end, ended) = watch::channel(false);
    let end_of = |mut ended: watch::Receiver<bool>| async move { node::stopped(&mut ended).await };
    // Keepalives find out about agents that vanished without closing their connection.
    let mut builder = Server::builder()
        .http2_keepalive_interval(Some(Duration::from_secs(10)))
        .http2_keepalive_timeout(Some(Duration::from_secs(10)));
    let service = identity::asked(callers.clone(), Routes::new(service));
    let control = builder.add_routes(service).serve_with_shutdown(listen, end_of(ended.clone()));
    let control = async { control.await.with_context(|| format!("OSTRO_LISTEN {listen}")) };
    let console = async {
        // Without a console this waits for nothing, and the other server goes on alone.
        let Some((listen, dir, hosts)) = console else { return Ok(()) };
        let whom = match &browsers {
            Some(_) => "who signs in or has a token",
            None if callers.are_asked() => "who has a token",
            None => "whoever reaches it",
        };
        tracing::info!(%listen, ?hosts, "the console is open to {whom}");
        let pages = console::Pages::new(gateway, address, history, storage).presenting(own_token);
        let router = console::router(pages, dir, hosts, callers.with_browsers(browsers));
        // tonic's server closes a connection over HTTP/1.1 that has been idle for 30 s, so none stays open for good.
        let server = builder.clone().accept_http1(true).add_routes(router.into());
        let served = server.serve_with_shutdown(listen, end_of(ended)).await;
        served.with_context(|| format!("OSTRO_CONSOLE_LISTEN {listen}"))
    };
    let server = async { tokio::try_join!(control, console) };
    tokio::pin!(server);
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        result = &mut server => return result.map(drop),
        result = tokio::signal::ctrl_c() => result?,
        _ = terminate.recv() => {}
        // A node that no longer follows or leads would serve as a gateway for ever: let the supervisor restart it.
        ended = &mut node => bail!("the node's task ended: {ended:?}"),
    }
    // A leader commits what it decided, releases its effects and the lease, so that a standby takes over at once.
    stop.send_replace(true);
    if tokio::time::timeout(GRACE, &mut node).await.is_err() {
        tracing::warn!("the node did not stop within {GRACE:?}");
    }
    // Ends the agents' streams, which never end by themselves.
    hub.set_leader(None);
    end.send_replace(true);
    if tokio::time::timeout(GRACE, server).await.is_err() {
        tracing::warn!("requests were still open after {GRACE:?}");
    }
    Ok(())
}

/// A setting whose value need not be whole text: what is wrong in it is not to be taken for one that is not set.
fn given(name: &str) -> Option<String> {
    std::env::var_os(name).map(|value| value.to_string_lossy().into_owned())
}

/// Warns of those settings of a way that was not chosen that are there.
fn warn_unused(names: impl Iterator<Item = &'static str>, chosen: &str) {
    let unused: Vec<_> = names.filter(|name| std::env::var_os(name).is_some()).collect();
    if !unused.is_empty() {
        tracing::warn!("set and not used, as {chosen}: {}", unused.join(", "));
    }
}

/// With the service that decides in place of the roles, if the settings choose one. `http` is what this
/// server asks others with, if that is there already.
async fn deciding(access: Access, callers: &Callers, http: Option<Client>) -> anyhow::Result<Access> {
    let way = given("OSTRO_AUTHZ").unwrap_or_else(|| "roles".into());
    ensure!(["roles", "webhook"].contains(&&*way), "OSTRO_AUTHZ is one of roles or webhook");
    if way == "roles" {
        warn_unused(Decider::SETTINGS.into_iter(), "OSTRO_AUTHZ is roles");
        return Ok(access);
    }
    ensure!(
        callers.are_asked(),
        "OSTRO_AUTHZ=webhook needs OSTRO_TOKENS or OSTRO_AUTH: a server that asks nobody who calls has no caller to ask \
         the service about"
    );
    let http = http.map_or_else(client, Ok)?;
    Ok(access.or_by(Decider::from(given, http).await?))
}

/// What asks other services over HTTPS.
fn client() -> anyhow::Result<Client> {
    let bundle = std::env::var_os("OSTRO_CA_FILE").map(PathBuf::from);
    let http = Client::new(bundle.as_deref()).context("OSTRO_CA_FILE")?;
    let roots = http.system_roots();
    if roots.taken == 0 && bundle.is_none() {
        tracing::warn!(
            "no root certificate is trusted, so no https:// request succeeds: the system has none, and OSTRO_CA_FILE is \
             not set"
        );
    } else {
        tracing::info!(certificates = roots.taken, "the system's root certificates are trusted");
    }
    if let Some(first) = roots.faults.first() {
        tracing::warn!(
            faults = roots.faults.len(),
            "some of the system's root certificates could not be read: {first}"
        );
    }
    Ok(http)
}

/// How callers are told apart, and what asks another service about them, if one is asked. An empty `OSTRO_TOKENS` is a
/// file that is not there, and not a wish to ask nobody.
async fn callers() -> anyhow::Result<(Callers, Option<Client>)> {
    // Set, and nothing or misspelt, it is no wish to ask nobody either.
    let way = given("OSTRO_AUTH").unwrap_or_else(|| "none".into());
    ensure!(["none", "oidc", "webhook"].contains(&&*way), "OSTRO_AUTH is one of none, oidc or webhook");
    let file = std::env::var_os("OSTRO_TOKENS");
    ensure!(
        file.is_none() || !asks_nobody(),
        "OSTRO_TOKENS and OSTRO_NO_AUTH=yes contradict each other: set one of them"
    );
    ensure!(
        way == "none" || !asks_nobody(),
        "OSTRO_AUTH={way} and OSTRO_NO_AUTH=yes contradict each other: set one of them"
    );
    let callers = match file {
        None => Callers::default(),
        // Without the file's name, which may be a token that was put there by mistake.
        Some(file) => Callers::from_file(file.into()).await.context("OSTRO_TOKENS")?,
    };
    let others =
        [("oidc", &Oidc::SETTINGS[..]), ("webhook", &Webhook::SETTINGS)].into_iter().filter(|(of, _)| *of != way);
    warn_unused(others.flat_map(|(_, names)| names).copied(), &format!("OSTRO_AUTH is {way}"));
    if way == "none" {
        return Ok((callers, None));
    }
    if !callers.are_asked() {
        let seen = if way == "webhook" { ", and those that they present are sent to the sign-in service" } else { "" };
        tracing::warn!(
            "OSTRO_AUTH={way} without OSTRO_TOKENS: no token proves a server or an agent, so a standby can pass no change \
             on to the leader and no agent can attach{seen}"
        );
    }
    let http = client()?;
    let sign_in = match &*way {
        "oidc" => SignIn::Oidc(Oidc::from(given, http.clone()).await?),
        _ => SignIn::Webhook(Webhook::from(given, http.clone()).await?),
    };
    let callers = callers.or_by(sign_in);
    if way == "oidc" && callers.web().is_none() {
        warn_unused(Web::SETTINGS.into_iter(), &format!("{} is not set", oidc::CLIENT));
    }
    Ok((callers, Some(http)))
}

/// What signs people in at a console that answers to `hosts`, if the settings say so and there is anybody it could be.
/// `None` for `hosts`: no console.
async fn browsers(callers: &Callers, hosts: Option<&[String]>) -> anyhow::Result<Option<Browsers>> {
    let without = match hosts {
        _ if given(signin::KEY_FILE).is_none() => {
            ensure!(
                callers.web().is_none(),
                "{} signs people in at the console and needs {}, a file of a key for their sessions",
                oidc::CLIENT,
                signin::KEY_FILE
            );
            format!("{} is not set", signin::KEY_FILE)
        }
        _ if !callers.are_asked() => "this server asks nobody who calls".into(),
        None => "OSTRO_CONSOLE_LISTEN is not set".into(),
        Some(_) if callers.web().is_none() && !callers.have_a_file() => {
            format!("nobody can sign in at the console without {} or OSTRO_TOKENS", oidc::CLIENT)
        }
        Some(hosts) => return Ok(Some(Browsers::from(given, hosts).await?)),
    };
    warn_unused(Browsers::SETTINGS.into_iter(), &without);
    Ok(None)
}

fn asks_nobody() -> bool {
    setting("OSTRO_NO_AUTH", "") == "yes"
}

/// An address to listen on.
fn address(listen: &str, callers: &Callers) -> anyhow::Result<SocketAddr> {
    let listen: SocketAddr = listen.parse()?;
    ensure!(
        listen.ip().is_loopback() || callers.are_asked() || asks_nobody(),
        "others than this machine reach {listen}, so it needs OSTRO_NO_AUTH=yes, which leaves it open to all of them, \
         OSTRO_TOKENS, a file of who may call, or OSTRO_AUTH, a way to sign in"
    );
    Ok(listen)
}

/// What this process presents to a server.
fn own_token() -> OwnToken {
    OwnToken::from(|name| std::env::var(name).ok())
}

/// Where the console listens, the app's directory, and the hosts a browser may name. `None`: no console.
fn console_settings(callers: &Callers) -> anyhow::Result<Option<(SocketAddr, PathBuf, Vec<String>)>> {
    let Some(listen) = std::env::var_os("OSTRO_CONSOLE_LISTEN") else { return Ok(None) };
    let listen = address(&listen.to_string_lossy(), callers).context("OSTRO_CONSOLE_LISTEN")?;
    let dir = PathBuf::from(std::env::var_os("OSTRO_CONSOLE_DIR").context("OSTRO_CONSOLE_DIR is not set")?);
    if console::read(&dir, "/index.html").is_none() {
        bail!("OSTRO_CONSOLE_DIR: there is no index.html to read in {}", dir.display());
    }
    let port = listen.port();
    let hosts = setting("OSTRO_CONSOLE_HOSTS", &format!("localhost:{port},127.0.0.1:{port},[::1]:{port}"));
    let hosts: Vec<_> = hosts.split(',').map(|host| host.trim().to_owned()).filter(|host| !host.is_empty()).collect();
    if hosts.is_empty() {
        bail!("OSTRO_CONSOLE_HOSTS names no host");
    }
    Ok(Some((listen, dir, hosts)))
}

fn setting(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

/// The object store of the `OSTRO_S3_*` settings, if they are set.
fn storage() -> anyhow::Result<Option<Storage>> {
    Storage::from(|name| std::env::var(name).ok()).map_err(anyhow::Error::msg)
}

/// The bytes of the file at `path`; of a longer one than `most`, one byte more, which is enough to know it whatever its
/// size is by now. `None` for what is not a file: it could go on for ever, or never begin, so it is not opened.
fn read_at_most(path: &Path, most: usize) -> std::io::Result<Option<Vec<u8>>> {
    if !std::fs::metadata(path)?.is_file() {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)?.take(most as u64 + 1).read_to_end(&mut bytes)?;
    Ok(Some(bytes))
}

/// Stores the packed code that the image of the description names, which `compile` wrote beside it, under its digest.
/// A flow of any other image has none. Its tasks could not start without it, so whatever keeps it from the store is an
/// error, and the flow is not registered.
async fn publish_code(file: &str, ir_json: &str) -> anyhow::Result<()> {
    // The image alone, so that this says nothing of any other flow: the server that registers it does.
    let ir = serde_json::from_str::<serde_json::Value>(ir_json).unwrap_or_default();
    if !ir["image"].as_str().is_some_and(|image| image.starts_with("code:")) {
        return Ok(());
    }
    let flow = wire::flow(ir_json)?;
    let digest = code_digest(&flow.ir().image).context("its image names no digest")?;
    let storage = storage()?.context("the storage settings (OSTRO_S3_*) are not set")?;
    let path = Path::new(file).with_file_name("code").join(format!("{digest}.zip"));
    let shown = path.display();
    let code = match read_at_most(&path, MOST_CODE_BYTES) {
        Ok(code) => code.with_context(|| format!("{shown} is not a file"))?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => bail!("no file {shown}"),
        Err(error) => return Err(error).with_context(|| shown.to_string()),
    };
    ensure!(code.len() <= MOST_CODE_BYTES, "{shown} is more than {MOST_CODE_BYTES} bytes");
    ensure!(sha256(&code) == digest, "{shown} is not what was compiled, its SHA-256 is not its name: compile again");
    // Read, not only looked for: publishing again repairs an object that was damaged, also one that is longer now.
    let key = code_key(digest);
    let there = match storage.get(&key, code.len(), SystemTime::now()).await {
        Err(fault) if fault == longer_than(code.len()) => None,
        answered => answered?,
    };
    if there.as_ref() != Some(&code) {
        let size = code.len();
        let stored = storage.put(&key, code, SystemTime::now()).await;
        stored.with_context(|| format!("cannot store its {size} bytes"))?;
    }
    Ok(())
}

/// Stores the source of each Python task of the description that was read from `file`, which `compile` wrote beside it,
/// under its hash. It runs before the flow is registered: a version is not there while what it could show is not.
async fn publish_source(file: &str, ir_json: &str) -> anyhow::Result<()> {
    let Some(storage) = storage()? else {
        eprintln!("source is not published: the storage settings (OSTRO_S3_*) are not set");
        return Ok(());
    };
    let flow = wire::flow(ir_json).with_context(|| file.to_string())?;
    let directory = Path::new(file).with_file_name("source");
    let mut seen = HashSet::new();
    for task in flow.tasks().iter().filter(|task| task.kind == Kind::Python && seen.insert(&task.code_hash)) {
        let (id, hash) = (&task.id, &task.code_hash);
        let not_published = |why: String| eprintln!("task `{id}`: {why}, so its source is not published");
        // Before it becomes part of a path.
        if !is_sha256(hash) {
            not_published("its code_hash is not a SHA-256".into());
            continue;
        }
        let path = directory.join(format!("{hash}.py"));
        let shown = path.display();
        let most = console::MOST_SOURCE_BYTES;
        let text = match read_at_most(&path, most) {
            Ok(text) => text.with_context(|| format!("task `{id}`: {shown} is not a file"))?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                not_published(format!("no file {shown}"));
                continue;
            }
            Err(error) => return Err(error).with_context(|| shown.to_string()),
        };
        if text.len() > most {
            not_published(format!("the text of its function is more than {most} bytes"));
            continue;
        }
        ensure!(
            sha256(&text) == *hash,
            "task `{id}`: {shown} is not what was compiled, its SHA-256 is not its name: compile again"
        );
        let key = console::source_key(hash);
        let stored = async {
            if !storage.exists(&key, SystemTime::now()).await? {
                storage.put(&key, text, SystemTime::now()).await?;
            }
            Ok::<_, ostro_blob::Fault>(())
        };
        stored.await.with_context(|| format!("cannot publish the source of task `{id}`"))?;
    }
    Ok(())
}

fn is_unimplemented(error: &anyhow::Error) -> bool {
    error.downcast_ref::<tonic::Status>().is_some_and(|status| status.code() == tonic::Code::Unimplemented)
}

/// Whether the node refused before it did anything, and another one may not: it does not lead, or cannot tell yet what
/// the caller may do.
fn did_nothing(status: &tonic::Status) -> bool {
    ostro_proto::is_standby(status) || status.metadata().contains_key(ostro_proto::ROLES_UNREAD)
}

/// Whether to go on to the next node after this answer. What only reads, and what any node answers that can, does nothing
/// at one that cannot, and then that has no mark to say so.
fn next(command: &str, status: &tonic::Status) -> bool {
    did_nothing(status) || (matches!(command, "leader" | "audit") && status.code() == tonic::Code::Unavailable)
}

/// A client of the server at this address, once that itself has answered anything at all. A server that is cut off refuses
/// nothing and answers nothing, and the system may wait for it for minutes. The call that the command is for has no limit
/// of its own, as a leader may need long for it, and whoever gave it up would not know what came of it. So another one
/// goes first, which changes nothing and takes no server long.
async fn reach(server: &str, bearer: Bearer) -> anyhow::Result<ControlClient<InterceptedService<Channel, Bearer>>> {
    let reached = async {
        let channel = Endpoint::from_shared(server.to_owned())?.connect().await?;
        let mut client = ControlClient::with_interceptor(channel, bearer);
        match client.leader(proto::LeaderRequest {}).await {
            // No server sent this: the connection itself failed, as behind a proxy whose server is gone.
            Err(status) if std::error::Error::source(&status).is_some() => Err(status.into()),
            _ => anyhow::Ok(client), // a refusal is an answer too
        }
    };
    let reached = tokio::time::timeout(REACHED, reached).await;
    reached.with_context(|| format!("{server} gave no answer within {REACHED:?}"))?.with_context(|| server.to_owned())
}

/// Tries every node, because only the leader accepts changes.
async fn control(command: &str, arguments: &[&str]) -> anyhow::Result<()> {
    // Once, before any node is asked: after a standby's refusal the command is sent again. The description is read once
    // too: were it compiled again meanwhile, a flow would be registered whose code was not stored.
    let ir_json;
    let mut arguments = arguments.to_vec();
    if let ("put-flow", [file]) = (command, &arguments[..]) {
        ir_json = std::fs::read_to_string(file).with_context(|| file.to_string())?;
        publish_code(file, &ir_json).await.with_context(|| format!("cannot publish the code of {file}"))?;
        publish_source(file, &ir_json).await?;
        arguments = vec![&ir_json];
    }
    let bearer = own_token().bearer().map_err(anyhow::Error::msg)?;
    let servers = setting("OSTRO_SERVERS", "http://127.0.0.1:7400");
    // What builds from before do not have.
    let lacks = match command {
        "pause" | "resume" => Some("pause a schedule"),
        "audit" => Some("say who did what"),
        "cleanup" => Some("remove old data on request"),
        "put-role" | "delete-role" | "grant" | "revoke" | "access" | "whoami" => Some("say who may do what"),
        _ => None,
    };
    let (mut last, mut older) = (None, false);
    for server in servers.split(',') {
        let client = match reach(server, bearer.clone()).await {
            Ok(client) => client,
            Err(error) => {
                last = Some(error);
                continue;
            }
        };
        match ask(client, command, &arguments).await {
            Err(error) if error.downcast_ref::<tonic::Status>().is_some_and(|status| next(command, status)) => {
                last = Some(error);
            }
            // A build from before the call answers so, with no words, leading or not: the next one may lead.
            Err(error) if lacks.is_some() && is_unimplemented(&error) => older = true,
            result => return result,
        }
    }
    if let Some(lacks) = lacks.filter(|_| older) {
        bail!("the leader runs an older build, which cannot {lacks}");
    }
    Err(last.unwrap_or_else(|| anyhow::anyhow!("OSTRO_SERVERS is empty")))
}

/// What says who may do what at a server that says this of it. One of an older build says nothing, and goes by roles.
fn decided_by(said: &str) -> &str {
    if said.is_empty() { "roles" } else { said }
}

/// The text with every character that a reader does not see written out.
fn seen(text: &str) -> String {
    let shown = |one: char| if identity::unseen(one) { one.escape_unicode().to_string() } else { one.into() };
    text.chars().map(shown).collect()
}

fn audit_request(mut filters: &[&str]) -> anyhow::Result<proto::GetAuditRequest> {
    let mut request = proto::GetAuditRequest::default();
    while let [name, value, rest @ ..] = filters {
        let text = Some((*value).to_owned());
        match *name {
            "--actor" => request.actor = text,
            "--action" => request.action = text,
            "--target" => request.target = text,
            "--since" => {
                let at: jiff::Timestamp = value.parse().context("--since is a time as 2027-01-31T09:00:00Z")?;
                request.since_ms = Some(at.as_millisecond());
            }
            "--limit" => request.limit = Some(value.parse().context("--limit is a number")?),
            "--before" => {
                let place = value.split_once('-').and_then(|(at, id)| Some((at.parse().ok()?, id.parse().ok()?)));
                let (at_ms, id) = place.context("--before is what the last line of an answer says")?;
                request.before = Some(proto::AuditPlace { at_ms, id });
            }
            _ => bail!(USAGE),
        }
        filters = rest;
    }
    ensure!(filters.is_empty(), USAGE);
    Ok(request)
}

fn cleanup_request(mut flags: &[&str]) -> anyhow::Result<proto::CleanupRequest> {
    let mut request = proto::CleanupRequest::default();
    loop {
        flags = match flags {
            [] => return Ok(request),
            ["--dry-run", rest @ ..] => {
                request.dry_run = true;
                rest
            }
            [name, days, rest @ ..] => {
                let field = match *name {
                    "--journal-days" => &mut request.journal_days,
                    "--history-days" => &mut request.history_days,
                    "--audit-days" => &mut request.audit_days,
                    _ => bail!(USAGE),
                };
                *field = Some(days.parse().with_context(|| format!("{name} is a number of days"))?);
                rest
            }
            _ => bail!(USAGE),
        };
    }
}

/// A line of what became of one kind, counted in `of`.
fn cleaned(kind: &str, of: &str, dry: bool, went: &proto::Cleaned) -> String {
    let proto::Cleaned { days, removed, waiting, more, stopped } = went;
    let days = days.map_or("for ever".to_owned(), |days| format!("{days} days"));
    let mut columns = vec![kind.to_owned(), days];
    columns.push(format!("{removed} {of} {}", if dry { "would go" } else { "removed" }));
    if *waiting > 0 {
        columns.push(format!("{waiting} {of} wait for a snapshot or an archive"));
    }
    if *more {
        columns.push("more".into());
    }
    if !stopped.is_empty() {
        columns.push(format!("stopped: {stopped}"));
    }
    columns.join("\t")
}

#[expect(clippy::print_stdout, reason = "this is a command line")]
async fn ask(
    mut client: ControlClient<InterceptedService<Channel, Bearer>>,
    command: &str,
    arguments: &[&str],
) -> anyhow::Result<()> {
    match (command, arguments) {
        // The description itself, not its file.
        ("put-flow", [ir_json]) => {
            client.put_flow(proto::PutFlowRequest { ir_json: (*ir_json).into() }).await?;
        }
        ("deactivate", [flow]) => drop(client.deactivate(proto::DeactivateRequest { flow: (*flow).into() }).await?),
        ("pause" | "resume", [flow]) => {
            let request = proto::SetPausedRequest { flow: (*flow).into(), paused: command == "pause" };
            client.set_paused(request).await?;
        }
        ("set-limit", [name, capacity]) => {
            let request = proto::SetLimitRequest { name: (*name).into(), capacity: capacity.parse()? };
            client.set_limit(request).await?;
        }
        ("trigger", [flow, key, rest @ ..]) if rest.len() < 2 => {
            let params_json = rest.first().copied().unwrap_or_default().to_owned();
            let request = proto::TriggerRequest { flow: (*flow).into(), key: (*key).into(), params_json };
            let reply = client.trigger(request).await?.into_inner();
            println!("{}\t{}", reply.run, if reply.existed { "existed" } else { "created" });
        }
        ("cancel", [run]) => drop(client.cancel(proto::CancelRequest { run: run.parse()? }).await?),
        ("get-run", [run]) => {
            let reply = client.get_run(proto::GetRunRequest { run: run.parse()? }).await?.into_inner();
            println!("{}\t{}\t{}", reply.state, reply.flow, reply.key);
            for task in reply.tasks {
                println!("{}\t{}\t{}", task.id, task.state, task.attempts);
            }
        }
        ("agent-gone", [agent]) => {
            client.agent_gone(proto::AgentGoneRequest { agent: (*agent).into() }).await?;
        }
        ("enable-feature", [name]) => {
            client.enable_feature(proto::EnableFeatureRequest { name: (*name).into() }).await?;
        }
        ("leader", []) => {
            let reply = client.leader(proto::LeaderRequest {}).await?.into_inner();
            match reply.epoch {
                Some(epoch) => println!("{epoch}\t{}", reply.address),
                None => println!("nobody leads"),
            }
        }
        ("put-role", [name, permissions @ ..]) if !permissions.is_empty() => {
            let permissions = permissions.iter().map(|&permission| permission.into()).collect();
            client.put_role(proto::PutRoleRequest { name: (*name).into(), permissions }).await?;
        }
        ("delete-role", [name]) => drop(client.delete_role(proto::DeleteRoleRequest { name: (*name).into() }).await?),
        ("grant", [subject, role]) => {
            client.grant(proto::GrantRequest { subject: (*subject).into(), role: (*role).into() }).await?;
        }
        ("revoke", [subject, role]) => {
            client.revoke(proto::RevokeRequest { subject: (*subject).into(), role: (*role).into() }).await?;
        }
        ("access", []) => {
            let access = client.get_access(proto::GetAccessRequest {}).await?.into_inner();
            for role in access.roles {
                let origin = if role.built_in { "built in" } else { "made" };
                println!("role\t{}\t{origin}\t{}", role.name, role.permissions.join(", "));
            }
            for grant in access.grants {
                println!("grant\t{}\t{}", grant.subject, grant.role);
            }
            println!("OSTRO_ADMINS\t{} there\nchanges\t{}", access.admins, access.version);
            println!("decided by\t{}", decided_by(&access.decided_by));
        }
        ("audit", filters) => {
            let audit = client.get_audit(audit_request(filters)?).await?.into_inner();
            for row in &audit.rows {
                let at = jiff::Timestamp::from_millisecond(row.at_ms)?;
                // As it was written, but that a name cannot make a line or a column of its own.
                let texts = [&row.actor, &row.proven, &row.via, &row.action, &row.target, &row.details_json];
                println!("{}\t{at:.3}\t{}", row.id, texts.map(|text| seen(text)).join("\t"));
            }
            if let Some(last) = audit.rows.last().filter(|_| audit.more) {
                println!("more\t--before {}-{}", last.at_ms, last.id);
            }
        }
        ("cleanup", flags) => {
            let request = cleanup_request(flags)?;
            let (dry, mut stopped) = (request.dry_run, false);
            let proto::CleanupReply { journal, history, audit } = client.cleanup(request).await?.into_inner();
            for (kind, of, went) in
                [("journal", "days", journal), ("history", "runs", history), ("audit", "days", audit)]
            {
                let went = went.unwrap_or_default();
                stopped |= !went.stopped.is_empty();
                println!("{}", cleaned(kind, of, dry, &went));
            }
            ensure!(!stopped, "not everything that is old could go: the lines with `stopped` say why");
        }
        ("whoami", []) => {
            let mine = client.get_my_access(proto::GetMyAccessRequest {}).await?.into_inner();
            println!("name\t{}\nproven\t{}\ngroups\t{}", mine.name, mine.proven, mine.groups.join(", "));
            println!("roles\t{}\npermissions\t{}", mine.roles.join(", "), mine.permissions.join(", "));
            println!("decided by\t{}", decided_by(&mine.decided_by));
        }
        _ => bail!(USAGE),
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub mod tests {
    use std::sync::Mutex;

    use super::*;

    /// The URL of a service on this machine that answers each request, given whole, with a status and a body.
    pub async fn service<F>(answer: impl Fn(String) -> F + Clone + Send + 'static) -> String
    where
        F: Future<Output = (u16, String)> + Send,
    {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let answer = answer.clone();
                tokio::spawn(async move {
                    let (mut request, mut whole) = (Vec::new(), false);
                    while !whole && stream.read_buf(&mut request).await.is_ok_and(|read| read > 0) {
                        let text = String::from_utf8_lossy(&request);
                        whole = text.split_once("\r\n\r\n").is_some_and(|(head, body)| {
                            let length = head.lines().find_map(|line| line.strip_prefix("content-length: "));
                            body.len() >= length.map_or(0, |length| length.parse().unwrap())
                        });
                    }
                    let (status, body) = answer(String::from_utf8(request).unwrap()).await;
                    let head = format!("HTTP/1.1 {status} So\r\ncontent-length: {}\r\n\r\n", body.len());
                    drop(stream.write_all((head + &body).as_bytes()).await); // it may have been given up
                });
            }
        });
        url
    }

    /// A file with a secret, which nobody else may read. Removed when dropped.
    pub struct Secret(PathBuf);

    impl Secret {
        pub fn new(name: &str, secret: &[u8]) -> Self {
            use std::io::Write as _;
            use std::os::unix::fs::OpenOptionsExt as _;
            let file = Self(std::env::temp_dir().join(format!("ostro_secret_{name}_{}", std::process::id())));
            let mut open = std::fs::OpenOptions::new();
            open.write(true).create(true).truncate(true).mode(0o600).open(&file.0).unwrap().write_all(secret).unwrap();
            file
        }

        pub fn path(&self) -> &str {
            self.0.to_str().unwrap()
        }
    }

    impl Drop for Secret {
        fn drop(&mut self) {
            drop(std::fs::remove_file(&self.0));
        }
    }

    /// What was logged.
    #[derive(Clone, Default)]
    pub struct Log(pub Arc<Mutex<Vec<u8>>>);

    impl Log {
        pub fn subscriber(&self, filter: &str) -> impl tracing::Subscriber + Send + Sync + use<> {
            let writer = self.clone();
            let filter = tracing_subscriber::EnvFilter::new(filter);
            tracing_subscriber::fmt().with_env_filter(filter).with_writer(move || writer.clone()).finish()
        }
    }

    impl std::io::Write for Log {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// What sqlx says of a database URL whose `password` is misspelt, under this filter.
    fn said(filter: &str) -> String {
        let log = Log::default();
        tracing::subscriber::with_default(log.subscriber(filter), || {
            History::new("postgres://someone@db.test/d?passwort=made-up", 0).unwrap();
        });
        let bytes = log.0.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    #[tokio::test]
    async fn a_password_under_a_misspelt_key_is_not_logged() {
        assert!(said("warn").contains("made-up"), "sqlx no longer logs it, and the filter needs no word on it");
        assert_eq!(said(LOGGED), "");
    }
}
