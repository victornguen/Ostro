//! Answers the Execution API calls of the Task SDK on localhost, in place of an Airflow server.
//!
//! What a task reports stays here until its process is gone, because the SDK goes on writing XComs after it has
//! reported the final state. Calls this does not know fail the task, so nothing is silently wrong. They get 400 and not
//! 501, which the SDK would repeat for some seconds first.

use std::collections::{BTreeMap, HashMap};
use std::error::Error;
use std::io::{ErrorKind, Read};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use jiff::Timestamp;
use ostro_proto::control_client::ControlClient;
use ostro_proto::{
    Empty, Failed, FindRunsRequest, FoundRun, GetXComRequest, Reschedule, Skip, Start, Success, TriggerRequest, XCom,
    XComItem,
};
use ostro_proto::{MAX_MESSAGE_BYTES, finished::Outcome};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status};
use tracing::warn;

use crate::host::TaskProcess;

/// Larger values need object storage, which is not built yet.
const MAX_XCOM_BYTES: usize = 64 * 1024;
/// All XComs of an attempt travel in one message.
const MAX_XCOMS_BYTES: usize = MAX_MESSAGE_BYTES / 2;
/// More than a graph can have.
const MAX_SKIPS: usize = 1 << 16;
/// Rendered templates can be long. They are read and dropped.
const MAX_BODY_BYTES: usize = 64 << 20;
const ASK_TIMEOUT: Duration = Duration::from_secs(5);
const ASK_AGAIN: Duration = Duration::from_millis(500);
/// What a node or the network says when another node or a later try may succeed. Every other code is the answer.
const RETRYABLE: [Code; 4] = [Code::Unavailable, Code::Unknown, Code::Cancelled, Code::DeadlineExceeded];

/// What the process of an attempt does: the task itself, or waiting for the trigger it deferred to.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Phase {
    Task,
    Wait,
}

/// What the process of an attempt has reported last.
#[derive(Debug)]
pub enum End {
    Done(Outcome),
    Deferred(Deferred),
}

#[derive(Deserialize, Debug)]
pub struct Deferred {
    pub classpath: String,
    pub trigger_kwargs: Option<Box<RawValue>>,
    pub trigger_timeout: Option<String>,
    next_method: String,
    next_kwargs: Option<Kwargs>,
    /// When the task deferred.
    #[serde(skip, default = "SystemTime::now")]
    pub at: SystemTime,
}

/// Values stay as the SDK wrote them, or large integers and some floats would change.
type Kwargs = BTreeMap<String, Box<RawValue>>;

struct Progress {
    phase: Phase,
    begun: Option<Box<dyn FnOnce() + Send>>,
    /// When the current phase started: its processes are younger.
    entered: SystemTime,
    pid: Option<TaskProcess>,
    end: Option<End>,
    xcoms: BTreeMap<String, String>,
    length: Option<u32>,
    skip: Vec<Skip>,
    /// What the trigger returned, as JSON.
    event: Option<String>,
    resume: Option<(String, Kwargs)>,
    /// When the task started first, as the SDK said it.
    entered_at: Option<String>,
}

pub struct Attempt {
    pub start: Start,
    pub id: String,
    pub token: String,
    stopped: watch::Sender<bool>,
    progress: Mutex<Progress>,
}

impl Attempt {
    fn progress(&self) -> MutexGuard<'_, Progress> {
        self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The SDK ends the task when it hears this in the answer to its next heartbeat.
    pub fn stop(&self) {
        self.stopped.send_replace(true);
    }

    pub fn is_stopped(&self) -> bool {
        *self.stopped.borrow()
    }

    /// The task's own process. It is the leader of a process group.
    pub fn pid(&self) -> Option<TaskProcess> {
        self.progress().pid
    }

    /// Call when the process is gone. Nothing was reported if it was killed.
    pub fn take_end(&self) -> Option<End> {
        let mut progress = self.progress();
        match progress.end.take() {
            // What the task skipped and returned counts as of now: a report of success may come twice, and the wait for
            // a trigger reports a success of its own.
            Some(End::Done(Outcome::Success(_))) if progress.phase == Phase::Task => {
                Some(End::Done(success(&mut progress)))
            }
            end => end,
        }
    }

    pub fn enter(&self, phase: Phase) {
        let mut progress = self.progress();
        progress.phase = phase;
        progress.entered = SystemTime::now();
        progress.pid = None;
    }

    pub fn take_xcoms(&self) -> Vec<XCom> {
        std::mem::take(&mut self.progress().xcoms).into_iter().map(|(key, value)| XCom { key, value }).collect()
    }

    /// Prepares what the task needs to go on after its trigger, or returns the outcome if the trigger decided it.
    pub fn resume(&self, deferred: Deferred) -> anyhow::Result<Option<Outcome>> {
        let mut progress = self.progress();
        let text = progress.event.take().unwrap_or_default();
        let mut found: Kwargs = serde_json::from_str(&text)?;
        if let Some(xcoms) = found.remove("end") {
            let xcoms: Kwargs = serde_json::from_str(xcoms.get())?;
            progress.length = xcoms.get("return_value").and_then(|value| length(value.get()));
            progress.xcoms.extend(xcoms.into_iter().map(|(key, value)| (key, value.get().to_owned())));
            return Ok(Some(success(&mut progress)));
        }
        progress.resume = Some(if let Some(event) = found.remove("event") {
            let mut kwargs = deferred.next_kwargs.unwrap_or_default();
            kwargs.insert("event".into(), event);
            (deferred.next_method, kwargs)
        } else {
            ("__fail__".into(), found) // with `error` and `traceback`, as the SDK expects
        });
        Ok(None)
    }
}

/// As Airflow counts for tasks that are mapped over a value.
fn length(value: &str) -> Option<u32> {
    let count = match serde_json::from_str(value).ok()? {
        Value::Array(items) => items.len(),
        Value::Object(items) => items.len(),
        _ => return None,
    };
    u32::try_from(count).ok()
}

fn success(progress: &mut Progress) -> Outcome {
    Outcome::Success(Success { length: progress.length, skip: std::mem::take(&mut progress.skip) })
}

pub struct Facade {
    pub url: String,
    servers: Vec<ControlClient<Channel>>,
    attempts: Mutex<HashMap<String, Arc<Attempt>>>,
}

impl Facade {
    /// The second value ends if the HTTP server does.
    pub async fn start(servers: &[String]) -> anyhow::Result<(Arc<Self>, JoinHandle<std::io::Result<()>>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let servers = servers.iter().map(|server| {
            let endpoint = Endpoint::from_shared(server.clone())?.connect_timeout(ASK_TIMEOUT).timeout(ASK_TIMEOUT);
            anyhow::Ok(ControlClient::new(endpoint.connect_lazy()).max_decoding_message_size(MAX_MESSAGE_BYTES))
        });
        let facade = Arc::new(Self {
            url: format!("http://{}/execution/", listener.local_addr()?),
            servers: servers.collect::<Result<_, _>>()?,
            attempts: Mutex::default(),
        });
        let router = Router::new().route("/execution/{*path}", any(handle));
        let router = router.layer(DefaultBodyLimit::max(MAX_BODY_BYTES)).with_state(facade.clone());
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        Ok((facade, server))
    }

    fn attempts(&self) -> MutexGuard<'_, HashMap<String, Arc<Attempt>>> {
        self.attempts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `begun` is called when the task's own code is about to run, or at the latest when it has ended.
    pub fn open(&self, start: Start, begun: impl FnOnce() + Send + 'static) -> std::io::Result<Arc<Attempt>> {
        let mut random = [0; 16];
        std::fs::File::open("/dev/urandom")?.read_exact(&mut random)?;
        let digits = format!("{:016x}", start.attempt);
        let attempt = Arc::new(Attempt {
            id: format!("{}-{}-{}-8000-000000000000", &digits[..8], &digits[8..12], &digits[12..]),
            token: random.iter().map(|byte| format!("{byte:02x}")).collect(),
            start,
            stopped: watch::Sender::new(false),
            progress: Mutex::new(Progress {
                phase: Phase::Task,
                begun: Some(Box::new(begun)),
                entered: SystemTime::now(),
                pid: None,
                end: None,
                xcoms: BTreeMap::new(),
                length: None,
                skip: Vec::new(),
                event: None,
                resume: None,
                entered_at: None,
            }),
        });
        self.attempts().insert(attempt.token.clone(), attempt.clone());
        Ok(attempt)
    }

    pub fn close(&self, attempt: &Attempt) {
        self.attempts().remove(&attempt.token);
    }

    /// Asks one node after the other until one answers. The control plane may be away for minutes, and a task that
    /// runs must not notice. `doubtful` tells `ask` that an earlier try may have had an effect.
    async fn ask<T, F>(&self, attempt: &Attempt, ask: impl Fn(ControlClient<Channel>) -> F) -> Result<(T, bool), Status>
    where
        F: Future<Output = Result<tonic::Response<T>, Status>>,
    {
        let mut stopped = attempt.stopped.subscribe();
        let mut doubtful = false;
        let answer = async {
            loop {
                for server in &self.servers {
                    match ask(server.clone()).await {
                        Ok(answer) => return Ok((answer.into_inner(), doubtful)),
                        Err(status) if RETRYABLE.contains(&status.code()) => doubtful |= was_heard(&status),
                        Err(status) => return Err(status),
                    }
                }
                tokio::time::sleep(ASK_AGAIN).await;
            }
        };
        tokio::select! {
            answer = answer => answer,
            _ = stopped.wait_for(|stopped| *stopped) => Err(Status::cancelled("the attempt has to stop")),
        }
    }
}

/// Whether the request may have had an effect although it failed. A core that steps down halfway, a standby and a
/// server that cannot be reached all say `Unavailable`.
fn was_heard(status: &Status) -> bool {
    let mut reason: Option<&dyn Error> = Some(status);
    while let Some(error) = reason {
        if error.downcast_ref::<std::io::Error>().is_some_and(|error| error.kind() == ErrorKind::ConnectionRefused) {
            return false;
        }
        reason = error.source();
    }
    // The words are the fallback for a server that does not mark its refusal yet (`ostro_proto::standby`). Remove them
    // once every server does.
    !(ostro_proto::is_standby(status) || status.message().contains("standby"))
}

type Answer = Result<Response, Response>;

fn reply(status: StatusCode, body: impl Into<String>) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body.into()).into_response()
}

fn refuse(status: StatusCode, reason: &str, message: &str) -> Response {
    reply(status, json!({"detail": {"reason": reason, "message": message}}).to_string())
}

fn not_found(message: &str) -> Response {
    refuse(StatusCode::NOT_FOUND, "not_found", message)
}

fn invalid(error: impl std::fmt::Display) -> Response {
    refuse(StatusCode::BAD_REQUEST, "invalid_request", &error.to_string())
}

fn no_content() -> Response {
    StatusCode::NO_CONTENT.into_response()
}

fn failed(status: &Status) -> Response {
    match status.code() {
        Code::NotFound => not_found(status.message()),
        Code::AlreadyExists => refuse(StatusCode::CONFLICT, "already_exists", status.message()),
        Code::Cancelled => refuse(StatusCode::CONFLICT, "not_running", status.message()),
        _ => invalid(status.message()),
    }
}

/// Parameters that are lists come once for every item.
struct Params(Vec<(String, String)>);

impl Params {
    fn all(&self, name: &str) -> impl Iterator<Item = &String> {
        self.0.iter().filter(move |(key, _)| key == name).map(|(_, value)| value)
    }

    fn get(&self, name: &str) -> Option<&String> {
        self.all(name).next()
    }

    fn dates(&self, name: &str) -> Result<Vec<i64>, Response> {
        self.all(name).map(|date| Ok(date.parse::<Timestamp>().map_err(invalid)?.as_millisecond())).collect()
    }
}

async fn handle(
    State(facade): State<Arc<Facade>>,
    method: Method,
    Path(path): Path<String>,
    Query(params): Query<Vec<(String, String)>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let token = headers.get(header::AUTHORIZATION).and_then(|value| value.to_str().ok()?.strip_prefix("Bearer "));
    let attempt = token.and_then(|token| facade.attempts().get(token).cloned());
    let Some(attempt) = attempt else {
        return refuse(StatusCode::UNAUTHORIZED, "unauthorized", "no such attempt runs here");
    };
    let result = match std::str::from_utf8(&body) {
        Ok(body) => answer(&facade, &attempt, &method, path.trim_matches('/'), &Params(params), body).await,
        Err(error) => Err(invalid(error)),
    };
    result.unwrap_or_else(|refusal| {
        if refusal.status() != StatusCode::NOT_FOUND {
            warn!(attempt = attempt.start.attempt, "{method} {path}: {}", refusal.status());
        }
        refusal
    })
}

async fn answer(
    facade: &Facade,
    attempt: &Attempt,
    method: &Method,
    path: &str,
    params: &Params,
    body: &str,
) -> Answer {
    let segments: Vec<&str> = path.split('/').collect();
    match (method.as_str(), segments.as_slice()) {
        (_, ["task-instances", id, ..]) if *id != attempt.id && !matches!(*id, "count" | "states") => {
            Err(refuse(StatusCode::FORBIDDEN, "forbidden", "this is another task's attempt"))
        }
        ("PATCH", ["task-instances", _, "run"]) => enter(attempt, body),
        ("PATCH", ["task-instances", _, "state"]) => end(attempt, body),
        ("PUT", ["task-instances", _, "heartbeat"]) if attempt.is_stopped() => {
            Err(refuse(StatusCode::CONFLICT, "not_running", "the attempt has to stop"))
        }
        ("PUT", ["task-instances", _, "heartbeat"]) => Ok(no_content()),
        ("PUT", ["task-instances", _, "rtif"]) => {
            begin(&mut attempt.progress()); // the last call before the task's code
            Ok(reply(StatusCode::CREATED, r#"{"message":"Rendered task instance fields successfully set"}"#))
        }
        ("PATCH", ["task-instances", _, "rendered-map-index"]) => Ok(no_content()),
        ("PATCH", ["task-instances", _, "skip-downstream"]) => skip_downstream(attempt, body),
        // Nobody can deactivate an asset here. Their events are dropped, see `end`.
        ("GET", ["task-instances", _, "validate-inlets-and-outlets"]) => {
            Ok(reply(StatusCode::OK, r#"{"inactive_assets":[]}"#))
        }
        ("GET", ["task-reschedules", _, "start_date"]) => {
            let first = attempt.start.try_started_at.filter(|_| attempt.start.reschedules > 0);
            Ok(reply(StatusCode::OK, json!(time(first)?).to_string()))
        }
        // The SDK has looked into the environment and its configured secrets backends before it asks here.
        ("GET", ["connections" | "variables", ..]) => Err(not_found("no such connection or variable")),
        ("GET" | "HEAD" | "POST" | "DELETE", ["xcoms", dag_id, run_key, task_id, key @ ..]) if !key.is_empty() => {
            let source = Source { dag_id, run_key, task_id };
            xcom(facade, attempt, method, source, key, params, body).await
        }
        ("POST", ["dag-runs", dag_id, run_key]) => trigger(facade, attempt, dag_id, run_key, body).await,
        ("GET", ["task-instances", _, "previous-successful-dagrun"]) => {
            let run = attempt.start.run.as_ref().ok_or_else(|| invalid("the core sent no run"))?;
            let mut found = Vec::new();
            if run.logical_at.is_some() {
                let (dag_id, before) = (run.dag_id.clone(), run.logical_at);
                let ask = FindRunsRequest { dag_id, before, state: "success".into(), ..Default::default() };
                found = find_runs(facade, attempt, ask).await?;
            }
            let all = found.pop().map_or_else(|| Ok(json!({})), |run| describe(&run))?;
            let fields = ["data_interval_start", "data_interval_end", "start_date", "end_date"];
            let previous: serde_json::Map<_, _> = fields
                .map(|field| (field.to_owned(), all.get(field).cloned().unwrap_or_default()))
                .into_iter()
                .collect();
            Ok(reply(StatusCode::OK, Value::Object(previous).to_string()))
        }
        ("GET", ["task-instances", "count"]) => {
            let states: Vec<&String> = params.all("states").collect();
            let wanted = |state: Option<&str>| states.iter().any(|wanted| *wanted == state.unwrap_or("null"));
            let found = find_tasks(facade, attempt, params).await?;
            let count = found.iter().filter(|(_, _, state)| states.is_empty() || wanted(*state)).count();
            Ok(reply(StatusCode::OK, count.to_string()))
        }
        ("GET", ["task-instances", "states"]) => {
            let mut states: BTreeMap<String, BTreeMap<String, Option<&str>>> = BTreeMap::new();
            for (run_key, task, state) in find_tasks(facade, attempt, params).await? {
                states.entry(run_key).or_default().insert(task, state);
            }
            Ok(reply(StatusCode::OK, json!({"task_states": states}).to_string()))
        }
        ("GET", ["dag-runs", "count"]) => {
            let states: Vec<&String> = params.all("states").collect();
            let found = find_runs(facade, attempt, selected(params, false)?).await?;
            let count = found.iter().filter(|run| states.is_empty() || states.contains(&&run.state)).count();
            Ok(reply(StatusCode::OK, count.to_string()))
        }
        ("GET", ["dag-runs", "previous"]) => {
            let ask = FindRunsRequest {
                dag_id: params.get("dag_id").cloned().unwrap_or_default(),
                before: params.dates("logical_date")?.pop(),
                state: params.get("state").cloned().unwrap_or_default(),
                ..Default::default()
            };
            let run = find_runs(facade, attempt, ask).await?.pop();
            Ok(reply(StatusCode::OK, run.map(|run| describe(&run)).transpose()?.unwrap_or_default().to_string()))
        }
        ("GET", ["dag-runs", dag_id, run_key, rest @ ..]) if matches!(rest, [] | ["state"]) => {
            let run_keys = vec![(*run_key).to_owned()];
            let ask = FindRunsRequest { dag_id: (*dag_id).into(), run_keys, ..Default::default() };
            let run = find_runs(facade, attempt, ask).await?.pop().ok_or_else(|| not_found("no such run"))?;
            let answer = if rest.is_empty() { describe(&run)? } else { json!({"state": run.state}) };
            Ok(reply(StatusCode::OK, answer.to_string()))
        }
        _ => Err(refuse(
            StatusCode::BAD_REQUEST,
            "not_implemented",
            &format!("Ostro does not support this call: {method} {path}"),
        )),
    }
}

async fn find_runs(facade: &Facade, attempt: &Attempt, ask: FindRunsRequest) -> Result<Vec<FoundRun>, Response> {
    let found = facade.ask(attempt, |mut server| {
        let ask = ask.clone();
        async move { server.find_runs(ask).await }
    });
    Ok(found.await.map_err(|status| failed(&status))?.0.runs)
}

/// The runs that a query for counts or states is about.
fn selected(params: &Params, with_tasks: bool) -> Result<FindRunsRequest, Response> {
    Ok(FindRunsRequest {
        dag_id: params.get("dag_id").cloned().unwrap_or_default(),
        logical_at: params.dates("logical_dates")?,
        run_keys: params.all("run_ids").cloned().collect(),
        with_tasks,
        ..Default::default()
    })
}

/// Run key, name and state of tasks, as Airflow calls them. `None` is the state of a task that nothing has happened to.
async fn find_tasks(
    facade: &Facade,
    attempt: &Attempt,
    params: &Params,
) -> Result<Vec<(String, String, Option<&'static str>)>, Response> {
    if params.get("task_group_id").is_some() {
        let message = "Ostro does not know task groups, only tasks (external_task_group_id)";
        return Err(refuse(StatusCode::BAD_REQUEST, "not_implemented", message));
    }
    let map = params.get("map_index").map(|map| map.parse::<i32>().map_err(invalid)).transpose()?;
    let ids: Vec<&String> = params.all("task_ids").collect();
    let mut found = Vec::new();
    for run in find_runs(facade, attempt, selected(params, true)?).await? {
        let run_key = run.run.map(|run| run.run_key).unwrap_or_default();
        for task in run.tasks {
            let wanted = (ids.is_empty() || ids.contains(&&task.task_id)) && map.is_none_or(|map| map == task.map);
            let state = match task.state.as_str() {
                "expanded" => continue, // Airflow only has the instances
                "waiting" => None,
                "ready" => Some("scheduled"),
                "sleeping" => Some("up_for_retry"), // or up_for_reschedule, the journal does not tell
                "running" => Some("running"),
                "success" => Some("success"),
                "failed" => Some("failed"),
                "skipped" => Some("skipped"),
                "upstream_failed" => Some("upstream_failed"),
                other => return Err(invalid(format!("unknown state {other}"))),
            };
            if wanted {
                let name = if task.map < 0 { task.task_id } else { format!("{}_{}", task.task_id, task.map) };
                found.push((run_key.clone(), name, state));
            }
        }
    }
    Ok(found)
}

/// A run as Airflow's API shows it.
fn describe(found: &FoundRun) -> Result<Value, Response> {
    let run = found.run.as_ref().ok_or_else(|| invalid("the server sent no run"))?;
    let conf: Value = serde_json::from_str(&run.conf_json).map_err(invalid)?;
    Ok(json!({
        "dag_id": run.dag_id, "run_id": run.run_key, "logical_date": time(run.logical_at)?,
        "data_interval_start": time(run.interval_start)?, "data_interval_end": time(run.interval_end)?,
        "run_after": time(Some(run.run_after))?, "start_date": time(Some(run.started_at))?,
        "end_date": time(found.finished_at)?, "run_type": if run.manual { "manual" } else { "scheduled" },
        "state": found.state, "conf": conf, "consumed_asset_events": [], "partition_key": null,
    }))
}

fn time(ms: Option<i64>) -> Result<Option<String>, Response> {
    ms.map(|ms| Ok(Timestamp::from_millisecond(ms).map_err(invalid)?.to_string())).transpose()
}

fn begin(progress: &mut Progress) {
    if progress.phase == Phase::Task
        && let Some(begun) = progress.begun.take()
    {
        begun();
    }
}

fn enter(attempt: &Attempt, body: &str) -> Answer {
    #[derive(Deserialize)]
    struct Enter {
        pid: i32,
        start_date: String,
    }
    #[derive(Serialize)]
    struct Context<'a> {
        #[serde(flatten)]
        context: Value,
        next_method: Option<&'a str>,
        next_kwargs: Option<&'a Kwargs>,
    }
    let Enter { pid, start_date } = serde_json::from_str(body).map_err(invalid)?;
    if attempt.is_stopped() {
        return Err(refuse(StatusCode::CONFLICT, "not_running", "the attempt has to stop"));
    }
    let start = &attempt.start;
    let run = start.run.as_ref().ok_or_else(|| invalid("the core sent no run"))?;
    let dag_run = describe(&FoundRun { run: Some(run.clone()), state: "running".into(), ..Default::default() })?;
    let mut progress = attempt.progress();
    progress.pid = Some(TaskProcess { pid, born_after: progress.entered, born_before: SystemTime::now() });
    let entered_at = progress.entered_at.get_or_insert(start_date).clone();
    let resume = progress.resume.as_ref().filter(|_| progress.phase == Phase::Task);
    let context = json!({
        "dag_run": dag_run,
        "task_reschedule_count": start.reschedules,
        "max_tries": start.max_tries,
        "should_retry": start.try_number <= start.max_tries,
        // Nothing to clear: XComs of earlier attempts never reach this one.
        "xcom_keys_to_clear": [],
        "start_date": resume.is_some().then_some(entered_at),
    });
    let (next_method, next_kwargs) = resume.map(|(method, kwargs)| (method.as_str(), kwargs)).unzip();
    let context = serde_json::to_string(&Context { context, next_method, next_kwargs }).map_err(invalid)?;
    Ok(reply(StatusCode::OK, context))
}

fn end(attempt: &Attempt, body: &str) -> Answer {
    #[derive(Deserialize)]
    struct Report {
        state: String,
        retry_delay_seconds: Option<f64>,
        reschedule_date: Option<Timestamp>,
        outlet_events: Option<Vec<Value>>,
    }
    let report: Report = serde_json::from_str(body).map_err(invalid)?;
    let mut progress = attempt.progress();
    begin(&mut progress);
    let outcome = match report.state.as_str() {
        "success" => {
            if report.outlet_events.is_some_and(|events| !events.is_empty()) {
                warn!(attempt = attempt.start.attempt, "asset events are not supported and get lost");
            }
            Outcome::Success(Success::default()) // see `take_end`
        }
        "skipped" => Outcome::Skipped(Empty {}),
        "failed" => Outcome::Failed(Failed { retry: false, delay_ms: None }),
        "up_for_retry" => {
            #[expect(clippy::cast_possible_truncation)] // saturates, and the core limits it
            let delay_ms = report.retry_delay_seconds.map(|seconds| (seconds * 1000.0) as i64);
            Outcome::Failed(Failed { retry: true, delay_ms })
        }
        "up_for_reschedule" => {
            let at = report.reschedule_date.ok_or_else(|| invalid("reschedule_date is missing"))?;
            Outcome::Reschedule(Reschedule { at: at.as_millisecond() })
        }
        "deferred" if progress.phase == Phase::Task => {
            progress.end = Some(End::Deferred(serde_json::from_str(body).map_err(invalid)?));
            return Ok(no_content());
        }
        // The answer to a heartbeat told it to stop, and it did.
        "server_terminated" => Outcome::Lost(Empty {}),
        other => {
            let message = format!("Ostro does not support the state {other}");
            return Err(refuse(StatusCode::BAD_REQUEST, "not_implemented", &message));
        }
    };
    progress.end = Some(End::Done(outcome));
    Ok(no_content())
}

fn skip_downstream(attempt: &Attempt, body: &str) -> Answer {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Task {
        Plain(String),
        Mapped(String, i32),
    }
    #[derive(Deserialize)]
    struct Tasks {
        tasks: Vec<Task>,
    }
    let Tasks { tasks } = serde_json::from_str(body).map_err(invalid)?;
    let mut progress = attempt.progress();
    if progress.skip.len() + tasks.len() > MAX_SKIPS {
        return Err(refuse(StatusCode::PAYLOAD_TOO_LARGE, "too_large", "too many tasks to skip"));
    }
    progress.skip.extend(tasks.into_iter().map(|task| match task {
        Task::Plain(task_id) => Skip { task_id, map: -1 },
        Task::Mapped(task_id, map) => Skip { task_id, map },
    }));
    Ok(no_content())
}

#[derive(Clone, Copy)]
struct Source<'a> {
    dag_id: &'a str,
    run_key: &'a str,
    task_id: &'a str,
}

async fn xcom(
    facade: &Facade,
    attempt: &Attempt,
    method: &Method,
    source: Source<'_>,
    key: &[&str],
    params: &Params,
    body: &str,
) -> Answer {
    let number = |name: &str| params.get(name).map(|text| text.parse::<i64>().map_err(invalid)).transpose();
    let start = &attempt.start;
    let own_map = start.key.map_or(-1, |key| key.map);
    let own = start.task_id == source.task_id
        && start.run.as_ref().is_some_and(|run| run.dag_id == source.dag_id && run.run_key == source.run_key);
    if params.get("include_prior_dates").is_some_and(|value| value.eq_ignore_ascii_case("true")) {
        let message = "Ostro does not support XComs of earlier runs (include_prior_dates)";
        return Err(refuse(StatusCode::BAD_REQUEST, "not_implemented", message));
    }
    let (key, part) = match key {
        [key @ .., "item", index] if !key.is_empty() => (key, Part::Item(index.parse().map_err(invalid)?)),
        [key @ .., "slice"] if !key.is_empty() => (key, Part::Slice),
        key if method == Method::HEAD => (key, Part::Count),
        key => (key, Part::One(number("map_index")?.unwrap_or(-1))),
    };
    let key = key.join("/");
    if matches!(*method, Method::POST | Method::DELETE) {
        if !own || number("map_index")?.unwrap_or(-1) != i64::from(own_map) {
            return Err(refuse(StatusCode::FORBIDDEN, "forbidden", "a task can only change its own XComs"));
        }
        let mut progress = attempt.progress();
        if method == Method::DELETE {
            progress.xcoms.remove(&key);
            return Ok(reply(StatusCode::OK, r#"{"message":"XCom deleted"}"#));
        }
        serde_json::from_str::<&RawValue>(body).map_err(invalid)?;
        let total: usize = progress.xcoms.iter().map(|(key, value)| key.len() + value.len()).sum();
        if body.len() > MAX_XCOM_BYTES || total + key.len() + body.len() > MAX_XCOMS_BYTES {
            let message = format!("XCom {key} has {} bytes: values over 64 KiB are not supported yet", body.len());
            return Err(refuse(StatusCode::PAYLOAD_TOO_LARGE, "too_large", &message));
        }
        if progress.phase == Phase::Wait {
            if key == "return_value" {
                progress.event = Some(body.into());
            }
        } else {
            if let Some(length) = number("mapped_length")? {
                progress.length = Some(u32::try_from(length).map_err(invalid)?);
            }
            progress.xcoms.insert(key, body.into());
        }
        return Ok(reply(StatusCode::CREATED, r#"{"message":"XCom successfully set"}"#));
    }

    let map = if let Part::One(map) = part { Some(i32::try_from(map).map_err(invalid)?) } else { None };
    let mine = if own { attempt.progress().xcoms.get(&key).cloned() } else { None };
    let mut items = Vec::new();
    if mine.is_none() || map != Some(own_map) {
        let ask = GetXComRequest {
            dag_id: source.dag_id.into(),
            run_key: source.run_key.into(),
            task_id: source.task_id.into(),
            key: key.clone(),
            map,
        };
        let found = facade.ask(attempt, |mut server| {
            let ask = ask.clone();
            async move { server.get_x_com(ask).await }
        });
        items = found.await.map_err(|status| failed(&status))?.0.items;
    }
    if own {
        items.retain(|item| item.map != own_map); // left by an earlier attempt
        let visible = mine.filter(|_| map.is_none_or(|map| map == own_map));
        items.extend(visible.map(|value| XComItem { map: own_map, value }));
        items.sort_by_key(|item| item.map);
    }
    let missing = || not_found(&format!("XCom {key} of task {} not found", source.task_id));
    match part {
        Part::One(_) => {
            let value = &items.first().ok_or_else(missing)?.value;
            Ok(reply(StatusCode::OK, format!(r#"{{"key":{},"value":{value}}}"#, json!(key))))
        }
        Part::Item(index) => {
            let count = i64::try_from(items.len()).map_err(invalid)?;
            let index = if index < 0 { index + count } else { index };
            let item = usize::try_from(index).ok().and_then(|index| items.get(index));
            Ok(reply(StatusCode::OK, item.ok_or_else(missing)?.value.clone()))
        }
        Part::Slice => {
            let chosen = slice(items.len(), number("start")?, number("stop")?, number("step")?);
            let values: Vec<_> =
                chosen.into_iter().filter_map(|index| Some(items.get(index)?.value.as_str())).collect();
            Ok(reply(StatusCode::OK, format!("[{}]", values.join(","))))
        }
        Part::Count => {
            let range = format!("map_indexes {}", items.len());
            Ok((StatusCode::OK, [(header::CONTENT_RANGE, range)]).into_response())
        }
    }
}

enum Part {
    One(i64),
    Item(i64),
    Slice,
    Count,
}

/// The positions that Python's `sequence[start:stop:step]` selects.
fn slice(len: usize, start: Option<i64>, stop: Option<i64>, step: Option<i64>) -> Vec<usize> {
    let len = i64::try_from(len).unwrap_or(i64::MAX);
    let step = step.filter(|step| *step != 0).unwrap_or(1);
    let (low, high) = if step > 0 { (0, len) } else { (-1, len - 1) };
    let clamp = |at: i64| (if at < 0 { at.saturating_add(len) } else { at }).clamp(low, high);
    let (first, last) = if step > 0 { (low, high) } else { (high, low) };
    let (mut at, stop) = (start.map_or(first, clamp), stop.map_or(last, clamp));
    let mut chosen = Vec::new();
    while if step > 0 { at < stop } else { at > stop } {
        chosen.extend(usize::try_from(at));
        at = at.saturating_add(step);
    }
    chosen
}

async fn trigger(facade: &Facade, attempt: &Attempt, dag_id: &str, run_key: &str, body: &str) -> Answer {
    #[derive(Deserialize)]
    struct Trigger {
        logical_date: Option<Timestamp>,
        conf: Option<Box<RawValue>>,
        run_after: Option<Timestamp>,
    }
    // `reset_dag_run` needs nothing here: if the run exists, the SDK asks for the reset in a call of its own.
    let Trigger { logical_date, conf, run_after } = serde_json::from_str(body).map_err(invalid)?;
    if run_after.is_some() {
        let message = "Ostro cannot trigger a run for later (run_after)";
        return Err(refuse(StatusCode::BAD_REQUEST, "not_implemented", message));
    }
    let ask = TriggerRequest {
        dag_id: dag_id.into(),
        run_key: run_key.into(),
        logical_at: logical_date.map(Timestamp::as_millisecond),
        conf_json: conf.filter(|conf| conf.get() != "null").map(|conf| conf.get().to_owned()).unwrap_or_default(),
    };
    let answer = facade.ask(attempt, |mut server| {
        let ask = ask.clone();
        async move { server.trigger(ask).await }
    });
    let (answer, doubtful) = answer.await.map_err(|status| failed(&status))?;
    // If an earlier try got no answer, the run that exists is most likely the one it created.
    if answer.created || doubtful {
        return Ok(no_content());
    }
    let message = format!("A run of {dag_id} with id {run_key} exists already");
    Err(refuse(StatusCode::CONFLICT, "already_exists", &message))
}

#[cfg(test)]
mod asking;
#[cfg(test)]
pub mod replay;

#[cfg(test)]
mod tests {
    use super::slice;

    #[test]
    fn slices_select_what_python_selects() {
        type Case = (usize, Option<i64>, Option<i64>, Option<i64>, &'static [usize]);
        let cases: &[Case] = &[
            (4, None, None, None, &[0, 1, 2, 3]),
            (4, Some(1), Some(3), None, &[1, 2]),
            (4, Some(-2), None, None, &[2, 3]),
            (4, None, Some(-1), Some(2), &[0, 2]),
            (4, None, None, Some(-1), &[3, 2, 1, 0]),
            (4, Some(9), Some(0), Some(-2), &[3, 1]),
            (4, Some(-9), Some(9), None, &[0, 1, 2, 3]),
            (4, Some(3), Some(1), None, &[]),
            (0, None, None, Some(-1), &[]),
        ];
        for (len, start, stop, step, expected) in cases {
            assert_eq!(slice(*len, *start, *stop, *step), *expected, "{len} [{start:?}:{stop:?}:{step:?}]");
        }
    }
}
