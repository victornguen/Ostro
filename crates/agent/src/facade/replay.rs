//! The exchanges that `python/tests/test_task_sdk.py` recorded from the real Task SDK, replayed against the facade.

use std::path::PathBuf;
use std::sync::Arc;

use axum::body::{Bytes, to_bytes};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use ostro_proto::{Run, Start, TaskKey, XComItem};
use serde_json::{Value, json};

use super::{Attempt, Facade, MAX_SKIPS, MAX_XCOM_BYTES, MAX_XCOMS_BYTES, handle};
use crate::testing::Core;

/// 2026-01-01T00:00:00Z, the time of the recorded run.
const WHEN: i64 = 1_767_225_600_000;
/// Tasks that read what others wrote come after them.
const FIRST: [&str; 6] = ["produce", "consume", "items", "each-0", "each-1", "total"];
/// Connections and variables come from the worker's environment, which the SDK asks first (ADR 0005). The recorder
/// had no environment and answered them itself.
const BY_DESIGN: [&str; 2] = ["connections/crm", "variables/region"];

pub fn start(task_id: &str, map: i32, attempt: i64, max_tries: u32) -> Start {
    let run = Run {
        dag_id: "probe".into(),
        version: "v1".into(),
        run_key: "manual__1".into(),
        manual: true,
        logical_at: Some(WHEN),
        interval_start: Some(WHEN),
        interval_end: Some(WHEN),
        run_after: WHEN,
        started_at: WHEN,
        conf_json: "{}".into(),
    };
    Start {
        key: Some(TaskKey { run: 1, task: 0, map }),
        attempt,
        task_id: task_id.into(),
        file: "probe.py".into(),
        try_number: 1,
        max_tries,
        run: Some(run),
        ..Start::default()
    }
}

pub struct Reply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: String,
}

/// Calls the facade as the SDK does, without HTTP.
pub async fn call(
    facade: &Arc<Facade>,
    token: &str,
    method: &str,
    path: &str,
    query: &[(&str, &str)],
    body: &str,
) -> Reply {
    let mut headers = HeaderMap::new();
    headers.insert(header::AUTHORIZATION, format!("Bearer {token}").parse().unwrap());
    let query = query.iter().map(|(name, value)| ((*name).to_owned(), (*value).to_owned())).collect();
    let path = Path(path.trim_start_matches("/execution/").to_owned());
    let body = Bytes::from(body.to_owned());
    let response = handle(State(facade.clone()), method.parse().unwrap(), path, Query(query), headers, body).await;
    let (status, headers) = (response.status(), response.headers().clone());
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    Reply { status, headers, body: String::from_utf8(body.to_vec()).unwrap() }
}

/// Whether `found` has everything that `wanted` has. The facade may say more than the recorder did.
fn contains(found: &Value, wanted: &Value) -> bool {
    match (found, wanted) {
        (Value::Object(found), Value::Object(wanted)) => {
            wanted.iter().all(|(key, value)| found.get(key).is_some_and(|found| contains(found, value)))
        }
        _ => found == wanted,
    }
}

fn fixtures() -> Vec<(String, Vec<Value>)> {
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let mut all: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            let name = path.file_stem().unwrap().to_str().unwrap().to_owned();
            (name, serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap())
        })
        .collect();
    all.sort_by_key(|(name, _)| (FIRST.iter().position(|first| first == name).unwrap_or(FIRST.len()), name.clone()));
    all
}

/// Opens an attempt of the task that a fixture recorded.
fn open(facade: &Facade, name: &str, number: i64, exchanges: &[Value]) -> Arc<Attempt> {
    let (task_id, map) = match name.rsplit_once('-') {
        Some((task_id, map)) => (task_id, map.parse().unwrap()),
        None => (name, -1),
    };
    let max_tries = exchanges[0]["response"]["body"]["max_tries"].as_u64().unwrap();
    facade.open(start(task_id, map, number, u32::try_from(max_tries).unwrap()), || {}).unwrap()
}

#[tokio::test]
async fn the_facade_answers_as_recorded() {
    let core = Core::start().await;
    let facade = Facade::start(std::slice::from_ref(&core.address)).await.unwrap().0;
    let (mut differences, mut by_design) = (Vec::new(), Vec::new());
    let fixtures = fixtures();
    assert_eq!(fixtures.len(), 15, "every recorded exchange is replayed");
    for (number, (name, exchanges)) in (1..).zip(&fixtures) {
        let attempt = open(&facade, name, number, exchanges);
        for exchange in exchanges {
            let (request, recorded) = (&exchange["request"], &exchange["response"]);
            let path = request["path"].as_str().unwrap().replace("/TI/", &format!("/{}/", attempt.id));
            let query: Vec<(&str, &str)> = request["query"]
                .as_array()
                .unwrap()
                .iter()
                .map(|pair| (pair[0].as_str().unwrap(), pair[1].as_str().unwrap()))
                .collect();
            let body = if request["body"].is_null() { String::new() } else { request["body"].to_string() };
            let method = request["method"].as_str().unwrap();
            let reply = call(&facade, &attempt.token, method, &path, &query, &body).await;
            let what = format!("{name}: {method} {path}");
            let status = recorded["status"].as_u64().unwrap();
            if BY_DESIGN.iter().any(|call| path.ends_with(call)) {
                assert_eq!(reply.status, StatusCode::NOT_FOUND, "{what}");
                by_design.push(what);
                continue;
            }
            if u64::from(reply.status.as_u16()) != status {
                differences.push(format!("{what}: status {} instead of {status}: {}", reply.status, reply.body));
                continue;
            }
            for (header, value) in recorded["headers"].as_object().unwrap() {
                let found = reply.headers.get(header).and_then(|found| found.to_str().ok());
                if found != value.as_str() {
                    differences.push(format!("{what}: header {header} is {found:?} instead of {value}"));
                }
            }
            let wanted = &recorded["body"];
            // An answer to HEAD and one with 204 have no body.
            let found: Value = if reply.body.is_empty() {
                Value::Null
            } else if status == 204 {
                json!(reply.body)
            } else {
                serde_json::from_str(&reply.body).unwrap_or_else(|_| json!(reply.body))
            };
            // A refusal only has to give the same reason.
            let same = if status >= 400 {
                found["detail"]["reason"] == wanted["detail"]["reason"]
            } else {
                contains(&found, wanted)
            };
            if !same {
                differences.push(format!("{what}: answered {found} instead of {wanted}"));
            }
        }
        facade.close(&attempt);
        let task_id = attempt.start.task_id.clone();
        let map = attempt.start.key.unwrap().map;
        for xcom in attempt.take_xcoms() {
            let item = XComItem { map, value: xcom.value };
            core.state().xcoms.entry((task_id.clone(), xcom.key)).or_default().push(item);
        }
    }
    assert_eq!(by_design.len(), 2, "{by_design:?}");
    assert!(differences.is_empty(), "the facade does not answer as recorded:\n{}", differences.join("\n"));
}

#[tokio::test]
async fn a_repeated_report_of_success_keeps_what_the_task_skipped() {
    let core = Core::start().await;
    let facade = Facade::start(std::slice::from_ref(&core.address)).await.unwrap().0;
    let attempt = facade.open(start("branch", -1, 1, 0), || {}).unwrap();
    let token = attempt.token.as_str();
    let path = |what: &str| format!("task-instances/{}/{what}", attempt.id);
    let skip = r#"{"tasks": [["right", -1]]}"#;
    assert_eq!(call(&facade, token, "PATCH", &path("skip-downstream"), &[], skip).await.status, StatusCode::NO_CONTENT);
    let value =
        call(&facade, token, "POST", "xcoms/probe/manual__1/branch/return_value", &[("mapped_length", "2")], "[1, 2]");
    assert_eq!(value.await.status, StatusCode::CREATED);
    for _ in 0..2 {
        let reply = call(&facade, token, "PATCH", &path("state"), &[], r#"{"state": "success"}"#).await;
        assert_eq!(reply.status, StatusCode::NO_CONTENT);
    }
    let Some(super::End::Done(ostro_proto::finished::Outcome::Success(success))) = attempt.take_end() else {
        panic!("no success");
    };
    assert_eq!((success.length, success.skip.len()), (Some(2), 1));
}

#[tokio::test]
async fn the_facade_refuses_what_an_attempt_may_not_do() {
    let core = Core::start().await;
    let facade = Facade::start(std::slice::from_ref(&core.address)).await.unwrap().0;
    let mine = facade.open(start("mine", -1, 1, 0), || {}).unwrap();
    let other = facade.open(start("other", -1, 2, 0), || {}).unwrap();
    let token = mine.token.as_str();
    let heartbeat = |id: &str| format!("task-instances/{id}/heartbeat");
    let refused =
        |reply: Reply| (reply.status, serde_json::from_str::<Value>(&reply.body).unwrap()["detail"]["reason"].clone());

    let reply = call(&facade, "wrong", "PUT", &heartbeat(&mine.id), &[], "{}").await;
    assert_eq!(refused(reply), (StatusCode::UNAUTHORIZED, json!("unauthorized")));
    let reply = call(&facade, token, "PUT", &heartbeat(&other.id), &[], "{}").await;
    assert_eq!(refused(reply), (StatusCode::FORBIDDEN, json!("forbidden")));
    let reply = call(&facade, token, "POST", "xcoms/probe/manual__1/other/return_value", &[], "1").await;
    assert_eq!(refused(reply), (StatusCode::FORBIDDEN, json!("forbidden")));
    let reply =
        call(&facade, token, "POST", "xcoms/probe/manual__1/mine/return_value", &[("map_index", "3")], "1").await;
    assert_eq!(refused(reply), (StatusCode::FORBIDDEN, json!("forbidden")), "another instance of the task");

    let large = json!("x".repeat(MAX_XCOM_BYTES)).to_string();
    let reply = call(&facade, token, "POST", "xcoms/probe/manual__1/mine/large", &[], &large).await;
    assert_eq!(refused(reply), (StatusCode::PAYLOAD_TOO_LARGE, json!("too_large")));
    let value = json!("x".repeat(MAX_XCOM_BYTES - 100)).to_string();
    let mut stored = 0;
    let last = loop {
        let reply = call(&facade, token, "POST", &format!("xcoms/probe/manual__1/mine/k{stored}"), &[], &value).await;
        if reply.status != StatusCode::CREATED {
            break reply;
        }
        stored += 1;
    };
    assert_eq!(refused(last), (StatusCode::PAYLOAD_TOO_LARGE, json!("too_large")));
    assert!(stored * value.len() <= MAX_XCOMS_BYTES && (stored + 1) * value.len() > MAX_XCOMS_BYTES, "{stored}");

    let skip = |count: usize| json!({"tasks": vec!["t"; count]}).to_string();
    let path = format!("task-instances/{}/skip-downstream", mine.id);
    assert_eq!(call(&facade, token, "PATCH", &path, &[], &skip(MAX_SKIPS)).await.status, StatusCode::NO_CONTENT);
    let reply = call(&facade, token, "PATCH", &path, &[], &skip(1)).await;
    assert_eq!(refused(reply), (StatusCode::PAYLOAD_TOO_LARGE, json!("too_large")));

    let reply = call(&facade, token, "GET", "assets/by-name", &[("name", "a")], "").await;
    assert_eq!(refused(reply), (StatusCode::BAD_REQUEST, json!("not_implemented")));
    assert_eq!(core.state().calls, 0, "nothing reached the core");
}
