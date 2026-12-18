//! How the facade asks the control plane: what it repeats, and when it believes that an earlier try had an effect.

use std::time::Duration;

use axum::http::StatusCode;
use ostro_proto::FindRunsRequest;
use tokio::time::timeout;
use tonic::Code;

use super::Facade;
use super::replay::{call, start};
use crate::testing::Core;

#[tokio::test]
async fn an_answer_that_no_retry_can_change_comes_at_once() {
    let core = Core::start().await;
    let facade = Facade::start(std::slice::from_ref(&core.address)).await.unwrap().0;
    let attempt = facade.open(start("t", -1, 1, 0), || {}).unwrap();
    for code in [Code::Internal, Code::PermissionDenied, Code::FailedPrecondition, Code::Unimplemented] {
        core.state().refuse = Some(tonic::Status::new(code, "no"));
        let found =
            facade.ask(&attempt, |mut server| async move { server.find_runs(FindRunsRequest::default()).await });
        let found = timeout(Duration::from_secs(5), found).await;
        assert!(matches!(&found, Ok(Err(status)) if status.code() == code), "{code:?} is repeated");
    }
}

/// A trigger whose run exists: created by an earlier try of the same call, or by somebody else.
async fn trigger_after(refusal: Option<tonic::Status>, servers: &[String], core: &Core) -> StatusCode {
    let facade = Facade::start(servers).await.unwrap().0;
    let attempt = facade.open(start("t", -1, 1, 0), || {}).unwrap();
    core.state().refuse_next.extend(refusal);
    core.state().exists = true;
    let body = r#"{"logical_date": null, "conf": null}"#;
    let reply = call(&facade, &attempt.token, "POST", "dag-runs/other/manual__1", &[], body);
    timeout(Duration::from_secs(10), reply).await.unwrap().status
}

#[tokio::test]
async fn a_run_that_an_earlier_try_may_have_created_counts_as_created() {
    let core = Core::start().await;
    let servers = [core.address.clone()];
    let stepped_down = tonic::Status::unavailable("the core stepped down; the change may or may not be stored");
    assert_eq!(trigger_after(Some(stepped_down), &servers, &core).await, StatusCode::NO_CONTENT);
    assert_eq!(trigger_after(None, &servers, &core).await, StatusCode::CONFLICT);
    // The marker says it, not the words.
    let mut marked = tonic::metadata::MetadataMap::new();
    marked.insert(ostro_proto::STANDBY, "1".parse().unwrap());
    let standby = tonic::Status::with_metadata(Code::Unavailable, "not the active core", marked);
    assert_eq!(trigger_after(Some(standby), &servers, &core).await, StatusCode::CONFLICT);
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let servers = [format!("http://{closed}"), core.address.clone()]; // nobody listens on the first
    assert_eq!(trigger_after(None, &servers, &core).await, StatusCode::CONFLICT);
}
