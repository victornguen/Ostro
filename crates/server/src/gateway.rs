//! Turns requests into commands for the core and answers reads from the journal.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;

use ostro_core::graph::{Dag, Graph};
use ostro_core::model::{AttemptId, Effect, Event, Outcome, PoolRow, RunId};
use ostro_core::schedule::TIMES;
use ostro_proto::control_server::Control;
use ostro_proto::{self as proto, from_agent::Message};
use ostro_store::{MOST_RUNS, RunFilter, Store, StoreError, XCom};
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};
use tracing::{error, info, warn};

use crate::hub::{Command, Hub};
use crate::wire;

/// Messages an agent may leave unread before it is cut off.
const UNREAD: usize = 10_000;

pub struct Gateway {
    pub store: Store,
    pub hub: Arc<Hub>,
}

type Answer<T> = Result<Response<T>, Status>;

impl Gateway {
    /// Returns once the core has committed the change.
    async fn ask(
        &self,
        command: impl FnOnce(oneshot::Sender<Result<bool, Status>>) -> Command,
    ) -> Result<bool, Status> {
        let (reply, answer) = oneshot::channel();
        let stepped_down = |_| Status::unavailable("the core stepped down; the change may or may not be stored");
        self.hub.leader()?.send(command(reply)).await.map_err(|_| stepped_down(()))?;
        answer.await.map_err(|_| stepped_down(()))?
    }

    async fn tell(&self, event: Event) -> Answer<proto::Done> {
        self.ask(|reply| Command::Event { event, xcoms: Vec::new(), reply: Some(reply) }).await?;
        Ok(Response::new(proto::Done {}))
    }
}

#[tonic::async_trait]
impl Control for Gateway {
    type AttachStream = Pin<Box<dyn Stream<Item = Result<proto::ToAgent, Status>> + Send>>;

    async fn attach(&self, request: Request<Streaming<proto::FromAgent>>) -> Answer<Self::AttachStream> {
        self.hub.leader()?; // before waiting for Hello
        let mut inbound = request.into_inner();
        let first = inbound.message().await?.and_then(|first| first.message);
        let Some(Message::Hello(hello)) = first else {
            return Err(Status::invalid_argument("the first message must be Hello"));
        };
        let worker = hello.worker.clone();
        wire::check_name("worker", &worker)?;
        let (outbound, messages) = mpsc::channel(UNREAD);
        // Weak, so that the stream ends when the hub lets go of it.
        let failed = outbound.downgrade();
        let (session, core) = self.hub.open(&worker, outbound)?;
        info!(worker, "connected");
        let hub = self.hub.clone();
        tokio::spawn(async move {
            let mut message = Some(Message::Hello(hello));
            loop {
                match message.map(|message| command(&worker, message)) {
                    Some(Ok(command)) => {
                        if core.send(command).await.is_err() {
                            break; // this node is no longer the active one
                        }
                    }
                    // Not answering, or ending the stream, would only make the agent send it again, for ever.
                    Some(Err(Some(attempt))) => {
                        let (_, answer) = wire::to_agent(Effect::Rejected { worker: worker.clone(), attempt });
                        if let Some(outbound) = failed.upgrade() {
                            drop(outbound.send(Ok(answer)).await);
                        }
                    }
                    Some(Err(None)) => {}
                    None => warn!(worker, "ignored a message of a kind this version does not know"),
                }
                // A broken stream and one that ended mean the same: the worker may still be running tasks.
                message = match inbound.next().await {
                    Some(Ok(next)) => next.message,
                    Some(Err(_)) | None => break,
                };
            }
            if hub.close(&worker, session) {
                info!(worker, "connection lost");
                drop(core.send(Event::WorkerCut { worker }.into()).await);
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(messages))))
    }

    async fn get_x_com(&self, request: Request<proto::GetXComRequest>) -> Answer<proto::GetXComReply> {
        let ask = request.into_inner();
        let found = self.store.xcoms(&ask.dag_id, &ask.run_key, &ask.task_id, &ask.key, ask.map).await.map_err(hide)?;
        let items = found.into_iter().map(|(map, value)| proto::XComItem { map, value }).collect();
        Ok(Response::new(proto::GetXComReply { items }))
    }

    async fn find_runs(&self, request: Request<proto::FindRunsRequest>) -> Answer<proto::FindRunsReply> {
        let proto::FindRunsRequest { dag_id, logical_at, run_keys, before, state, with_tasks } = request.into_inner();
        if logical_at.is_empty() && run_keys.is_empty() && before.is_none() {
            return Err(Status::invalid_argument("say which runs"));
        }
        if !logical_at.iter().chain(&before).all(|at| TIMES.contains(at)) {
            return Err(Status::invalid_argument("a date is out of range"));
        }
        let filter = RunFilter { logical_at, run_keys, before, state };
        let found = self.store.find_runs(&dag_id, &filter).await.map_err(hide)?;
        if found.len() >= MOST_RUNS {
            return Err(Status::out_of_range("too many runs match"));
        }
        let mut tasks: HashMap<RunId, Vec<proto::TaskStatus>> = HashMap::new();
        if with_tasks {
            let ids: Vec<RunId> = found.iter().map(|row| row.id).collect();
            for task in self.store.tasks_of(&ids).await.map_err(hide)? {
                tasks.entry(task.key.run).or_default().push(proto::TaskStatus {
                    task_id: task.task_id,
                    map: task.key.map,
                    state: task.state,
                    try_number: task.try_number,
                });
            }
        }
        let runs = found.into_iter().map(|row| proto::FoundRun {
            state: wire::run_state(row.state).into(),
            finished_at: row.finished_at,
            tasks: tasks.remove(&row.id).unwrap_or_default(),
            run: Some(wire::to_run(row)),
        });
        Ok(Response::new(proto::FindRunsReply { runs: runs.collect() }))
    }

    async fn put_dag(&self, request: Request<proto::PutDagRequest>) -> Answer<proto::Done> {
        let ask = request.into_inner();
        wire::check_name("version", &ask.version)?;
        wire::check_json("graph", &ask.graph_json)?;
        let invalid = |reason: String| Status::invalid_argument(format!("invalid graph: {reason}"));
        let graph: Graph = serde_json::from_str(&ask.graph_json).map_err(|e| invalid(e.to_string()))?;
        wire::check_name("DAG id", &graph.dag_id)?;
        let dag = Dag::new(graph, ask.version).map_err(|e| invalid(e.to_string()))?;
        self.tell(Event::PutDag(Arc::new(dag))).await
    }

    async fn pause_dag(&self, request: Request<proto::PauseDagRequest>) -> Answer<proto::Done> {
        let proto::PauseDagRequest { dag_id, paused } = request.into_inner();
        self.tell(Event::PauseDag { dag_id, paused }).await
    }

    async fn set_pool(&self, request: Request<proto::SetPoolRequest>) -> Answer<proto::Done> {
        let proto::SetPoolRequest { name, slots } = request.into_inner();
        wire::check_name("pool", &name)?;
        self.tell(Event::PutPool(PoolRow { name, slots })).await
    }

    async fn trigger(&self, request: Request<proto::TriggerRequest>) -> Answer<proto::TriggerReply> {
        let proto::TriggerRequest { dag_id, run_key, logical_at, conf_json } = request.into_inner();
        wire::check_name("run key", &run_key)?;
        wire::check_json("conf", &conf_json)?;
        if logical_at.is_some_and(|at| !TIMES.contains(&at)) {
            return Err(Status::invalid_argument("the logical date is out of range"));
        }
        let conf = if conf_json.is_empty() { Ok(serde_json::json!({})) } else { serde_json::from_str(&conf_json) };
        let conf: serde_json::Value = conf.map_err(|e| Status::invalid_argument(format!("conf: {e}")))?;
        if !conf.is_object() {
            return Err(Status::invalid_argument("conf must be a JSON object"));
        }
        let created = self.ask(|reply| Command::Trigger { dag_id, run_key, logical_at, conf, reply }).await?;
        Ok(Response::new(proto::TriggerReply { created }))
    }

    async fn worker_gone(&self, request: Request<proto::WorkerGoneRequest>) -> Answer<proto::Done> {
        self.tell(Event::WorkerGone { worker: request.into_inner().worker }).await
    }
}

/// The command for the core, or else the attempt to reject, if anything waits for an answer: the core cannot use the
/// message.
fn command(worker: &str, message: Message) -> Result<Command, Option<AttemptId>> {
    let worker = worker.to_owned();
    Ok(match message {
        Message::Hello(hello) => {
            let proto::Hello { group, capacity, seq, known, .. } = hello;
            Event::WorkerUp { worker, group, capacity, seq, known }.into()
        }
        Message::Heartbeat(heartbeat) => Event::Heartbeat { worker, seq: heartbeat.seq }.into(),
        Message::Gone(gone) => Event::WorkerGone { worker: gone.worker }.into(),
        Message::Started(started) => match wire::from_key(started.key) {
            Ok(key) => Event::Started { key, attempt: started.attempt }.into(),
            Err(status) => {
                warn!(worker, attempt = started.attempt, "ignored a start: {}", status.message());
                return Err(None); // nothing waits for an answer
            }
        },
        Message::Finished(finished) => {
            let attempt = finished.attempt;
            let key = match wire::from_key(finished.key) {
                Ok(key) => key,
                Err(status) => {
                    // No task to fail. The agent forgets the result, and the attempt is lost when its lease runs out.
                    warn!(worker, attempt, "rejected a result: {}", status.message());
                    return Err(Some(attempt));
                }
            };
            let (outcome, xcoms) = match wire::check_xcoms(&finished.xcoms).and(wire::from_outcome(finished.outcome)) {
                Ok(outcome) => (outcome, finished.xcoms),
                Err(status) => {
                    warn!(worker, attempt, "counted as failed: {}", status.message());
                    (Outcome::Failed { retry: true, delay_ms: None }, Vec::new())
                }
            };
            let xcoms = xcoms.into_iter();
            let xcoms = xcoms.map(|xcom| XCom { task: key, key: xcom.key, attempt, value: xcom.value }).collect();
            Command::Event { event: Event::Finished { worker, key, attempt, outcome }, xcoms, reply: None }
        }
    })
}

/// Details of a database error stay in the log.
#[expect(clippy::needless_pass_by_value)]
fn hide(reason: StoreError) -> Status {
    error!("{reason}");
    Status::unavailable("the journal cannot be read")
}
