//! Turns requests and agents' messages into inputs for the leader, and reads into questions for the node.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use ostro_core::leader::Input;
use ostro_core::model::RunId;
use ostro_proto::v2::control_server::Control;
use ostro_proto::v2::{self as proto, from_agent};
use ostro_store::Store;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};
use tracing::{error, info, warn};

use crate::hub::{Answer, Command, Hub, Opened, Read, Reply};
use crate::{identity, wire};

/// Messages an agent may leave unread before it is cut off.
const UNREAD: usize = 10_000;
/// How long a new stream may stay silent before its `Up`: each one holds a task and a connection.
const FIRST: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub struct Gateway {
    /// Not the leader's connection: reads here never hold up a commit.
    pub store: Store,
    pub hub: Arc<Hub>,
}

type Answered<T> = Result<Response<T>, Status>;

fn stepped_down() -> Status {
    Status::unavailable("the leader stepped down; the change may or may not have been made")
}

impl Gateway {
    /// The leader's inbox, or the refusal of a standby that names the leader if it knows one.
    async fn inbox(&self) -> Result<mpsc::Sender<Command>, Status> {
        if let Some((_, inbox)) = self.hub.leader() {
            return Ok(inbox);
        }
        Err(match self.store.leader().await {
            Ok(Some(leader)) => ostro_proto::standby_of(&leader.address),
            _ => ostro_proto::standby(),
        })
    }

    /// Returns once the leader has committed what follows from the input.
    pub async fn decide(&self, input: Input) -> Result<Answer, Status> {
        let inbox = self.inbox().await?;
        let (reply, answer) = oneshot::channel();
        inbox.send(Command { input, reply: Some(reply), session: None }).await.map_err(|_| stepped_down())?;
        answer.await.map_err(|_| stepped_down())?
    }

    async fn done(&self, input: Input) -> Answered<proto::Done> {
        self.decide(input).await?;
        Ok(Response::new(proto::Done {}))
    }

    /// Creates a run, or finds the one that has the key: its id, and whether it was there. No client of a cluster can
    /// name a partition; a caller that does makes it with `scheduled_key` from a due time of the flow's schedule.
    pub async fn create(
        &self,
        flow: String,
        key: String,
        params_json: &str,
        partition: Option<String>,
    ) -> Result<(RunId, bool), Status> {
        wire::check_name("flow", &flow)?;
        wire::check_name("key", &key)?;
        let params = wire::params(params_json)?;
        self.inbox().await?; // a standby need not read anything
        // Keys of runs that finished long ago are only in the store, which the leader does not read. A key that is
        // not there yet is in the leader's state, and the leader prefers that.
        let existing = self.store.find_key(&flow, &key).await.map_err(|error| {
            warn!("cannot read the run keys: {error}");
            Status::unavailable("the journal's database did not answer, and nothing was changed")
        })?;
        match self.decide(Input::Trigger { flow, key, params, existing, partition }).await? {
            Answer::Run { run, existed } => Ok((run, existed)),
            other => Err(unexpected(other)),
        }
    }

    pub async fn read(&self, read: impl FnOnce(Reply) -> Read) -> Result<Answer, Status> {
        let (reply, answer) = oneshot::channel();
        let gone = || Status::unavailable("this server does not follow the journal now, so it cannot answer");
        self.hub.reads.send(read(reply)).await.map_err(|_| gone())?;
        answer.await.map_err(|_| gone())?
    }
}

/// Tells the leader that an agent's stream ended, unless a newer stream of the agent is open by then.
struct Cut {
    hub: Arc<Hub>,
    agent: String,
    session: u64,
    inbox: mpsc::Sender<Command>,
}

impl Drop for Cut {
    fn drop(&mut self) {
        // Drop cannot wait for room in the inbox. Without a runtime the process is ending, and the term with it.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        let (hub, agent, session, inbox) =
            (self.hub.clone(), std::mem::take(&mut self.agent), self.session, self.inbox.clone());
        runtime.spawn(async move {
            if let Ok(room) = inbox.reserve().await
                && hub.cut(&agent, session, room)
            {
                info!(agent, "connection lost");
            }
        });
    }
}

pub fn unexpected(answer: Answer) -> Status {
    error!(?answer, "an answer of the wrong kind");
    Status::internal("an answer of the wrong kind")
}

#[tonic::async_trait]
impl Control for Gateway {
    type AttachStream = Pin<Box<dyn Stream<Item = Result<proto::ToAgent, Status>> + Send>>;

    async fn attach(&self, request: Request<Streaming<proto::FromAgent>>) -> Answered<Self::AttachStream> {
        let caller = identity::caller(&request)?;
        self.inbox().await?; // before waiting for Up
        let mut inbound = request.into_inner();
        let first = timeout(FIRST, inbound.message())
            .await
            .map_err(|_| Status::deadline_exceeded(format!("no first message within {} s", FIRST.as_secs())))??;
        let Some(from_agent::Message::Up(up)) = first.and_then(|first| first.message) else {
            return Err(Status::invalid_argument("the first message must be Up"));
        };
        let (agent, protocol, features) = (up.agent.clone(), up.protocol, up.features.join(" "));
        wire::check_name("agent", &agent)?;
        let first = wire::input(&agent, from_agent::Message::Up(up)).map_err(Status::invalid_argument)?;
        let (outbound, messages) = mpsc::channel(UNREAD);
        let Opened { session, inbox, mut stopped } =
            self.hub.open(&agent, outbound).ok_or_else(ostro_proto::standby)?;
        info!(agent, protocol, features, caller = caller.name, "connected");
        let hub = self.hub.clone();
        tokio::spawn(async move {
            // Also when this task panics or is dropped.
            let _cut = Cut { hub: hub.clone(), agent: agent.clone(), session, inbox: inbox.clone() };
            let mut input = Some(first);
            loop {
                if let Some(input) = input.take() {
                    let Ok(room) = inbox.reserve().await else { break }; // the term ended
                    if !hub.forward(&agent, session, room, input) {
                        break; // a newer stream of the agent took over
                    }
                }
                // A broken stream and one that ended mean the same: the agent may still be running tasks.
                let message = tokio::select! {
                    next = inbound.next() => match next {
                        Some(Ok(next)) => next.message,
                        Some(Err(_)) | None => break,
                    },
                    _ = &mut stopped => break, // the agent did not read, or its connection is gone
                };
                // Answering nothing is the least harm: ending the stream would make the agent send it again.
                match message.map(|message| wire::input(&agent, message)) {
                    Some(Ok(next)) => input = Some(next),
                    Some(Err(reason)) => warn!(agent, "ignored a message: {reason}"),
                    None => warn!(agent, "ignored a message of a kind this version does not know"),
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(messages))))
    }

    async fn put_flow(&self, request: Request<proto::PutFlowRequest>) -> Answered<proto::Done> {
        let flow = wire::flow(&request.into_inner().ir_json)?;
        self.done(Input::PutFlow(flow)).await
    }

    async fn deactivate(&self, request: Request<proto::DeactivateRequest>) -> Answered<proto::Done> {
        let flow = request.into_inner().flow;
        wire::check_name("flow", &flow)?;
        self.done(Input::Deactivate { flow }).await
    }

    async fn set_paused(&self, request: Request<proto::SetPausedRequest>) -> Answered<proto::Done> {
        let proto::SetPausedRequest { flow, paused } = request.into_inner();
        wire::check_name("flow", &flow)?;
        self.done(Input::SetPaused { flow, paused }).await
    }

    async fn set_limit(&self, request: Request<proto::SetLimitRequest>) -> Answered<proto::Done> {
        let proto::SetLimitRequest { name, capacity } = request.into_inner();
        wire::check_name("limit", &name)?;
        self.done(Input::SetLimit { name, capacity }).await
    }

    async fn trigger(&self, request: Request<proto::TriggerRequest>) -> Answered<proto::TriggerReply> {
        let proto::TriggerRequest { flow, key, params_json } = request.into_inner();
        let (run, existed) = self.create(flow, key, &params_json, None).await?;
        Ok(Response::new(proto::TriggerReply { run, existed }))
    }

    async fn cancel(&self, request: Request<proto::CancelRequest>) -> Answered<proto::Done> {
        self.done(Input::Cancel { run: request.into_inner().run }).await
    }

    async fn agent_gone(&self, request: Request<proto::AgentGoneRequest>) -> Answered<proto::Done> {
        let agent = request.into_inner().agent;
        wire::check_name("agent", &agent)?;
        self.done(Input::AgentGone { agent }).await
    }

    async fn enable_feature(&self, request: Request<proto::EnableFeatureRequest>) -> Answered<proto::Done> {
        let name = request.into_inner().name;
        wire::check_name("feature", &name)?;
        self.done(Input::EnableFeature { name }).await
    }

    async fn get_agents(&self, _: Request<proto::GetAgentsRequest>) -> Answered<proto::Agents> {
        self.inbox().await?; // a standby knows none
        match self.read(|reply| Read::Agents { reply }).await? {
            Answer::Agents(agents) => Ok(Response::new(agents)),
            other => Err(unexpected(other)),
        }
    }

    async fn get_run(&self, request: Request<proto::GetRunRequest>) -> Answered<proto::GetRunReply> {
        let run = request.into_inner().run;
        match self.read(|reply| Read::Run { run, reply }).await? {
            Answer::View(Some(view)) => Ok(Response::new(view)),
            Answer::View(None) => Err(Status::not_found(
                "not found: this server does not have that run; where history is kept, the console has the runs that ended",
            )),
            other => Err(unexpected(other)),
        }
    }

    async fn leader(&self, _: Request<proto::LeaderRequest>) -> Answered<proto::LeaderReply> {
        let leader = self.store.leader().await.map_err(|error| {
            warn!("cannot read the lease: {error}");
            Status::unavailable("the lease cannot be read")
        })?;
        Ok(Response::new(proto::LeaderReply {
            epoch: leader.as_ref().map(|leader| leader.epoch),
            address: leader.map(|leader| leader.address).unwrap_or_default(),
        }))
    }

    async fn get_state(&self, _: Request<proto::GetStateRequest>) -> Answered<proto::GetStateReply> {
        match self.read(|reply| Read::State { reply }).await? {
            Answer::State { seq, json } => Ok(Response::new(proto::GetStateReply { seq, state_json: json })),
            other => Err(unexpected(other)),
        }
    }
}
