//! A control plane inside the test process: it answers what the facade asks, and hands each agent stream to the test.

use std::collections::{BTreeMap, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};

use ostro_proto::control_server::{Control, ControlServer};
use ostro_proto::{
    Done, FindRunsReply, FindRunsRequest, FromAgent, GetXComReply, GetXComRequest, PauseDagRequest, PutDagRequest,
    SetPoolRequest, ToAgent, TriggerReply, TriggerRequest, WorkerGoneRequest, XComItem,
};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

/// One agent stream, as the core sees it.
pub struct Link {
    pub from: Streaming<FromAgent>,
    pub to: mpsc::Sender<Result<ToAgent, Status>>,
}

#[derive(Default)]
pub struct State {
    /// By task id and key. Only one run exists.
    pub xcoms: BTreeMap<(String, String), Vec<XComItem>>,
    /// Every call fails with this, if set.
    pub refuse: Option<Status>,
    /// The next calls fail with these, one each.
    pub refuse_next: VecDeque<Status>,
    /// Whether the run that a trigger asks for exists already.
    pub exists: bool,
    pub calls: usize,
}

pub struct Core {
    pub address: String,
    pub state: Arc<Mutex<State>>,
    pub links: mpsc::UnboundedReceiver<Link>,
}

impl Core {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let (accepted, incoming) = mpsc::channel(16);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                if accepted.send(Ok::<_, std::io::Error>(stream)).await.is_err() {
                    return;
                }
            }
        });
        let (links, linked) = mpsc::unbounded_channel();
        let fake = Fake { state: Arc::default(), links };
        let state = fake.state.clone();
        let server = tonic::transport::Server::builder().add_service(ControlServer::new(fake));
        tokio::spawn(server.serve_with_incoming(ReceiverStream::new(incoming)));
        Self { address, state, links: linked }
    }

    pub fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }
}

struct Fake {
    state: Arc<Mutex<State>>,
    links: mpsc::UnboundedSender<Link>,
}

impl Fake {
    fn call(&self) -> Result<MutexGuard<'_, State>, Status> {
        let mut state = self.state.lock().unwrap();
        state.calls += 1;
        match state.refuse_next.pop_front().or_else(|| state.refuse.clone()) {
            Some(refusal) => Err(refusal),
            None => Ok(state),
        }
    }
}

type Answer<T> = Result<Response<T>, Status>;

#[tonic::async_trait]
impl Control for Fake {
    type AttachStream = Pin<Box<dyn Stream<Item = Result<ToAgent, Status>> + Send>>;

    async fn attach(&self, request: Request<Streaming<FromAgent>>) -> Answer<Self::AttachStream> {
        drop(self.call()?);
        let (to, messages) = mpsc::channel(1024);
        self.links.send(Link { from: request.into_inner(), to }).unwrap();
        Ok(Response::new(Box::pin(ReceiverStream::new(messages))))
    }

    async fn get_x_com(&self, request: Request<GetXComRequest>) -> Answer<GetXComReply> {
        let ask = request.into_inner();
        let state = self.call()?;
        let found = state.xcoms.get(&(ask.task_id, ask.key)).cloned().unwrap_or_default();
        let items = found.into_iter().filter(|item| ask.map.is_none_or(|map| map == item.map)).collect();
        Ok(Response::new(GetXComReply { items }))
    }

    async fn find_runs(&self, _: Request<FindRunsRequest>) -> Answer<FindRunsReply> {
        drop(self.call()?);
        Ok(Response::new(FindRunsReply { runs: Vec::new() }))
    }

    async fn put_dag(&self, _: Request<PutDagRequest>) -> Answer<Done> {
        Err(Status::unimplemented("not in tests"))
    }

    async fn pause_dag(&self, _: Request<PauseDagRequest>) -> Answer<Done> {
        Err(Status::unimplemented("not in tests"))
    }

    async fn set_pool(&self, _: Request<SetPoolRequest>) -> Answer<Done> {
        Err(Status::unimplemented("not in tests"))
    }

    async fn trigger(&self, _: Request<TriggerRequest>) -> Answer<TriggerReply> {
        let created = !self.call()?.exists;
        Ok(Response::new(TriggerReply { created }))
    }

    async fn worker_gone(&self, _: Request<WorkerGoneRequest>) -> Answer<Done> {
        Err(Status::unimplemented("not in tests"))
    }
}
