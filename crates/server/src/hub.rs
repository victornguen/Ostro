//! What the gateway and the core share: who is active, and which agent is on which stream.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use ostro_core::model::{Event, Ms, WorkerId};
use ostro_proto::ToAgent;
use ostro_store::XCom;
use tokio::sync::{mpsc, oneshot};
use tonic::Status;

pub type Reply = Result<bool, Status>;
type Stream = mpsc::Sender<Result<ToAgent, Status>>;

pub enum Command {
    Event {
        event: Event,
        xcoms: Vec<XCom>,
        reply: Option<oneshot::Sender<Reply>>,
    },
    Trigger {
        dag_id: String,
        run_key: String,
        logical_at: Option<Ms>,
        conf: serde_json::Value,
        reply: oneshot::Sender<Reply>,
    },
}

impl From<Event> for Command {
    fn from(event: Event) -> Self {
        Self::Event { event, xcoms: Vec::new(), reply: None }
    }
}

#[derive(Default)]
pub struct Hub {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    leader: Option<mpsc::Sender<Command>>,
    sessions: HashMap<WorkerId, (u64, Stream)>,
    opened: u64,
}

impl Hub {
    fn lock(&self) -> MutexGuard<'_, State> {
        // Nothing panics while holding it, and every change is a single insert or remove.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `None` steps down: all streams end, so the agents look for the new core.
    pub fn set_leader(&self, leader: Option<mpsc::Sender<Command>>) {
        let mut state = self.lock();
        state.leader = leader;
        state.sessions.clear();
    }

    pub fn leader(&self) -> Result<mpsc::Sender<Command>, Status> {
        self.lock().leader.clone().ok_or_else(ostro_proto::standby)
    }

    /// A worker has one stream at a time. The number tells an old one from its successor. Opened together with the
    /// core it talks to, so that a stream never belongs to a core that has stepped down.
    pub fn open(&self, worker: &str, stream: Stream) -> Result<(u64, mpsc::Sender<Command>), Status> {
        let mut state = self.lock();
        let core = state.leader.clone().ok_or_else(ostro_proto::standby)?;
        state.opened += 1;
        let session = state.opened;
        state.sessions.insert(worker.to_owned(), (session, stream));
        Ok((session, core))
    }

    /// True if this was the worker's current stream.
    pub fn close(&self, worker: &str, session: u64) -> bool {
        let mut state = self.lock();
        let current = state.sessions.get(worker).is_some_and(|(id, _)| *id == session);
        if current {
            state.sessions.remove(worker);
        }
        current
    }

    /// Never waits: an agent that does not read is cut off, and gets everything again when it reconnects.
    pub fn send(&self, worker: &str, message: ToAgent) {
        let mut state = self.lock();
        if let Some((_, stream)) = state.sessions.get(worker)
            && stream.try_send(Ok(message)).is_err()
        {
            state.sessions.remove(worker);
        }
    }
}
