//! What the gateway and the node share: whether this node leads, which agent is on which stream, and the way to ask
//! the node about its state.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use ostro_core::leader::Input;
use ostro_core::model::RunId;
use ostro_proto::v2::{GetRunReply, ToAgent};
use tokio::sync::{mpsc, oneshot};
use tonic::Status;

/// What the node answers. Sent only once everything the answer depends on is committed.
#[derive(Debug)]
pub enum Answer {
    Done,
    Run {
        run: RunId,
        existed: bool,
    },
    View(Option<GetRunReply>),
    /// The node's state as JSON, and the seq of the journal it is the fold of.
    State {
        seq: i64,
        json: String,
    },
}

pub type Reply = oneshot::Sender<Result<Answer, Status>>;

/// An input for the leader. Agents' messages wait for no answer.
pub struct Command {
    pub input: Input,
    pub reply: Option<Reply>,
}

/// Questions any node answers from what it has folded.
pub enum Read {
    Run { run: RunId, reply: Reply },
    State { reply: Reply },
}

type Stream = mpsc::Sender<Result<ToAgent, Status>>;

pub struct Hub {
    inner: Mutex<Inner>,
    /// Answered by the node, leading or not. Closed while the node has stopped following the journal.
    pub reads: mpsc::Sender<Read>,
}

#[derive(Default)]
struct Inner {
    /// The epoch and the inbox of the term this node leads.
    leader: Option<(i64, mpsc::Sender<Command>)>,
    sessions: HashMap<String, (u64, Stream)>,
    opened: u64,
}

impl Hub {
    pub fn new(reads: mpsc::Sender<Read>) -> Self {
        Self { inner: Mutex::default(), reads }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // Nothing panics while holding it, and every change is a single insert or remove.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `None` ends the term: every agent's stream ends, so the agents look for the next leader.
    pub fn set_leader(&self, leader: Option<(i64, mpsc::Sender<Command>)>) {
        let mut inner = self.lock();
        inner.leader = leader;
        inner.sessions.clear();
    }

    pub fn leader(&self) -> Option<(i64, mpsc::Sender<Command>)> {
        self.lock().leader.clone()
    }

    /// An agent has one stream at a time. The number tells an old one from its successor. Opened together with the
    /// term it talks to, so that a stream never belongs to a term that has ended.
    pub fn open(&self, agent: &str, stream: Stream) -> Option<(u64, mpsc::Sender<Command>)> {
        let mut inner = self.lock();
        let (_, inbox) = inner.leader.clone()?;
        inner.opened += 1;
        let session = inner.opened;
        inner.sessions.insert(agent.to_owned(), (session, stream));
        Some((session, inbox))
    }

    /// True if this was the agent's current stream.
    pub fn close(&self, agent: &str, session: u64) -> bool {
        let mut inner = self.lock();
        let current = inner.sessions.get(agent).is_some_and(|(id, _)| *id == session);
        if current {
            inner.sessions.remove(agent);
        }
        current
    }

    /// Never waits: an agent that does not read is cut off, and is reconciled when it reconnects.
    pub fn send(&self, agent: &str, message: ToAgent) {
        let mut inner = self.lock();
        if let Some((_, stream)) = inner.sessions.get(agent)
            && stream.try_send(Ok(message)).is_err()
        {
            inner.sessions.remove(agent);
        }
    }
}
