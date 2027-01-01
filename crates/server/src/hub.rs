//! What the gateway and the node share: whether this node leads, which agent is on which stream, and the way to ask
//! the node about its state.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use ostro_core::leader::Input;
use ostro_core::model::RunId;
use ostro_proto::console;
use ostro_proto::v2::{Agents, GetRunReply, ToAgent};
use ostro_store::Actor;
use tokio::sync::{mpsc, oneshot};
use tonic::Status;

use crate::views::{Held, Logged};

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
    Overview(Arc<console::Overview>),
    Flow(Option<console::FlowPage>),
    RunPage(Option<console::RunPage>),
    TaskData(Held),
    TaskLog(Held<Logged>),
    Agents(Agents),
}

pub type Reply = oneshot::Sender<Result<Answer, Status>>;

/// An input for the leader. Agents' messages wait for no answer.
pub struct Command {
    pub input: Input,
    pub reply: Option<Reply>,
    /// The agent's stream that said it, by its number; `None` if no agent did.
    pub session: Option<u64>,
    /// Who asked, for the record of who did what; `None` if no caller did.
    pub by: Option<Actor>,
}

/// Questions any node answers from what it has folded, except `Agents`, which only a leader does.
///
/// A page is built with the agents of the leader that its reader names in `Leads`, or with none.
///
/// A read is answered in the node's main loop. On a follower one is answered after each turn of the rest, so it holds up
/// facts and the lease by one answer at most. On a leader it comes before the commands that wait, which wait for every
/// read there is. The overview, and what holds ready tasks back, are built once for many reads. The rest of `Flow` and
/// `RunPage` is built for every read, and grows with the flow's unfinished runs and the run's tasks. `TaskData` and
/// `TaskLog` are of one task and take no agents. The console's listener has two reads in flight at most and keeps no
/// page: other browsers wait there for their turn, not here.
pub enum Read {
    Run { run: RunId, reply: Reply },
    State { reply: Reply },
    Overview { leads: Leads, reply: Reply },
    Flow { flow: String, leads: Leads, reply: Reply },
    RunPage { run: RunId, specs_of: String, leads: Leads, reply: Reply },
    TaskData { run: RunId, task: String, reply: Reply },
    TaskLog { run: RunId, task: String, reply: Reply },
    Agents { reply: Reply },
}

/// Who leads, as the reader of a page found it in the lease.
#[derive(Clone, Default)]
pub struct Leads {
    /// `None`: nobody.
    pub epoch: Option<i64>,
    /// What that leader said of its agents. `None` when it could not be asked, or is the node that answers: it knows
    /// better, but only while it leads in this very epoch. A node that changes its role in the meantime would show
    /// one leader's agents under the name of another.
    pub agents: Option<Arc<Agents>>,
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
    sessions: HashMap<String, Session>,
    opened: u64,
}

/// An agent's current stream. It stays current after the hub stops writing to it, until its task has told the core
/// the agent is cut off: an agent the core still counts as connected would keep getting assignments that go nowhere.
struct Session {
    id: u64,
    /// `None` once a message could not be written. Dropping the sender tells the stream's task to end.
    writer: Option<(Stream, oneshot::Sender<()>)>,
}

/// A stream the hub has accepted for an agent.
pub struct Opened {
    pub session: u64,
    pub inbox: mpsc::Sender<Command>,
    /// Resolves when the hub stops writing to the stream.
    pub stopped: oneshot::Receiver<()>,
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
    pub fn open(&self, agent: &str, stream: Stream) -> Option<Opened> {
        let mut inner = self.lock();
        let (_, inbox) = inner.leader.clone()?;
        inner.opened += 1;
        let (stop, stopped) = oneshot::channel();
        let session = Session { id: inner.opened, writer: Some((stream, stop)) };
        inner.sessions.insert(agent.to_owned(), session);
        Some(Opened { session: inner.opened, inbox, stopped })
    }

    fn current(inner: &Inner, agent: &str, session: u64) -> bool {
        inner.sessions.get(agent).is_some_and(|current| current.id == session)
    }

    // `forward` and `cut` hand over under the lock that `open` takes, with room reserved before: once a newer stream
    // of the agent is open, nothing of an older one reaches the core, and the agent's inputs keep the streams' order.

    /// Passes an agent's input to the leader if `session` is still the agent's stream. False if it is not.
    pub fn forward(&self, agent: &str, session: u64, room: mpsc::Permit<'_, Command>, input: Input) -> bool {
        let inner = self.lock();
        let current = Self::current(&inner, agent, session);
        if current {
            room.send(Command { input, reply: None, session: Some(session), by: None });
        }
        current
    }

    /// Ends the agent's stream and tells the leader it is cut off, if `session` is still its stream.
    pub fn cut(&self, agent: &str, session: u64, room: mpsc::Permit<'_, Command>) -> bool {
        let mut inner = self.lock();
        let current = Self::current(&inner, agent, session);
        if current {
            inner.sessions.remove(agent);
            let input = Input::AgentCut { agent: agent.to_owned() };
            room.send(Command { input, reply: None, session: Some(session), by: None });
        }
        current
    }

    /// Drops the message if `session` is no longer the agent's stream: it was decided for that one, and the agent that
    /// has the name now may be another, of another build. Never waits either: an agent that does not read is cut off.
    /// In both cases the agent's next `Up` brings back what it still needs.
    pub fn send(&self, agent: &str, session: u64, message: ToAgent) {
        let mut inner = self.lock();
        let Some(current) = inner.sessions.get_mut(agent).filter(|current| current.id == session) else { return };
        let failed = current.writer.as_ref().is_some_and(|(stream, _)| stream.try_send(Ok(message)).is_err());
        if failed {
            current.writer = None;
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;

    fn hub() -> (Hub, mpsc::Receiver<Command>) {
        let hub = Hub::new(mpsc::channel(1).0);
        let (inbox, received) = mpsc::channel(10);
        hub.set_leader(Some((1, inbox)));
        (hub, received)
    }

    /// An `Up` told apart by its capacity.
    fn up(capacity: u32) -> Input {
        Input::AgentUp { agent: "a".into(), pool: "p".into(), capacity, build: Default::default(), attempts: vec![] }
    }

    fn stream() -> Stream {
        mpsc::channel(1).0
    }

    fn received(inbox: &mut mpsc::Receiver<Command>) -> Vec<Input> {
        std::iter::from_fn(|| inbox.try_recv().ok().map(|command| command.input)).collect()
    }

    #[tokio::test]
    async fn an_older_stream_of_an_agent_reaches_the_core_no_more() {
        let (hub, mut inbox) = hub();
        let old = hub.open("a", stream()).unwrap();
        assert!(hub.forward("a", old.session, old.inbox.reserve().await.unwrap(), up(1)));
        let new = hub.open("a", stream()).unwrap();
        // The old stream's task is late: its next input and its cut come after the new stream opened.
        assert!(!hub.forward("a", old.session, old.inbox.reserve().await.unwrap(), up(2)));
        assert!(!hub.cut("a", old.session, old.inbox.reserve().await.unwrap()));
        assert!(hub.forward("a", new.session, new.inbox.reserve().await.unwrap(), up(3)));
        // The `Up`s arrive in the order the streams opened, and the agent is not cut.
        assert_eq!(received(&mut inbox), [up(1), up(3)]);
    }

    #[tokio::test]
    async fn a_message_for_an_older_stream_of_an_agent_is_dropped() {
        let (hub, _inbox) = hub();
        let message = |epoch| ToAgent { epoch, message: None };
        let old = hub.open("a", stream()).unwrap();
        let (writer, mut heard) = mpsc::channel(10);
        let new = hub.open("a", writer).unwrap();
        hub.send("a", old.session, message(1));
        hub.send("a", new.session, message(2));
        assert_eq!(heard.try_recv().unwrap().unwrap(), message(2), "the older stream's message came");
        assert!(heard.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_stream_the_hub_stopped_writing_to_still_cuts_its_agent() {
        let (hub, mut inbox) = hub();
        let (writer, _unread) = mpsc::channel(1);
        let mut opened = hub.open("a", writer).unwrap();
        let message = || ToAgent { epoch: 1, message: None };
        hub.send("a", opened.session, message());
        assert!(opened.stopped.try_recv().is_err(), "stopped while there was room");
        hub.send("a", opened.session, message()); // no room left
        assert!(opened.stopped.await.is_err(), "the stream's task is not told to end");
        assert!(hub.cut("a", opened.session, opened.inbox.reserve().await.unwrap()));
        assert_eq!(received(&mut inbox), [Input::AgentCut { agent: "a".into() }]);
    }
}
