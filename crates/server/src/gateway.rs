//! Turns requests and agents' messages into inputs for the leader, and reads into questions for the node.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use ostro_core::leader::Input;
use ostro_core::model::RunId;
use ostro_proto::v2::control_server::Control;
use ostro_proto::v2::{self as proto, from_agent};
use ostro_store::{AccessChange, Actor, AuditFilter, LeaderInfo, Store, StoreError};
use serde_json::json;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};
use tracing::{error, info, warn};

use crate::access::{self, Access};
use crate::hub::{Answer, Command, Hub, Opened, Read, Reply};
use crate::identity::{self, Principal, Proven};
use crate::keep::{Ages, Keep, Pass, Went};
use crate::wire;

/// Messages an agent may leave unread before it is cut off.
const UNREAD: usize = 10_000;
/// The most rows of the audit record in one answer, and how many there are if nobody says.
const MOST_AUDIT: u32 = 1_000;
const AUDIT: u32 = 100;
/// How long the lease row may take to read, far shorter than the store itself waits for a connection: whoever asks may
/// only be looking for the leader, and another server can answer.
const LEASE_READ: Duration = Duration::from_secs(1);
/// How long a new stream may stay silent before its `Up`: each one holds a task and a connection.
const FIRST: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub struct Gateway {
    /// Not the leader's connection: reads here never hold up a commit.
    pub store: Store,
    pub hub: Arc<Hub>,
    pub keep: Keep,
}

type Answered<T> = Result<Response<T>, Status>;

fn stepped_down() -> Status {
    Status::unavailable("the leader stepped down; the change may or may not have been made")
}

/// The answer where the database did not answer and nothing was done for certain. If the term of this epoch is over by now,
/// as it soon is without the database, it is the refusal of a standby, so that whoever asked goes on to the next leader.
fn not_done(hub: &Hub, epoch: i64, said: &str) -> Status {
    match hub.leader() {
        Some((now, _)) if now == epoch => Status::unavailable(said),
        _ => ostro_proto::standby(),
    }
}

impl Gateway {
    async fn inbox(&self) -> Result<mpsc::Sender<Command>, Status> {
        Ok(self.term().await?.1)
    }

    /// Who leads, as the database says it, or why this server cannot tell.
    pub async fn lease(&self) -> Result<Option<LeaderInfo>, String> {
        match timeout(LEASE_READ, self.store.leader()).await {
            Ok(leader) => leader.map_err(|error| error.to_string()),
            Err(_) => Err(format!("no answer within {LEASE_READ:?}")),
        }
    }

    /// The leader's epoch and inbox, or the refusal of a standby that names the leader if it knows one.
    async fn term(&self) -> Result<(i64, mpsc::Sender<Command>), Status> {
        if let Some(term) = self.hub.leader() {
            return Ok(term);
        }
        Err(match self.lease().await {
            Ok(Some(leader)) => ostro_proto::standby_of(&leader.address),
            _ => ostro_proto::standby(),
        })
    }

    /// Returns once the leader has committed what follows from the input, and the record that `by` asked for it. Without
    /// a caller there is none.
    pub async fn decide(&self, input: Input, by: Option<Actor>) -> Result<Answer, Status> {
        let inbox = self.inbox().await?;
        let (reply, answer) = oneshot::channel();
        inbox.send(Command { input, reply: Some(reply), session: None, by }).await.map_err(|_| stepped_down())?;
        answer.await.map_err(|_| stepped_down())?
    }

    async fn done(&self, input: Input, by: Actor) -> Answered<proto::Done> {
        self.decide(input, Some(by)).await?;
        Ok(Response::new(proto::Done {}))
    }

    /// Changes who may do what. It is no input of the core: the store checks the epoch itself.
    async fn change_access(
        &self,
        (caller, access): (Principal, Access),
        change: AccessChange,
    ) -> Answered<proto::Done> {
        let by = caller.actor()?;
        let (epoch, _) = self.term().await?;
        let (store, hub) = (self.store.clone(), self.hub.clone());
        // A task of its own, since a client that goes away ends its request: the change could be made and nobody told
        // of it, neither the log nor this server's copy.
        let made =
            tokio::spawn(async move { make_change((&store, &hub), epoch, (&caller, &by), &access, change).await });
        made.await.map_err(|_| stepped_down())??;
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
        by: Option<Actor>,
    ) -> Result<(RunId, bool), Status> {
        wire::check_name("flow", &flow)?;
        wire::check_name("key", &key)?;
        let params = wire::params(params_json)?;
        let inbox = self.inbox().await?; // a standby need not read anything
        // Keys of runs that finished long ago are only in the store, which the leader does not read. A key that is
        // not there yet is in the leader's state, and the leader prefers that.
        let existing = tokio::select! {
            existing = self.store.find_key(&flow, &key) => existing.map_err(|error| {
                warn!("cannot read the run keys: {error}");
                Status::unavailable("the journal's database did not answer, and nothing was changed")
            })?,
            // The term is over, as it soon is without the database. The leader was given nothing yet.
            () = inbox.closed() => return Err(ostro_proto::standby()),
        };
        match self.decide(Input::Trigger { flow, key, params, existing, partition }, by).await? {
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

async fn make_change(
    (store, hub): (&Store, &Hub),
    epoch: i64,
    (caller, by): (&Principal, &Actor),
    access: &Access,
    change: AccessChange,
) -> Result<(), Status> {
    let (name, proven) = (&caller.name, caller.proven.word());
    // A server that asks nobody has no use for one, nor has one where a service decides.
    let keeps_copy = caller.proven != Proven::Anonymous && access.decider().is_none();
    let changed = match store.change_access(epoch, &change, by).await {
        Ok(changed) => changed,
        Err(StoreError::Fenced(_)) => return Err(ostro_proto::standby()), // since a moment ago
        Err(error @ StoreError::NoRole(_)) => return Err(Status::invalid_argument(error.to_string())),
        Err(error @ StoreError::Granted { .. }) => {
            let refusal = format!("{error}, which are to be revoked before it can be deleted");
            return Err(Status::failed_precondition(refusal));
        }
        Err(error @ (StoreError::NoRoles | StoreError::Full { .. })) => {
            return Err(Status::failed_precondition(error.to_string()));
        }
        Err(StoreError::Unknown(error)) => {
            warn!(caller = name, proven, ?change, "the outcome of a change of roles or grants is unknown: {error}");
            if keeps_copy {
                access.look(store, true).await; // it may be there
            }
            return Err(stepped_down());
        }
        Err(error) => {
            warn!("cannot change roles or grants: {error}");
            return Err(not_done(hub, epoch, "the journal's database did not answer, and nothing was changed"));
        }
    };
    if !changed.anything {
        return Ok(());
    }
    if let Some((before, grants)) = changed.role {
        info!(caller = name, proven, ?change, ?before, grants, "changed who may do what");
    } else {
        info!(caller = name, proven, ?change, "changed who may do what");
    }
    // So that whoever made the change finds it made, here at once and elsewhere at the next look.
    if !keeps_copy || access.look(store, true).await {
        return Ok(());
    }
    Err(Status::unavailable("the change was made, and this server has not read it yet"))
}

/// The row first and alone, and then what it says was asked for: nothing goes for a caller who is not on record. Without
/// `by` nothing goes at all.
async fn clean_up(
    (store, hub, keep): (&Store, &Hub, &Keep),
    epoch: i64,
    ages: &Ages,
    by: Option<&Actor>,
) -> Result<Pass, Status> {
    let Some(by) = by else { return Ok(keep.pass((store, Some(epoch)), ages, true).await) };
    let details = json!({"journal_days": ages.journal, "history_days": ages.history, "audit_days": ages.audit});
    match store.record_cleanup(epoch, by, details).await {
        Ok(()) => {}
        Err(StoreError::Fenced(_)) => return Err(ostro_proto::standby()), // since a moment ago
        Err(StoreError::Unknown(error)) => {
            warn!(caller = by.name, "the outcome of recording a cleanup is unknown: {error}");
            return Err(Status::unavailable("nothing was removed; the record may say that it was asked for"));
        }
        Err(error) => {
            warn!("cannot record a cleanup: {error}");
            return Err(not_done(hub, epoch, "the journal's database did not answer, and nothing was removed"));
        }
    }
    info!(caller = by.name, proven = by.proven, ?ages, "asked to remove what is older than it is kept");
    Ok(keep.pass((store, Some(epoch)), ages, false).await)
}

fn cleaned(went: Went) -> proto::Cleaned {
    let stopped = went.why();
    let Went { days, gone, waiting, more, .. } = went;
    proto::Cleaned { days, removed: gone, waiting, more, stopped }
}

/// Who makes a request, and what this server knows of who may do what.
fn asked<T>(request: &Request<T>) -> Result<(Principal, Access), Status> {
    Ok((identity::caller(request)?, access::known(request)?))
}

/// Whom the record of a change names, or why there can be none and no change.
fn by<T>(request: &Request<T>) -> Result<Actor, Status> {
    identity::caller(request)?.actor()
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
        let by = by(&request)?;
        let flow = wire::flow(&request.into_inner().ir_json)?;
        self.done(Input::PutFlow(flow), by).await
    }

    async fn deactivate(&self, request: Request<proto::DeactivateRequest>) -> Answered<proto::Done> {
        let by = by(&request)?;
        let flow = request.into_inner().flow;
        wire::check_name("flow", &flow)?;
        self.done(Input::Deactivate { flow }, by).await
    }

    async fn set_paused(&self, request: Request<proto::SetPausedRequest>) -> Answered<proto::Done> {
        let by = by(&request)?;
        let proto::SetPausedRequest { flow, paused } = request.into_inner();
        wire::check_name("flow", &flow)?;
        self.done(Input::SetPaused { flow, paused }, by).await
    }

    async fn set_limit(&self, request: Request<proto::SetLimitRequest>) -> Answered<proto::Done> {
        let by = by(&request)?;
        let proto::SetLimitRequest { name, capacity } = request.into_inner();
        wire::check_name("limit", &name)?;
        self.done(Input::SetLimit { name, capacity }, by).await
    }

    async fn trigger(&self, request: Request<proto::TriggerRequest>) -> Answered<proto::TriggerReply> {
        let by = by(&request)?;
        let proto::TriggerRequest { flow, key, params_json } = request.into_inner();
        let (run, existed) = self.create(flow, key, &params_json, None, Some(by)).await?;
        Ok(Response::new(proto::TriggerReply { run, existed }))
    }

    async fn cancel(&self, request: Request<proto::CancelRequest>) -> Answered<proto::Done> {
        let by = by(&request)?;
        self.done(Input::Cancel { run: request.into_inner().run }, by).await
    }

    async fn agent_gone(&self, request: Request<proto::AgentGoneRequest>) -> Answered<proto::Done> {
        let by = by(&request)?;
        let agent = request.into_inner().agent;
        wire::check_name("agent", &agent)?;
        self.done(Input::AgentGone { agent }, by).await
    }

    async fn enable_feature(&self, request: Request<proto::EnableFeatureRequest>) -> Answered<proto::Done> {
        let by = by(&request)?;
        let name = request.into_inner().name;
        wire::check_name("feature", &name)?;
        self.done(Input::EnableFeature { name }, by).await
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
        let leader = self.lease().await.map_err(|error| {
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

    async fn put_role(&self, request: Request<proto::PutRoleRequest>) -> Answered<proto::Done> {
        let by = asked(&request)?;
        let proto::PutRoleRequest { name, permissions } = request.into_inner();
        access::new_role(&name).map_err(Status::invalid_argument)?;
        let permissions = access::permissions(&permissions).map_err(Status::invalid_argument)?;
        self.change_access(by, AccessChange::PutRole { name, permissions }).await
    }

    async fn delete_role(&self, request: Request<proto::DeleteRoleRequest>) -> Answered<proto::Done> {
        let by = asked(&request)?;
        let name = request.into_inner().name;
        access::new_role(&name).map_err(Status::invalid_argument)?;
        self.change_access(by, AccessChange::DeleteRole { name }).await
    }

    async fn grant(&self, request: Request<proto::GrantRequest>) -> Answered<proto::Done> {
        let by = asked(&request)?;
        let proto::GrantRequest { subject, role } = request.into_inner();
        access::check_subject(&subject).and(access::check_role(&role)).map_err(Status::invalid_argument)?;
        let built_in = access::built_in(&role).is_some();
        self.change_access(by, AccessChange::Grant { subject, role, built_in }).await
    }

    async fn revoke(&self, request: Request<proto::RevokeRequest>) -> Answered<proto::Done> {
        let by = asked(&request)?;
        let proto::RevokeRequest { subject, role } = request.into_inner();
        access::check_revoked(&subject).and(access::check_revoked(&role)).map_err(Status::invalid_argument)?;
        let built_in = access::built_in(&role).is_some();
        self.change_access(by, AccessChange::Revoke { subject, role, built_in }).await
    }

    async fn get_access(&self, request: Request<proto::GetAccessRequest>) -> Answered<proto::Access> {
        let access = access::known(&request)?;
        self.term().await?;
        // Not this server's copy: one that asks nobody who calls has none.
        let unread = Status::unavailable("the journal's database did not answer");
        let there = match timeout(access::READ, self.store.access()).await {
            Ok(Ok(there)) => there,
            Ok(Err(error)) => {
                warn!("cannot read the roles and grants: {error}");
                return Err(unread);
            }
            Err(_) => {
                warn!("cannot read the roles and grants: no answer in {:?}", access::READ);
                return Err(unread);
            }
        };
        let made =
            there.roles.into_iter().map(|(name, permissions)| proto::Role { name, permissions, built_in: false });
        let grants = there.grants.into_iter().map(|(subject, role)| proto::RoleGrant { subject, role });
        Ok(Response::new(proto::Access {
            roles: access::built_in_roles().chain(made).collect(),
            grants: grants.collect(),
            admins: u32::try_from(access.admins()).unwrap_or(u32::MAX),
            version: there.version,
            decided_by: access.decided_by().into(),
        }))
    }

    /// Any server answers: the record is in the database, and is nothing that the leader holds.
    async fn get_audit(&self, request: Request<proto::GetAuditRequest>) -> Answered<proto::Audit> {
        let proto::GetAuditRequest { actor, action, target, since_ms, before, limit } = request.into_inner();
        for (what, text) in [("actor", &actor), ("action", &action), ("target", &target)] {
            if text.as_ref().is_some_and(|text| text.contains('\0')) {
                return Err(Status::invalid_argument(format!("{what}: has a zero character")));
            }
        }
        let limit = limit.unwrap_or(AUDIT);
        if !(1..=MOST_AUDIT).contains(&limit) {
            return Err(Status::invalid_argument(format!("limit: must be 1 to {MOST_AUDIT}")));
        }
        let before = before.map(|place| (place.at_ms, place.id));
        let filter = AuditFilter { actor, action, target, since: since_ms, before };
        // A page may take longer than it may take to find out that the database is gone, and that another server is to be
        // asked.
        self.lease().await.map_err(|error| {
            warn!("cannot read the record of who did what: {error}");
            Status::unavailable("the journal's database did not answer")
        })?;
        let page = self.store.audit(&filter, limit).await.map_err(|error| {
            warn!("cannot read the record of who did what: {error}");
            match error {
                StoreError::Slow => Status::deadline_exceeded(
                    "the answer took too long: narrow the question, with another filter or a later time to begin at",
                ),
                _ => Status::unavailable("the journal's database did not answer"),
            }
        })?;
        let rows = page.rows.into_iter().map(|row| proto::AuditRow {
            id: row.id,
            at_ms: row.at,
            epoch: row.epoch,
            actor: row.by.name,
            proven: row.by.proven,
            groups: row.by.groups,
            via: row.by.via,
            action: row.action,
            target: row.target,
            details_json: row.details.to_string(),
        });
        Ok(Response::new(proto::Audit { rows: rows.collect(), more: page.more }))
    }

    async fn cleanup(&self, request: Request<proto::CleanupRequest>) -> Answered<proto::CleanupReply> {
        let caller = by(&request);
        let asked = request.into_inner();
        let ages = self.keep.ages.or(&asked).map_err(Status::invalid_argument)?;
        let by = if asked.dry_run { None } else { Some(caller?) };
        let (epoch, _) = self.term().await?;
        // By the leader's setting, so only once it is known that this server leads.
        if let Some(refusal) = self.keep.ages.refuses(&asked) {
            return Err(Status::failed_precondition(refusal));
        }
        // Also for a dry run: many at once would be in the way of the server's other work.
        let turn = self.keep.turn().ok_or_else(|| Status::aborted("a cleanup is under way"))?;
        let (store, hub, keep) = (self.store.clone(), self.hub.clone(), self.keep.clone());
        // A task of its own, as for a change of roles: what is on record as asked for is also done.
        let done = tokio::spawn(async move {
            let _turn = turn;
            clean_up((&store, &hub, &keep), epoch, &ages, by.as_ref()).await
        });
        let Pass { journal, history, audit } = done.await.map_err(|_| stepped_down())??;
        let [journal, history, audit] = [journal, history, audit].map(|went| Some(cleaned(went)));
        Ok(Response::new(proto::CleanupReply { journal, history, audit }))
    }

    async fn get_my_access(&self, request: Request<proto::GetMyAccessRequest>) -> Answered<proto::MyAccess> {
        let (caller, access) = asked(&request)?;
        Ok(Response::new(access.shown(&caller).await?))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use sqlx::PgPool;
    use tokio::time::Instant;

    use super::*;
    use crate::node::tests::Scratch;

    /// A leader that lost its database reads the key for as long as its pool waits, and its term is over before that.
    /// Whoever asked must not wait for the rest: another server leads soon, and nothing was handed to this one.
    #[tokio::test]
    async fn a_trigger_does_not_wait_for_its_key_longer_than_the_term_lasts() {
        let Some(scratch) = Scratch::new("key_read").await else { return };
        let (reads, _reads) = mpsc::channel(1);
        let hub = Arc::new(Hub::new(reads));
        let (inbox, commands) = mpsc::channel(1);
        hub.set_leader(Some((1, inbox)));
        let gateway = Gateway { store: scratch.store().await, hub, keep: Keep::default() };
        let db = PgPool::connect(&scratch.url).await.unwrap();
        let mut lock = db.begin().await.unwrap();
        sqlx::raw_sql("lock table run_key in access exclusive mode").execute(&mut *lock).await.unwrap();
        let term = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            gateway.hub.set_leader(None);
            drop(commands);
            Instant::now()
        };
        let (made, ended) = tokio::join!(gateway.create("f".into(), "k".into(), "", None, None), term);
        let refused = made.unwrap_err();
        assert!(ostro_proto::is_standby(&refused), "{refused:?}");
        assert!(ended.elapsed() < Duration::from_secs(1), "{:?}", ended.elapsed());
        lock.rollback().await.unwrap();
        scratch.drop().await;
    }
}
