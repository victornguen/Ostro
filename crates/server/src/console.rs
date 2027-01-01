//! The console's listener: the browser app's files and the `Console` service, on a port of its own.
//!
//! The service asks who calls, as on the other port; the files are for anybody, and so are the routes of `signin.rs`, by
//! which a person signs in. What keeps a web page elsewhere in the operator's browser from using it are the rules here:
//! the `Host` a request names must be one the console was given, so that a name somebody points at this address reaches
//! nothing; a call must come from the page's own origin; and no answer allows another origin to read it.

use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use axum::Router;
use axum::extract::{Request as HttpRequest, State};
use axum::http::header::{
    ALLOW, CACHE_CONTROL, CONTENT_SECURITY_POLICY, CONTENT_TYPE, HOST, ORIGIN, REFERRER_POLICY, X_CONTENT_TYPE_OPTIONS,
};
use axum::http::{HeaderValue, Method, StatusCode, Uri, response};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response as HttpResponse};
use axum::routing::get;
use ostro_blob::{Fault, Storage, is_sha256, log_chunk, log_key, longer_than, sha256};
use ostro_core::fact::RunEnd;
use ostro_core::model::RunId;
use ostro_proto::console::{self, console_server::Console, console_server::ConsoleServer, get_task_log_request::Where};
use ostro_proto::v2::control_client::ControlClient;
use ostro_proto::v2::control_server::Control as _;
use ostro_proto::v2::{self as proto, Agents};
use ostro_proto::{MAX_MESSAGE_BYTES, OwnToken};
use ostro_store::{History, LeaderInfo, Pinned, Reach, StoreError, Wanted};
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, timeout, timeout_at};
use tonic::service::Routes;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Response, Status};
use tonic_web::GrpcWebLayer;
use tower::ServiceExt as _;
use tower::util::MapResponse;
use tower_http::CompressionLevel;
use tower_http::compression::CompressionLayer;
use tower_http::compression::predicate::{NotForContentType, Predicate as _, SizeAbove};
use tracing::warn;

use crate::access;
use crate::clock;
use crate::gateway::{Gateway, unexpected};
use crate::hub::{Answer, Leads, Read, Reply};
use crate::identity::{self, Callers, Principal, Proven};
use crate::views::Held;
use crate::wire::check_name;
use crate::{logs, past, signin};

/// Pages this listener asks of the node at once. The node answers them in its main loop.
const TURNS: usize = 2;
/// How long a request may wait for its turn. With what follows it stays below the 10 s the app waits for an answer.
const TURN: Duration = Duration::from_secs(5);
/// How long the lease row may take to read.
const LEASE_READ: Duration = Duration::from_secs(1);
/// How long a request may take in all, its body included: one that never ends must not be waited for.
pub const REQUEST: Duration = Duration::from_secs(30);
/// How long the leader may take to tell its agents, and how long what it said, or that it said nothing, is kept.
const AGENTS: Duration = Duration::from_secs(1);
/// How long the leader may take over a change passed on to it.
const CHANGE: Duration = Duration::from_secs(5);
/// How often the log hears that the lease, or history, cannot be read.
const PACE: Duration = Duration::from_secs(5);
/// How long a read of history may take, the wait for a connection included. The pool's own limits do not bound it:
/// they are for each of its statements. A read of object storage is given the same.
const HISTORY: Duration = Duration::from_secs(3);
/// How long the node may take to say whether it has the run of a task, the wait for a turn included. History can answer
/// for a run that ended also when the node cannot.
const NODE: Duration = Duration::from_secs(1);
/// Past runs' pages that are built at a time.
const PAST_PAGES: usize = 2;
/// Ended runs in one answer.
const ENDED: usize = 50;
/// Reads of object storage at once, for all the calls that make them: what waits for a store that is slow, and what
/// is held of its answers, stays bounded, and no page waits with it.
const STORE_READS: usize = 2;
/// A function with more source than this is not stored; the compiler writes no file for it either.
pub const MOST_SOURCE_BYTES: usize = 1 << 20;
/// The period whose failed runs are counted.
const DAY_MS: i64 = 24 * 60 * 60 * 1000;

const POLICY: HeaderValue = HeaderValue::from_static(
    "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; \
     frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
);

/// `pages` is `Pages`, but for the tests of the rules.
///
/// `hosts` are compared with the whole `Host`, without regard to case. Nothing else is evened out: a name with a
/// trailing dot is another name.
///
/// Two answers are given outside of this router and lack its headers: tonic's when the time runs out that the client
/// named in `grpc-timeout`, and hyper's 400 to what is not HTTP. Neither has a body to show or to run, and neither
/// allows another origin to read it. A page of another origin cannot ask for the first, since that header needs a
/// preflight, which is refused. One whose name was pointed at this address can send the header, being of the same
/// origin to the browser, but it is refused by its `Host` first.
pub fn router(pages: impl Console, dir: PathBuf, hosts: Vec<String>, callers: Callers) -> Router {
    let calls = ConsoleServer::new(pages).max_decoding_message_size(MAX_MESSAGE_BYTES);
    let hosts: Arc<[String]> = hosts.iter().map(|host| host.to_ascii_lowercase()).collect();
    // As HTTP's own encoding, which a browser unpacks by itself: its gRPC-web client refuses packed messages. The
    // fonts are packed already. A large overview is packed on every call, so quickly rather than well.
    let packed = SizeAbove::default().and(NotForContentType::const_new("font/"));
    let signing_in = signin::routes(callers.clone());
    // Each layer is outside of those before it.
    Routes::new(calls)
        .into_axum_router()
        .route_layer(middleware::from_fn(in_time))
        .route_layer(middleware::from_fn_with_state(callers, identity::ask))
        .route_layer(GrpcWebLayer::new())
        .route_layer(middleware::from_fn(only_calls))
        .merge(signing_in)
        .fallback(get(move |uri: Uri| file(dir.clone(), uri)))
        .layer(CompressionLayer::new().quality(CompressionLevel::Fastest).compress_when(packed))
        .layer(middleware::from_fn_with_state(hosts, guard))
}

/// The rules every request is held to, and the headers of every answer.
async fn guard(State(hosts): State<Arc<[String]>>, request: HttpRequest, next: Next) -> HttpResponse {
    let mut response = match refusal(&hosts, &request) {
        Some(refusal) => refusal,
        None => next.run(request).await,
    };
    let headers = response.headers_mut();
    headers.insert(CONTENT_SECURITY_POLICY, POLICY);
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    response
}

fn refusal(hosts: &[String], request: &HttpRequest) -> Option<HttpResponse> {
    let Some(host) = host(request).filter(|host| hosts.contains(host)) else {
        return Some(StatusCode::FORBIDDEN.into_response());
    };
    match *request.method() {
        Method::GET | Method::HEAD => None,
        Method::POST => (!same_origin(request, &host)).then(|| StatusCode::FORBIDDEN.into_response()),
        _ => Some((StatusCode::METHOD_NOT_ALLOWED, [(ALLOW, "GET, HEAD, POST")]).into_response()),
    }
}

/// The host a request names, in lower case: in its header, in its address as HTTP/2 does, or in both alike.
fn host(request: &HttpRequest) -> Option<String> {
    let headers = request.headers().get_all(HOST).iter().map(HeaderValue::as_bytes);
    let mut named = headers.chain(request.uri().authority().map(|authority| authority.as_str().as_bytes()));
    let host = named.next()?;
    let alike = named.all(|other| other.eq_ignore_ascii_case(host));
    std::str::from_utf8(host).ok().filter(|_| alike).map(str::to_ascii_lowercase)
}

/// Browsers send the origin with every `POST`, and a page cannot change it.
fn same_origin(request: &HttpRequest, host: &str) -> bool {
    let mut origins = request.headers().get_all(ORIGIN).iter();
    let (Some(origin), None) = (origins.next().and_then(|origin| origin.to_str().ok()), origins.next()) else {
        return false;
    };
    let rest = origin.strip_prefix("http://").or_else(|| origin.strip_prefix("https://"));
    rest.is_some_and(|rest| rest.eq_ignore_ascii_case(host))
}

/// Only what the app sends reaches the service: gRPC-web in binary framing. Over HTTP/2 the layer that translates it
/// would pass anything else on as it is, a `GET` too, which the check of the origin leaves alone.
async fn only_calls(request: HttpRequest, next: Next) -> HttpResponse {
    if request.method() != Method::POST {
        return (StatusCode::METHOD_NOT_ALLOWED, [(ALLOW, "POST")]).into_response();
    }
    match request.headers().get(CONTENT_TYPE).map(HeaderValue::as_bytes) {
        Some(b"application/grpc-web+proto" | b"application/grpc-web") => next.run(request).await,
        _ => StatusCode::UNSUPPORTED_MEDIA_TYPE.into_response(),
    }
}

/// Around the whole call, as a limit on each piece of a body would let one trickle in for ever. The answer carries the
/// headers of the service's own refusals, so that the app can tell it from a network that failed. Its status is not 408,
/// as HTTP lets a client send a request again that was answered so.
async fn in_time(request: HttpRequest, next: Next) -> HttpResponse {
    timeout(REQUEST, next.run(request)).await.unwrap_or_else(|_| {
        let seconds = REQUEST.as_secs();
        let message = format!(
            "this server gave the request up after {seconds} s; a change it asked for may or may not have been made"
        );
        let mut response = Status::unavailable(message).into_http();
        *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
        response
    })
}

/// A file of the app, or its page: the app itself knows what to show at a path that names no file.
async fn file(dir: PathBuf, uri: Uri) -> HttpResponse {
    let read = move || {
        let path = uri.path();
        // By what is sent, not by what was asked: the page must not be kept under the name of an asset that is gone.
        let lasting = path.starts_with("/assets/");
        let found = read(&dir, path).map(|(kind, body)| (kind, body, lasting));
        found.or_else(|| read(&dir, "/index.html").map(|(kind, body)| (kind, body, false)))
    };
    // Reading a file blocks its thread.
    let Ok(Some((kind, body, lasting))) = tokio::task::spawn_blocking(read).await else {
        warn!("the console's page cannot be read");
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let cache = if lasting { "public, max-age=31536000, immutable" } else { "no-cache" };
    ([(CONTENT_TYPE, kind), (CACHE_CONTROL, cache)], body).into_response()
}

/// The type and the contents of the file that a request's path names. Blocks.
///
/// `None` for all that is not a file inside the directory, wherever links lead. The path is taken as it was sent:
/// what is encoded in it stays encoded, and no file of the app has such a name.
pub fn read(dir: &Path, path: &str) -> Option<(&'static str, Vec<u8>)> {
    let path = Path::new(path.strip_prefix('/')?);
    // Not left to the check below, which would let pass a path that goes up and comes back in.
    if !path.components().all(|part| matches!(part, Component::Normal(_))) {
        return None;
    }
    let file = dir.join(path).canonicalize().ok()?;
    if !file.starts_with(dir.canonicalize().ok()?) {
        return None;
    }
    let kind = match path.extension().and_then(|extension| extension.to_str()) {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("txt") => "text/plain; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("ico") => "image/x-icon",
        Some("woff2") => "font/woff2",
        _ => "application/octet-stream",
    };
    Some((kind, std::fs::read(file).ok()?))
}

type Answered<T> = Result<Response<T>, Status>;

/// What a node answers a browser.
#[derive(Clone)]
pub struct Pages {
    gateway: Gateway,
    /// Where clients reach this node.
    address: String,
    turns: Arc<Semaphore>,
    told: Arc<Told>,
    unread: Arc<Paced>,
    /// Where runs that ended are read, if this server keeps any.
    history: Option<History>,
    /// The log's pace for what history does not answer, apart from the lease's.
    unanswered: Arc<Paced>,
    /// And for a run of history that this server cannot read, so that the line before does not swallow it.
    unshown: Arc<Paced>,
    /// The places for building a past run's page. Few: each holds a run's rows and takes CPU from a process that also
    /// schedules.
    past_pages: Arc<Semaphore>,
    /// The log's pace for a call that found no place.
    crowded: Arc<Paced>,
    /// Where the tasks' source is, if this server has storage settings.
    storage: Option<Arc<Storage>>,
    /// The places for reading that store.
    store_reads: Arc<Semaphore>,
    /// The log's pace for source that the store does not give.
    unsourced: Arc<Paced>,
    /// And for a task's log that it does not give.
    unlogged: Arc<Paced>,
    /// What this server presents to the leader.
    own_token: OwnToken,
    /// The log's pace for a token of its own that it cannot read.
    untold: Arc<Paced>,
}

impl Pages {
    pub fn new(gateway: Gateway, address: String, history: Option<History>, storage: Option<Arc<Storage>>) -> Self {
        let turns = Arc::new(Semaphore::new(TURNS));
        let (told, unread, unanswered, unshown, crowded, unsourced, unlogged, untold) = Default::default();
        let past_pages = Arc::new(Semaphore::new(PAST_PAGES));
        let store_reads = Arc::new(Semaphore::new(STORE_READS));
        Self {
            gateway,
            address,
            turns,
            told,
            unread,
            history,
            unanswered,
            unshown,
            past_pages,
            crowded,
            storage,
            store_reads,
            unsourced,
            unlogged,
            own_token: OwnToken::None,
            untold,
        }
    }

    /// With this token for what it asks of the leader.
    pub fn presenting(self, own_token: OwnToken) -> Self {
        Self { own_token, ..self }
    }

    /// A request of this server's own to the leader.
    fn own<T>(&self, message: T) -> Result<Request<T>, Status> {
        let mut request = Request::new(message);
        match self.own_token.bearer() {
            Ok(bearer) => bearer.sign(request.metadata_mut()),
            Err(why) => {
                if let Some(times) = self.untold.happened() {
                    warn!(times, "cannot tell the leader who this server is: {why}");
                }
                return Err(Status::unavailable(
                    "this server cannot read its own token, so it did not ask the leader, and nothing was changed",
                ));
            }
        }
        Ok(request)
    }

    /// The caller's request, passed on to the leader in the caller's name. With a token of its own the server also says
    /// that it asked nobody, or the leader would take the change for the server's.
    fn passed_on<T>(&self, caller: &Principal, message: T) -> Result<Request<T>, Status> {
        let mut request = self.own(message)?;
        if caller.proven != Proven::Anonymous || !self.own_token.is_none() {
            request.metadata_mut().insert(identity::FOR, caller.passed_on()?);
        }
        Ok(request)
    }

    fn history(&self) -> Result<&History, Status> {
        self.history.as_ref().ok_or_else(|| Status::failed_precondition("this server keeps no history"))
    }

    /// A read of history, given up at `until`. It takes no turn, reads no lease and asks the node nothing. What went
    /// wrong is for the log: the store's own words are not for a browser.
    async fn recall<T>(&self, until: Instant, read: impl Future<Output = Result<T, StoreError>>) -> Result<T, Status> {
        let failed = match timeout_at(until, read).await {
            Ok(Ok(answer)) => return Ok(answer),
            Ok(Err(error)) => error.to_string(),
            Err(_) => format!("no answer before the call's {} s were up", HISTORY.as_secs()),
        };
        if let Some(times) = self.unanswered.happened() {
            warn!(times, "cannot read history: {failed}");
        }
        Err(did_not_answer())
    }

    /// Reads of object storage, which every call that makes them puts through here: one of the [`STORE_READS`]
    /// places, and [`HISTORY`] for the wait for it and the reads together. It takes no turn and asks the node nothing.
    /// `None`: the store did not answer in that time.
    async fn of_store<T>(&self, read: impl Future<Output = T>) -> Result<Option<T>, Status> {
        let until = Instant::now() + HISTORY;
        let Ok(Ok(_place)) = timeout_at(until, self.store_reads.acquire()).await else {
            return Err(Status::unavailable("this server's readers of the store are busy"));
        };
        Ok(timeout_at(until, read).await.ok())
    }

    /// How far history that just answered has got, and who says so.
    fn history_head(&self, reach: Reach) -> console::HistoryHead {
        let gaps = reach.gaps.into_iter().map(|gap| console::Gap { from_ms: gap.from, to_ms: gap.to });
        console::HistoryHead {
            seq: reach.seq,
            time_ms: reach.time,
            now_ms: clock::wall(),
            node: self.address.clone(),
            gaps: gaps.collect(),
        }
    }

    /// The node's answer, and who led when it was asked.
    async fn page(
        &self,
        read: impl FnOnce(Leads, Reply) -> Read + Send + 'static,
    ) -> Result<(Answer, Option<LeaderInfo>), Status> {
        // Before the turn: a database that does not answer must not make the node look busy.
        let leader = match timeout(LEASE_READ, self.gateway.store.leader()).await {
            Ok(Ok(leader)) => leader,
            failed => {
                if let Some(times) = self.unread.happened() {
                    warn!(times, "cannot read the lease: {failed:?}");
                }
                return Err(Status::unavailable(
                    "the journal's database did not answer, so this server cannot say who leads",
                ));
            }
        };
        let turn = self.turn().await?;
        let pages = self.clone();
        // A task of its own, so that the turn lasts until the node has answered: when a browser gives up, this future
        // is dropped, but its question stays in the node's queue.
        let asked = tokio::spawn(async move {
            let _turn = turn;
            let agents = pages.agents(leader.as_ref()).await;
            let leads = Leads { epoch: leader.as_ref().map(|leader| leader.epoch), agents };
            Ok((pages.gateway.read(|reply| read(leads, reply)).await?, leader))
        });
        asked.await.map_err(|_| Status::internal("the page could not be built"))?
    }

    async fn turn(&self) -> Result<OwnedSemaphorePermit, Status> {
        let turn = timeout(TURN, self.turns.clone().acquire_owned()).await.ok().and_then(Result::ok);
        let busy = || Status::unavailable("this server is busy with other pages, so it did not build this one");
        turn.ok_or_else(busy)
    }

    /// A place for what is built of a past run's rows. Taken before they are read, so that the rows of no more runs
    /// than these are held either.
    async fn place(&self, until: Instant, run: RunId) -> Result<OwnedSemaphorePermit, Status> {
        if let Ok(Ok(place)) = timeout_at(until, self.past_pages.clone().acquire_owned()).await {
            return Ok(place);
        }
        if let Some(times) = self.crowded.happened() {
            let waited = HISTORY.as_secs();
            warn!(times, run, "a past run was refused: {waited} s in the queue for {PAST_PAGES} places to build pages");
        }
        Err(did_not_answer())
    }

    /// Looks up a task of a run, for its data or its log: `read` asks the node, and `held` takes the node's answer.
    /// History is read for a run that ended without the node having what is asked, and when the node says nothing.
    async fn task_of<T>(
        &self,
        run: RunId,
        read: impl FnOnce(Reply) -> Read + Send + 'static,
        held: impl FnOnce(Answer) -> Result<Held<T>, Status>,
    ) -> Result<Looked<T>, Status> {
        let asked = async {
            let (turn, gateway) = (self.turn().await?, self.gateway.clone());
            // A task of its own, as for a page.
            let asked = tokio::spawn(async move {
                let _turn = turn;
                gateway.read(read).await
            });
            asked.await.map_err(|_| Status::internal("the data could not be read"))?
        };
        let late = || Err(Status::unavailable("this server did not say in time whether it has this run"));
        // When the run ended, if the node knows, or why the node said nothing: history may have the run all the same.
        let ended = match timeout(NODE, asked).await.unwrap_or_else(|_| late()) {
            Ok(answer) => match held(answer)? {
                Held::Data(data) => return Ok(Looked::Node(data)),
                Held::NoTask => return Err(no_task()),
                Held::Ended(at) => Ok(Some(at)),
                Held::Unknown => Ok(None),
            },
            Err(silent) => Err(silent),
        };

        let history = match (self.history(), &ended) {
            (Err(_), Err(silent)) => return Err(silent.clone()),
            (history, _) => history?,
        };
        // One limit for the wait for a place and for the reads of history.
        let until = Instant::now() + HISTORY;
        let place = self.place(until, run).await?;
        let (reach, pinned) = self.recall(until, history.pinned(run)).await?;
        let pinned = pinned.ok_or_else(|| match ended {
            Err(silent) => silent,
            Ok(Some(at)) if reach.time <= at => {
                Status::unavailable("history has not read as far as the end of this run yet")
            }
            Ok(_) => Status::not_found("this server has no such unfinished run, and history no such run that ended"),
        })?;
        Ok(Looked::History { pinned, place, until })
    }

    /// Works on the rows of a past run off the threads that schedule. Work that has begun cannot be stopped, so its
    /// place goes with it and is free when it is done, whether or not the browser still waits.
    async fn build<T: Send + 'static>(
        &self,
        place: OwnedSemaphorePermit,
        run: RunId,
        work: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
    ) -> Result<(OwnedSemaphorePermit, T), Status> {
        let built = tokio::task::spawn_blocking(move || (place, work()));
        let (place, built) = built.await.map_err(|_| Status::internal("the page could not be built"))?;
        // As during an upgrade, when a newer server wrote a flow that this one cannot read.
        let built = built.map_err(|error| {
            if let Some(times) = self.unshown.happened() {
                warn!(times, run, "cannot read a run of history: {error:#}");
            }
            Status::unavailable("this server cannot read what history holds of this run")
        })?;
        Ok((place, built))
    }

    /// The agents of the leader that holds the lease, as it tells them. `None` on that leader itself, which knows.
    async fn agents(&self, leader: Option<&LeaderInfo>) -> Option<Arc<Agents>> {
        let own = self.gateway.hub.leader().map(|(epoch, _)| epoch);
        let leader = leader.filter(|leader| own != Some(leader.epoch))?;
        let ask = async {
            let request = self.own(proto::GetAgentsRequest {}).ok()?;
            ask(&leader.address, AGENTS, async |mut control| control.get_agents(request).await).await.ok()
        };
        self.told.agents(leader.epoch, ask).await
    }

    /// Completes a page's head with what the node leaves to the listener.
    fn complete(&self, head: &mut Option<console::Head>, leader: Option<LeaderInfo>) {
        if let Some(head) = head {
            head.now_ms = clock::wall();
            head.node.clone_from(&self.address);
            head.epoch = leader.as_ref().map(|leader| leader.epoch);
            head.leader = leader.map(|leader| leader.address).unwrap_or_default();
        }
    }
}

/// Something that many requests may meet at once, and the log needs to hear of only now and then.
#[derive(Default)]
struct Paced(Mutex<(Option<Instant>, u32)>);

impl Paced {
    /// How often it happened since it was last logged, if it is time to log it again.
    fn happened(&self) -> Option<u32> {
        let mut last = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let (logged, times) = &mut *last;
        *times = times.saturating_add(1);
        if logged.is_some_and(|at| at.elapsed() < PACE) {
            return None;
        }
        *logged = Some(Instant::now());
        Some(std::mem::take(times))
    }
}

/// What the leader last said of its agents.
#[derive(Default)]
struct Told(Mutex<Option<(i64, Arc<Said>)>>);

/// When the leader had answered, and what. `None`: it did not. Empty while it is being asked.
type Said = OnceCell<(Instant, Option<Arc<Agents>>)>;

impl Told {
    /// Those of the leader of `epoch`: what was said within the last second, or else what `ask` brings, for which
    /// everybody waits who comes meanwhile. An answer of another epoch is none: its agents are not this leader's.
    async fn agents(&self, epoch: i64, ask: impl Future<Output = Option<Agents>>) -> Option<Arc<Agents>> {
        let said = {
            let mut last = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            let fresh = last
                .as_ref()
                .filter(|(of, said)| *of == epoch && said.get().is_none_or(|(at, _)| at.elapsed() < AGENTS));
            match fresh {
                Some((_, said)) => said.clone(),
                None => last.insert((epoch, Arc::default())).1.clone(),
            }
        };
        let answer = async {
            let agents = ask.await.filter(|agents| agents.epoch == epoch);
            (Instant::now(), agents.map(Arc::new))
        };
        said.get_or_init(|| answer).await.1.clone()
    }
}

/// Where a task of a run was found.
enum Looked<T> {
    /// What the node answered.
    Node(T),
    /// History has the run: what it is pinned to, a place to build from that, and how long history may still take.
    History { pinned: Pinned, place: OwnedSemaphorePermit, until: Instant },
}

fn no_task() -> Status {
    Status::not_found("the run's version of its flow has no such task")
}

type Marking = MapResponse<Channel, fn(response::Response<tonic::body::Body>) -> response::Response<tonic::body::Body>>;

/// Put on a refusal that the other side itself gave.
const REFUSED: &str = "ostro-refused";

/// tonic makes up a status for an answer that has none, such as a proxy's 502 or one that was cut off, and nothing in
/// that status says so. A server's refusal of a call like these is in the headers.
fn mark(mut response: response::Response<tonic::body::Body>) -> response::Response<tonic::body::Body> {
    if response.headers().contains_key("grpc-status") {
        response.headers_mut().insert(REFUSED, HeaderValue::from_static("1"));
    }
    response
}

/// Asks the `Control` of the leader at `address` once. An error is for the browser: the leader's refusal as it was, or
/// what became of the question.
async fn ask<T>(
    address: &str,
    within: Duration,
    request: impl AsyncFnOnce(ControlClient<Marking>) -> Answered<T>,
) -> Result<T, Status> {
    let deadline = Instant::now() + within;
    let connect = async { Endpoint::from_shared(address.to_owned())?.connect().await };
    let Ok(Ok(channel)) = timeout_at(deadline, connect).await else {
        return Err(Status::unavailable(format!("the leader at {address} did not answer, and nothing was changed")));
    };
    let control = ControlClient::new(channel.map_response(mark as _)).max_decoding_message_size(MAX_MESSAGE_BYTES);
    match timeout_at(deadline, request(control)).await {
        Ok(Ok(answer)) => Ok(answer.into_inner()),
        Ok(Err(refused)) if ostro_proto::is_standby(&refused) => {
            Err(Status::unavailable(format!("the server at {address} does not lead any more, and nothing was changed")))
        }
        // The person's own token was good, and they must not be told that it is not, or that they may not do this.
        Ok(Err(refused)) if refused.metadata().contains_key(identity::OF_SERVER) => Err(Status::unavailable(format!(
            "the leader at {address} refused this server itself, and nothing was changed: {}",
            refused.message()
        ))),
        Ok(Err(refused)) if refused.metadata().contains_key(REFUSED) => Err(bare(&refused)),
        _ => Err(Status::unavailable(format!(
            "the leader at {address} did not answer; the change may or may not have been made"
        ))),
    }
}

/// Without the metadata, which is for the clients of `Control`.
fn bare(status: &Status) -> Status {
    Status::new(status.code(), status.message())
}

/// The leader's address in a standby's refusal, if it knew one, or the refusal for the browser.
fn elsewhere(refused: &Status) -> Result<String, Status> {
    if !ostro_proto::is_standby(refused) {
        return Err(bare(refused));
    }
    let leader = refused.metadata().get(ostro_proto::LEADER).and_then(|leader| leader.to_str().ok());
    leader.map(str::to_owned).ok_or_else(|| Status::unavailable("no leader is known now, and nothing was changed"))
}

#[tonic::async_trait]
impl Console for Pages {
    async fn get_overview(&self, _: Request<console::GetOverviewRequest>) -> Answered<console::Overview> {
        match self.page(|leads, reply| Read::Overview { leads, reply }).await? {
            (Answer::Overview(overview), leader) => {
                let mut overview = Arc::unwrap_or_clone(overview); // the node hands one out several times
                self.complete(&mut overview.head, leader);
                Ok(Response::new(overview))
            }
            (other, _) => Err(unexpected(other)),
        }
    }

    async fn get_flow(&self, request: Request<console::GetFlowRequest>) -> Answered<console::FlowPage> {
        let flow = request.into_inner().flow;
        match self.page(|leads, reply| Read::Flow { flow, leads, reply }).await? {
            (Answer::Flow(Some(mut page)), leader) => {
                self.complete(&mut page.head, leader);
                Ok(Response::new(page))
            }
            (Answer::Flow(None), _) => Err(Status::not_found("no flow of this name was ever published")),
            (other, _) => Err(unexpected(other)),
        }
    }

    async fn get_run(&self, request: Request<console::GetRunRequest>) -> Answered<console::RunPage> {
        let console::GetRunRequest { run, specs_of } = request.into_inner();
        match self.page(move |leads, reply| Read::RunPage { run, specs_of, leads, reply }).await? {
            (Answer::RunPage(Some(mut page)), leader) => {
                self.complete(&mut page.head, leader);
                Ok(Response::new(page))
            }
            (Answer::RunPage(None), _) => Err(Status::not_found(
                "this server knows no such run: it never existed, it ended before this server started following the journal, \
                 or too many runs have ended since",
            )),
            (other, _) => Err(unexpected(other)),
        }
    }

    async fn trigger(&self, request: Request<console::TriggerRequest>) -> Answered<console::TriggerReply> {
        let caller = identity::caller(&request)?;
        let console::TriggerRequest { flow, key, params_json } = request.into_inner();
        let request = proto::TriggerRequest { flow, key, params_json };
        let here = self.gateway.trigger(identity::from(&caller, request.clone())).await;
        let proto::TriggerReply { run, existed } = match here {
            Ok(reply) => reply.into_inner(),
            Err(refused) => {
                let (leader, request) = (elsewhere(&refused)?, self.passed_on(&caller, request)?);
                ask(&leader, CHANGE, async |mut control| control.trigger(request).await).await?
            }
        };
        Ok(Response::new(console::TriggerReply { run, existed }))
    }

    async fn cancel(&self, request: Request<console::CancelRequest>) -> Answered<console::CancelReply> {
        let caller = identity::caller(&request)?;
        let request = proto::CancelRequest { run: request.into_inner().run };
        if let Err(refused) = self.gateway.cancel(identity::from(&caller, request)).await {
            let (leader, request) = (elsewhere(&refused)?, self.passed_on(&caller, request)?);
            ask(&leader, CHANGE, async |mut control| control.cancel(request).await).await?;
        }
        Ok(Response::new(console::CancelReply {}))
    }

    async fn set_paused(&self, request: Request<console::SetPausedRequest>) -> Answered<console::SetPausedReply> {
        let caller = identity::caller(&request)?;
        let console::SetPausedRequest { flow, paused } = request.into_inner();
        let request = proto::SetPausedRequest { flow, paused };
        if let Err(refused) = self.gateway.set_paused(identity::from(&caller, request.clone())).await {
            let (leader, request) = (elsewhere(&refused)?, self.passed_on(&caller, request)?);
            ask(&leader, CHANGE, async |mut control| control.set_paused(request).await).await?;
        }
        Ok(Response::new(console::SetPausedReply {}))
    }

    async fn who_am_i(&self, request: Request<console::WhoAmIRequest>) -> Answered<console::WhoAmIReply> {
        let (access, caller) = (access::known(&request)?, identity::caller(&request).ok());
        let (metadata, extensions, _) = request.into_parts();
        let callers: &Callers = extensions.get().ok_or_else(|| Status::internal("nobody asked who calls"))?;
        let mut mine = match &caller {
            Some(caller) => access.shown(caller).await?,
            None => proto::MyAccess { decided_by: access.decided_by().into(), ..Default::default() },
        };
        if !callers.are_asked() {
            (mine.name, mine.proven) = Default::default(); // it is the word for nobody, and not a name
        }
        // One that does not count is no caller's.
        let session = caller.and_then(|_| callers.session(&metadata.into_headers()).ok().flatten());
        Ok(Response::new(console::WhoAmIReply {
            name: mine.name,
            groups: mine.groups,
            proven: mine.proven,
            roles: mine.roles,
            permissions: mine.permissions,
            decided_by: mine.decided_by,
            asked: callers.are_asked(),
            ways: signin::ways(callers),
            expires_ms: session.map(|session| i64::try_from(session.exp.saturating_mul(1000)).unwrap_or(i64::MAX)),
        }))
    }

    async fn list_ended_runs(&self, request: Request<console::ListEndedRunsRequest>) -> Answered<console::EndedRuns> {
        let history = self.history()?;
        let console::ListEndedRunsRequest { flow, states, key_start, before_ms, before_run } = request.into_inner();
        let ends = states.into_iter().map(end_of).collect::<Result<Vec<_>, _>>()?;
        let wanted = Wanted {
            flow: asked_name("flow", &flow)?,
            ends: &ends,
            key_start: asked_name("key_start", &key_start)?,
            before: before_ms.map(|ms| (ms, before_run)),
            most: ENDED as i64 + 1, // one more tells that there are older ones
        };
        let (reach, mut runs) = self.recall(Instant::now() + HISTORY, history.ended(&wanted)).await?;
        let more = runs.len() > ENDED;
        runs.truncate(ENDED);
        let runs = runs.into_iter().map(past::row).collect();
        Ok(Response::new(console::EndedRuns { history: Some(self.history_head(reach)), runs, more }))
    }

    async fn get_recent_runs(&self, request: Request<console::GetRecentRunsRequest>) -> Answered<console::RecentRuns> {
        let history = self.history()?;
        let console::GetRecentRunsRequest { flow, most } = request.into_inner();
        if most as usize > ENDED {
            return Err(Status::invalid_argument(format!("most: {ENDED} runs at most")));
        }
        let flow = asked_name("flow", &flow)?;
        // Read once, so that the period counted from is exactly the day before the time that the answer gives.
        let now_ms = clock::wall();
        let since = now_ms - DAY_MS;
        let read = history.recent(flow, i64::from(most), since);
        let (reach, runs, failed) = self.recall(Instant::now() + HISTORY, read).await?;
        Ok(Response::new(console::RecentRuns {
            history: Some(console::HistoryHead { now_ms, ..self.history_head(reach) }),
            runs: runs.into_iter().map(past::row).collect(),
            failed: u32::try_from(failed).unwrap_or(u32::MAX),
            failed_since_ms: since,
        }))
    }

    async fn get_past_run(&self, request: Request<console::GetPastRunRequest>) -> Answered<console::PastRun> {
        let history = self.history()?;
        let run = request.into_inner().run;
        // One limit for the wait for a place and for the read.
        let until = Instant::now() + HISTORY;
        let place = self.place(until, run).await?;
        let (reach, found) = self.recall(until, history.past(run)).await?;
        let found = found.ok_or_else(|| Status::not_found("history has no such run that ended"))?;
        let (_, (page, attempts_left_out)) = self.build(place, run, move || past::page(found)).await?;
        let history = Some(self.history_head(reach));
        Ok(Response::new(console::PastRun { history, page: Some(page), attempts_left_out }))
    }

    async fn get_task_data(&self, request: Request<console::GetTaskDataRequest>) -> Answered<console::TaskData> {
        let console::GetTaskDataRequest { run, task } = request.into_inner();
        let wanted = task.clone();
        let read = move |reply| Read::TaskData { run, task: wanted, reply };
        let held = |answer| match answer {
            Answer::TaskData(held) => Ok(held),
            other => Err(unexpected(other)),
        };
        let (pinned, place, until) = match self.task_of(run, read, held).await? {
            Looked::Node(data) => return Ok(Response::new(data)),
            Looked::History { pinned, place, until } => (pinned, place, until),
        };
        let (place, asked) = self.build(place, run, move || past::asked(&pinned, &task)).await?;
        let asked = asked.ok_or_else(no_task)?;
        let kept = self.recall(until, self.history()?.outputs(run, &asked.positions)).await?;
        let (_, data) = self.build(place, run, move || past::data(&asked, &kept)).await?;
        Ok(Response::new(data))
    }

    async fn get_source(&self, request: Request<console::GetSourceRequest>) -> Answered<console::Source> {
        let hash = request.into_inner().code_hash;
        if !is_sha256(&hash) {
            return Err(Status::invalid_argument("code_hash: 64 lower-case hex digits"));
        }
        let none = || Status::failed_precondition("this server has no object storage, so it has no source");
        let storage = self.storage.as_ref().ok_or_else(none)?;
        let damaged = || Status::data_loss("what is stored under this hash is not its source");
        let silent = || Status::unavailable("the store did not answer");
        let key = source_key(&hash);
        let read = storage.get(&key, MOST_SOURCE_BYTES, SystemTime::now());
        let (refused, why) = match self.of_store(read).await? {
            Some(Ok(Some(bytes))) => match String::from_utf8(bytes) {
                Ok(text) if sha256(text.as_bytes()) == hash => return Ok(Response::new(console::Source { text })),
                _ => (damaged(), "it is not UTF-8, or its SHA-256 is not its name".to_owned()),
            },
            Some(Ok(None)) => return Err(Status::not_found("no source is stored under this hash")),
            Some(Err(fault)) if fault == longer_than(MOST_SOURCE_BYTES) => (damaged(), fault.to_string()),
            Some(Err(fault @ Fault::Refused(_))) => {
                (Status::unavailable("the store refused the request"), fault.to_string())
            }
            Some(Err(fault @ Fault::Silent(_))) => (silent(), fault.to_string()),
            None => (silent(), format!("no answer before the call's {} s were up", HISTORY.as_secs())),
        };
        if let Some(times) = self.unsourced.happened() {
            warn!(times, hash, "cannot give a task's source: {why}");
        }
        Err(refused)
    }

    async fn get_task_log(&self, request: Request<console::GetTaskLogRequest>) -> Answered<console::TaskLog> {
        let console::GetTaskLogRequest { run, task, attempt, r#where: wanted } = request.into_inner();
        let none = || Status::failed_precondition("this server has no object storage, so it has no logs");
        let storage = self.storage.as_ref().ok_or_else(none)?;
        let (named, asked_for) = (task.clone(), task.clone());
        let read = move |reply| Read::TaskLog { run, task: named, reply };
        let held = |answer| match answer {
            Answer::TaskLog(held) => Ok(held),
            other => Err(unexpected(other)),
        };
        let logged = match self.task_of(run, read, held).await? {
            Looked::Node(logged) => logged,
            Looked::History { pinned, place, until } => {
                let (_place, asked) = self.build(place, run, move || past::asked(&pinned, &asked_for)).await?;
                let asked = asked.ok_or_else(no_task)?;
                let attempts = self.history()?.attempts(run, asked.position.into());
                asked.logged(self.recall(until, attempts).await?)
            }
        };
        if !(1..=logged.attempts).contains(&attempt) {
            return Err(Status::not_found("the task has had no attempt of this number"));
        }
        let key = |name: &str| log_key(&logged.namespace, &logged.flow, run, &task, attempt, name);
        // As the agent asks before it gives an attempt a file: with names that cannot be in a key nothing was stored.
        let Ok(prefix) = key(&log_chunk(0)).and_then(|_| key("")) else {
            let at = match wanted {
                Some(Where::From(at) | Where::Before(at)) => at,
                None => 0,
            };
            return Ok(Response::new(console::TaskLog { first: at, next: at, ..Default::default() }));
        };

        let mut reading = logs::Reading::default();
        let failed = match self.of_store(reading.read(storage, &prefix, wanted)).await? {
            Some(read) => read.err(),
            None => {
                let late = format!("no answer before the call's {} s were up", HISTORY.as_secs());
                Some(logs::Failed::Store(Fault::Silent(late)))
            }
        };
        if let Some(failed) = failed {
            let (refused, why) = match failed {
                logs::Failed::Damaged(why) => {
                    (Status::data_loss("what is stored as this attempt's log is damaged"), why.to_owned())
                }
                logs::Failed::Store(fault @ Fault::Refused(_)) => {
                    (Status::unavailable("the store refused the request"), fault.to_string())
                }
                logs::Failed::Store(fault) => (Status::unavailable("the store did not answer"), fault.to_string()),
            };
            if let Some(times) = self.unlogged.happened() {
                warn!(times, run, task, attempt, "cannot read a task's log: {why}");
            }
            // What was read is worth more to who is waiting than the error, which the next call meets again.
            if reading.is_empty() {
                return Err(refused);
            }
        }
        Ok(Response::new(reading.answer()))
    }
}

fn did_not_answer() -> Status {
    Status::unavailable("history did not answer")
}

/// The key of the object that holds the source whose SHA-256 is `hash`.
pub fn source_key(hash: &str) -> String {
    format!("source/{hash}")
}

/// Empty asks for any; anything else is held to what a name can be.
fn asked_name<'a>(what: &str, name: &'a str) -> Result<Option<&'a str>, Status> {
    let asked = Some(name).filter(|name| !name.is_empty());
    asked.map(|name| check_name(what, name).map(|()| name)).transpose()
}

/// The end that a state of the protocol names.
fn end_of(state: i32) -> Result<RunEnd, Status> {
    match console::RunState::try_from(state) {
        Ok(console::RunState::Succeeded) => Ok(RunEnd::Succeeded),
        Ok(console::RunState::Failed) => Ok(RunEnd::Failed),
        Ok(console::RunState::Cancelled) => Ok(RunEnd::Cancelled),
        _ => Err(Status::invalid_argument("states: a run that ended succeeded, failed or was cancelled")),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use std::io::Read as _;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::body::{Body, Bytes, to_bytes};
    use axum::http::request::Builder;
    use axum::http::{Method, Version};
    use ostro_blob::{LOG_END, log_chunk, log_key, testing};
    use ostro_core::fact::{Fact, SkipReason};
    use ostro_proto::console::get_task_log_request::Where;
    use ostro_proto::prost::Message;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;
    use crate::node::tests::Scratch;
    use crate::past::tests::kept;
    use crate::views::tests::{Node, flow, inline, input, output_of, task, values};

    const HOST: &str = "console.test:7481";
    const OVERVIEW: &str = "/ostro.console.v1.Console/GetOverview";
    const WEB: &str = "application/grpc-web+proto";

    /// A stand-in for the pages, which counts the calls that reach it.
    #[derive(Clone, Default)]
    struct Pages(Arc<AtomicUsize>);

    impl Pages {
        fn overview() -> console::Overview {
            let flow = |number| console::FlowRow { id: format!("flow{number}"), ..Default::default() };
            console::Overview { flows: (0..200).map(flow).collect(), ..Default::default() }
        }

        fn calls(&self) -> usize {
            self.0.load(Ordering::SeqCst)
        }

        fn called(&self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tonic::async_trait]
    impl Console for Pages {
        async fn get_overview(&self, _: Request<console::GetOverviewRequest>) -> Answered<console::Overview> {
            self.called();
            Ok(Response::new(Self::overview()))
        }

        async fn get_flow(&self, _: Request<console::GetFlowRequest>) -> Answered<console::FlowPage> {
            self.called();
            Err(Status::not_found("no such flow: 100%, naïve"))
        }

        async fn get_run(&self, _: Request<console::GetRunRequest>) -> Answered<console::RunPage> {
            self.called();
            Ok(Response::new(Default::default()))
        }

        async fn trigger(&self, _: Request<console::TriggerRequest>) -> Answered<console::TriggerReply> {
            self.called();
            Ok(Response::new(Default::default()))
        }

        async fn cancel(&self, _: Request<console::CancelRequest>) -> Answered<console::CancelReply> {
            self.called();
            Ok(Response::new(Default::default()))
        }

        async fn set_paused(&self, _: Request<console::SetPausedRequest>) -> Answered<console::SetPausedReply> {
            self.called();
            Ok(Response::new(Default::default()))
        }

        async fn who_am_i(&self, _: Request<console::WhoAmIRequest>) -> Answered<console::WhoAmIReply> {
            self.called();
            Ok(Response::new(Default::default()))
        }

        async fn list_ended_runs(&self, _: Request<console::ListEndedRunsRequest>) -> Answered<console::EndedRuns> {
            self.called();
            Ok(Response::new(Default::default()))
        }

        async fn get_past_run(&self, _: Request<console::GetPastRunRequest>) -> Answered<console::PastRun> {
            self.called();
            Ok(Response::new(Default::default()))
        }

        async fn get_recent_runs(&self, _: Request<console::GetRecentRunsRequest>) -> Answered<console::RecentRuns> {
            self.called();
            Ok(Response::new(Default::default()))
        }

        async fn get_task_data(&self, _: Request<console::GetTaskDataRequest>) -> Answered<console::TaskData> {
            self.called();
            Ok(Response::new(Default::default()))
        }

        async fn get_source(&self, _: Request<console::GetSourceRequest>) -> Answered<console::Source> {
            self.called();
            Ok(Response::new(Default::default()))
        }

        async fn get_task_log(&self, _: Request<console::GetTaskLogRequest>) -> Answered<console::TaskLog> {
            self.called();
            Ok(Response::new(Default::default()))
        }
    }

    /// The built app, and beside its directory a file that nobody may read. Removed when dropped.
    struct App(PathBuf);

    impl App {
        fn new(name: &str) -> Self {
            let root = std::env::temp_dir().join(format!("ostro_console_{name}_{}", std::process::id()));
            drop(std::fs::remove_dir_all(&root));
            std::fs::create_dir_all(root.join("dist/assets")).unwrap();
            std::fs::write(root.join("dist/index.html"), "<!doctype html>the page").unwrap();
            std::fs::write(root.join("dist/assets/app-1.js"), "export {};".repeat(100)).unwrap();
            std::fs::write(root.join("dist/plain.txt"), "plain").unwrap();
            std::fs::write(root.join("secret.txt"), "secret").unwrap();
            std::os::unix::fs::symlink(root.join("secret.txt"), root.join("dist/assets/out.txt")).unwrap();
            std::os::unix::fs::symlink(&root, root.join("dist/out")).unwrap();
            std::os::unix::fs::symlink("plain.txt", root.join("dist/within.txt")).unwrap();
            Self(root)
        }

        fn router(&self, pages: &Pages) -> Router {
            router(pages.clone(), self.0.join("dist"), vec![HOST.into(), "[::1]:7481".into()], Callers::default())
        }

        async fn ask(&self, pages: &Pages, request: axum::http::Request<Body>) -> (response::Parts, Bytes) {
            let (parts, body) = self.router(pages).oneshot(request).await.unwrap().into_parts();
            (parts, to_bytes(body, usize::MAX).await.unwrap())
        }

        async fn get(&self, path: &str) -> (response::Parts, Bytes) {
            self.ask(&Pages::default(), request(Method::GET, path).body(Body::empty()).unwrap()).await
        }
    }

    impl Drop for App {
        fn drop(&mut self) {
            drop(std::fs::remove_dir_all(&self.0));
        }
    }

    fn request(method: Method, path: &str) -> Builder {
        axum::http::Request::builder().method(method).uri(path).header("host", HOST)
    }

    /// A call as the page makes it.
    fn call(path: &str) -> Builder {
        let origin = format!("http://{HOST}");
        request(Method::POST, path).header("origin", origin).header("content-type", WEB).header("x-grpc-web", "1")
    }

    /// One message in gRPC-web's binary framing: a byte of flags, the length, the message.
    fn frame(message: &[u8]) -> Body {
        let length = u32::try_from(message.len()).unwrap().to_be_bytes();
        Body::from([&[0], &length[..], message].concat())
    }

    /// The frames of an answer: their flags and contents. The one with the high bit has the trailers.
    fn frames(mut body: &[u8]) -> Vec<(u8, &[u8])> {
        let mut frames = Vec::new();
        while let Some((head, rest)) = body.split_first_chunk::<5>() {
            let length = u32::from_be_bytes(*head.last_chunk().unwrap()) as usize;
            let (content, rest) = rest.split_at(length);
            frames.push((head[0], content));
            body = rest;
        }
        assert!(body.is_empty(), "half a frame: {body:?}");
        frames
    }

    /// Of the rules, not of the service: no gRPC status is in it.
    fn refused(parts: &response::Parts) -> StatusCode {
        assert!(!parts.headers.contains_key("grpc-status"), "{parts:?}");
        parts.status
    }

    #[tokio::test]
    async fn only_the_hosts_it_was_given_are_answered() {
        let (app, pages) = (App::new("hosts"), Pages::default());
        let ask = async |uri: &str, hosts: &[&str]| {
            let start = axum::http::Request::builder().uri(uri);
            let request = hosts.iter().fold(start, |request, host| request.header("host", *host));
            app.ask(&pages, request.body(Body::empty()).unwrap()).await.0.status
        };
        for host in [HOST, "CONSOLE.Test:7481", "[::1]:7481"] {
            assert_eq!(ask("/", &[host]).await, StatusCode::OK, "{host}");
        }
        for host in [
            "evil.test:7481",
            "console.test",
            "console.test:7482",
            "console.test.:7481",
            "console.test:7481.evil.test",
            "me@console.test:7481",
            "",
        ] {
            assert_eq!(ask("/", &[host]).await, StatusCode::FORBIDDEN, "{host}");
        }
        assert_eq!(ask("/", &[]).await, StatusCode::FORBIDDEN, "no host");
        assert_eq!(ask("/", &[HOST, "evil.test"]).await, StatusCode::FORBIDDEN, "two hosts");
        assert_eq!(ask("/", &["evil.test", HOST]).await, StatusCode::FORBIDDEN, "two hosts");
        // Over HTTP/2, and in a request line that names a whole address, the host is in the address.
        assert_eq!(ask("http://console.test:7481/", &[]).await, StatusCode::OK);
        assert_eq!(ask("http://console.test:7481/", &[HOST]).await, StatusCode::OK);
        assert_eq!(ask("http://evil.test:7481/", &[HOST]).await, StatusCode::FORBIDDEN);
        assert_eq!(ask("http://console.test:7481/", &["evil.test"]).await, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn a_call_needs_the_origin_of_the_page_itself() {
        let (app, pages) = (App::new("origins"), Pages::default());
        let ask = async |origins: &[&str]| {
            let start = request(Method::POST, OVERVIEW).header("content-type", WEB);
            let request = origins.iter().fold(start, |request, origin| request.header("origin", *origin));
            app.ask(&pages, request.body(frame(&[])).unwrap()).await.0
        };
        let right = format!("http://{HOST}");
        for origins in [
            &[][..],
            &["null"],
            &[""],
            &[HOST],
            &["http://evil.test:7481"],
            &["http://console.test"],
            &["http://console.test:7482"],
            // Another of its hosts, but not the one this request names.
            &["http://[::1]:7481"],
            &["file://console.test:7481"],
            &["http://console.test:7481/"],
            &["http://console.test:7481.evil.test"],
            &[&right, "http://evil.test"],
        ] {
            assert_eq!(refused(&ask(origins).await), StatusCode::FORBIDDEN, "{origins:?}");
        }
        // A name of somebody else's that leads here. To the browser, that page and this address are of one origin.
        let rebound = axum::http::Request::post(OVERVIEW).header("host", "evil.test:7481").header("content-type", WEB);
        let rebound = rebound.header("origin", "http://evil.test:7481").body(frame(&[])).unwrap();
        assert_eq!(refused(&app.ask(&pages, rebound).await.0), StatusCode::FORBIDDEN);
        assert_eq!(pages.calls(), 0);
        assert_eq!(ask(&[&right]).await.status, StatusCode::OK);
        assert_eq!(ask(&["https://console.test:7481"]).await.status, StatusCode::OK);
        assert_eq!(pages.calls(), 2);
    }

    /// Over HTTP/2 the translation of gRPC-web passes on whatever it does not know, so that alone keeps nothing out.
    #[tokio::test]
    async fn what_is_not_a_grpc_web_call_never_reaches_the_service() {
        let (app, pages) = (App::new("kinds"), Pages::default());
        for version in [Version::HTTP_11, Version::HTTP_2] {
            for kind in [
                None,
                Some("text/plain"),
                Some("application/json"),
                Some("application/x-www-form-urlencoded"),
                Some("application/grpc"),
                Some("application/grpc+proto"),
                Some("application/grpc-web+json"),
                Some("application/grpc-web-text"),
            ] {
                let mut request = call(OVERVIEW).version(version).body(frame(&[])).unwrap();
                request.headers_mut().remove("content-type");
                if let Some(kind) = kind {
                    request.headers_mut().insert("content-type", kind.parse().unwrap());
                }
                let (parts, _) = app.ask(&pages, request).await;
                assert_eq!(refused(&parts), StatusCode::UNSUPPORTED_MEDIA_TYPE, "{version:?} {kind:?}");
            }
            for method in [Method::GET, Method::HEAD] {
                let mut request = call(OVERVIEW).version(version).body(frame(&[])).unwrap();
                *request.method_mut() = method.clone();
                let (parts, body) = app.ask(&pages, request).await;
                assert_eq!(refused(&parts), StatusCode::METHOD_NOT_ALLOWED, "{version:?} {method}");
                assert!(body.is_empty());
            }
        }
        assert_eq!(pages.calls(), 0);
    }

    #[tokio::test]
    async fn other_methods_are_refused_and_a_preflight_gets_no_permission() {
        let (app, pages) = (App::new("methods"), Pages::default());
        for path in ["/", OVERVIEW] {
            for method in ["OPTIONS", "PUT", "DELETE", "PATCH", "TRACE", "QUERY"] {
                let request = request(method.parse().unwrap(), path)
                    .header("origin", "http://evil.test")
                    .header("access-control-request-method", "POST")
                    .header("access-control-request-headers", "content-type,x-grpc-web");
                let (parts, _) = app.ask(&pages, request.body(Body::empty()).unwrap()).await;
                assert_eq!(parts.status, StatusCode::METHOD_NOT_ALLOWED, "{method} {path}");
                assert!(!parts.headers.keys().any(|name| name.as_str().starts_with("access-control")), "{parts:?}");
            }
        }
        let post = call("/").body(frame(&[])).unwrap();
        assert_eq!(app.ask(&pages, post).await.0.status, StatusCode::METHOD_NOT_ALLOWED, "a file takes no POST");
        assert_eq!(pages.calls(), 0);
    }

    #[tokio::test]
    async fn every_answer_has_the_headers_and_none_opens_it_to_another_origin() {
        let (app, pages) = (App::new("headers"), Pages::default());
        let empty = |builder: Builder| builder.body(Body::empty()).unwrap();
        let flow = "/ostro.console.v1.Console/GetFlow";
        for (request, status) in [
            (empty(request(Method::GET, "/")), 200),
            (empty(request(Method::GET, "/assets/app-1.js")), 200),
            (empty(request(Method::GET, OVERVIEW)), 405),
            (empty(request(Method::DELETE, "/")), 405),
            (empty(axum::http::Request::builder().uri("/")), 403),
            (empty(request(Method::POST, OVERVIEW)), 403),
            (empty(request(Method::POST, OVERVIEW).header("origin", format!("http://{HOST}"))), 415),
            (call(OVERVIEW).body(frame(&[])).unwrap(), 200),
            (call(flow).body(frame(&[])).unwrap(), 200),
        ] {
            let what = format!("{} {}", request.method(), request.uri());
            let (parts, _) = app.ask(&pages, request).await;
            assert_eq!(parts.status, status, "{what}");
            let all = |name| parts.headers.get_all(name).iter().map(|v| v.to_str().unwrap()).collect::<Vec<_>>();
            assert_eq!(
                all("content-security-policy"),
                ["default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; \
                  frame-ancestors 'none'; base-uri 'none'; form-action 'none'"],
                "{what}"
            );
            assert_eq!(all("x-content-type-options"), ["nosniff"], "{what}");
            assert_eq!(all("referrer-policy"), ["no-referrer"], "{what}");
            assert!(!parts.headers.keys().any(|name| name.as_str().starts_with("access-control")), "{what}: {parts:?}");
        }
    }

    #[tokio::test]
    async fn the_page_is_asked_for_anew_and_its_assets_are_kept() {
        let app = App::new("files");
        let header = |parts: &response::Parts, name| parts.headers[name].to_str().unwrap().to_owned();
        // The last three: a name nobody has, also where assets are, must not be kept as if it were one.
        for path in ["/", "/index.html", "/runs/5", "/assets", "/assets/gone-2.js", "/ostro.v2.Control/PutFlow"] {
            let (parts, body) = app.get(path).await;
            assert_eq!((parts.status, &body[..]), (StatusCode::OK, &b"<!doctype html>the page"[..]), "{path}");
            assert_eq!(header(&parts, "cache-control"), "no-cache", "{path}");
            assert_eq!(header(&parts, "content-type"), "text/html; charset=utf-8", "{path}");
        }
        let (parts, body) = app.get("/assets/app-1.js").await;
        assert_eq!(&body[..], "export {};".repeat(100).as_bytes());
        assert_eq!(header(&parts, "cache-control"), "public, max-age=31536000, immutable");
        assert_eq!(header(&parts, "content-type"), "text/javascript; charset=utf-8");
        let (parts, body) = app.get("/within.txt").await;
        assert_eq!((&body[..], header(&parts, "cache-control").as_str()), (&b"plain"[..], "no-cache"));
        let head = request(Method::HEAD, "/runs/5").body(Body::empty()).unwrap();
        let (parts, body) = app.ask(&Pages::default(), head).await;
        assert_eq!((parts.status, body.len()), (StatusCode::OK, 0));
    }

    #[tokio::test]
    async fn no_path_leaves_the_directory() {
        let app = App::new("paths");
        let secret = app.0.join("secret.txt").to_str().unwrap().to_owned();
        for path in [
            "/../secret.txt",
            "/assets/../../secret.txt",
            "/%2e%2e/secret.txt",
            "/..%2fsecret.txt",
            "/assets/%2e%2e/%2E%2E/secret.txt",
            "/..%5csecret.txt",
            // This stays inside, but the page would be kept as if it were an asset.
            "/assets/../index.html",
            &format!("/{secret}"),
            &secret,
            // Links inside the directory that lead out of it.
            "/assets/out.txt",
            "/out/secret.txt",
            "/out/dist/plain.txt/../../secret.txt",
        ] {
            let (parts, body) = app.get(path).await;
            assert_eq!((parts.status, &body[..]), (StatusCode::OK, &b"<!doctype html>the page"[..]), "{path}");
            assert_eq!(parts.headers["cache-control"], "no-cache", "{path}");
        }
    }

    #[tokio::test]
    async fn a_call_is_answered_plain_or_packed_as_the_browser_asked() {
        let (app, pages) = (App::new("calls"), Pages::default());
        let ask = async |accepts: Option<&str>| {
            let request = accepts.map_or(call(OVERVIEW), |accepts| call(OVERVIEW).header("accept-encoding", accepts));
            let (parts, body) = app.ask(&pages, request.body(frame(&[])).unwrap()).await;
            assert_eq!(parts.status, StatusCode::OK, "{accepts:?}");
            assert_eq!(parts.headers["content-type"], WEB, "{accepts:?}");
            assert!(!parts.headers.contains_key("grpc-encoding"), "the browser's client cannot read it: {parts:?}");
            (parts, body)
        };
        let check = |body: &[u8]| {
            let frames = frames(body);
            let [(0, message), (0x80, trailers)] = frames[..] else { panic!("{frames:?}") };
            assert_eq!(console::Overview::decode(message).unwrap(), Pages::overview());
            assert_eq!(std::str::from_utf8(trailers).unwrap(), "grpc-status:0\r\n");
        };
        for accepts in [None, Some("identity"), Some("gzip;q=0"), Some("br")] {
            let (parts, body) = ask(accepts).await;
            assert!(!parts.headers.contains_key("content-encoding"), "{accepts:?}: {parts:?}");
            check(&body);
        }
        let (parts, body) = ask(Some("gzip, deflate, br, zstd")).await;
        assert_eq!(parts.headers["content-encoding"], "gzip");
        let mut plain = Vec::new();
        flate2::read::GzDecoder::new(&body[..]).read_to_end(&mut plain).unwrap();
        assert!(body.len() < plain.len(), "{} of {}", body.len(), plain.len());
        check(&plain);
        let request = request(Method::GET, "/assets/app-1.js").header("accept-encoding", "gzip");
        let (parts, _) = app.ask(&pages, request.body(Body::empty()).unwrap()).await;
        assert_eq!(parts.headers["content-encoding"], "gzip");
    }

    /// The browser's client reads the refusal of an answer without a message from its headers.
    #[tokio::test]
    async fn a_refusal_reaches_the_browser_with_its_code_and_message() {
        let (app, pages) = (App::new("refusals"), Pages::default());
        let request = call("/ostro.console.v1.Console/GetFlow").body(frame(&[])).unwrap();
        let (parts, body) = app.ask(&pages, request).await;
        assert_eq!((parts.status, body.len()), (StatusCode::OK, 0));
        assert_eq!(parts.headers["grpc-status"], "5");
        assert_eq!(parts.headers["grpc-message"], "no%20such%20flow:%20100%25,%20na%C3%AFve");
    }

    #[tokio::test]
    async fn no_other_service_is_there() {
        let (app, pages) = (App::new("services"), Pages::default());
        for path in ["/ostro.v2.Control/PutFlow", "/ostro.v2.Control/Trigger", "/grpc.health.v1.Health/Check"] {
            let (parts, body) = app.ask(&pages, call(path).body(frame(&[])).unwrap()).await;
            assert_eq!((refused(&parts), body.len()), (StatusCode::METHOD_NOT_ALLOWED, 0), "{path}");
        }
        let (parts, _) = app.ask(&pages, call("/ostro.console.v1.Console/PutFlow").body(frame(&[])).unwrap()).await;
        assert_eq!(parts.headers["grpc-status"], "12", "unimplemented");
        assert_eq!(pages.calls(), 0);
    }

    #[tokio::test]
    async fn a_message_over_the_limit_is_refused() {
        let (app, pages) = (App::new("sizes"), Pages::default());
        let (parts, _) = app.ask(&pages, call(OVERVIEW).body(frame(&vec![0; MAX_MESSAGE_BYTES + 1])).unwrap()).await;
        assert_eq!(parts.headers["grpc-status"], "11", "out of range: {parts:?}");
        assert_eq!(pages.calls(), 0);
    }

    /// The clock of the test runs ahead by itself while everybody waits.
    #[tokio::test(start_paused = true)]
    async fn a_body_that_never_ends_is_not_waited_for() {
        let (app, pages) = (App::new("stalled"), Pages::default());
        // A byte every 20 s: each piece comes in time.
        let bytes = tokio_stream::StreamExt::throttle(tokio_stream::iter(vec![0u8; 100]), Duration::from_secs(20));
        let bytes = tokio_stream::StreamExt::map(bytes, |byte| Ok::<_, std::convert::Infallible>(vec![byte]));
        let start = Instant::now();
        let (parts, _) = app.ask(&pages, call(OVERVIEW).body(Body::from_stream(bytes)).unwrap()).await;
        assert_eq!(parts.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(parts.headers["grpc-status"], "14");
        assert_eq!(parts.headers["content-type"], WEB);
        assert!(parts.headers["grpc-message"].to_str().unwrap().contains("30%20s"), "{parts:?}");
        assert_eq!(parts.headers[CONTENT_SECURITY_POLICY], POLICY);
        assert_eq!(parts.headers[X_CONTENT_TYPE_OPTIONS], "nosniff");
        assert_eq!(parts.headers[REFERRER_POLICY], "no-referrer");
        assert_eq!(start.elapsed().as_secs(), REQUEST.as_secs());
        assert_eq!(pages.calls(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn what_happens_all_the_time_is_logged_now_and_then_with_its_count() {
        let paced = Paced::default();
        assert_eq!([(); 4].map(|()| paced.happened()), [Some(1), None, None, None]);
        tokio::time::advance(PACE).await;
        assert_eq!([(); 2].map(|()| paced.happened()), [Some(4), None]);
    }

    fn told(epoch: i64) -> Agents {
        Agents { epoch, ..Default::default() }
    }

    #[tokio::test]
    async fn the_leader_is_asked_for_its_agents_once_a_second_whoever_asks() {
        let (kept, asked) = (Told::default(), AtomicUsize::new(0));
        let ask = |epoch, answer: Option<Agents>| {
            kept.agents(epoch, async {
                asked.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(50)).await;
                answer
            })
        };
        // Those who come while it is being asked wait for the same answer, and those just after get it too.
        let known = || Some(told(7));
        let (a, b, c) = tokio::join!(ask(7, known()), ask(7, known()), ask(7, known()));
        assert!([a, b, c, ask(7, known()).await].iter().all(|agents| agents.as_deref() == Some(&told(7))));
        assert_eq!(asked.load(Ordering::SeqCst), 1);
        // The next leader is another one to ask, and what a leader of another term says of its agents is not kept.
        assert_eq!(ask(8, known()).await, None);
        assert_eq!(asked.load(Ordering::SeqCst), 2);
        assert_eq!(ask(8, Some(told(8))).await, None, "within the second, no answer is kept too");
        assert_eq!(asked.load(Ordering::SeqCst), 2);
        tokio::time::sleep(AGENTS).await;
        assert_eq!(ask(8, Some(told(8))).await.as_deref(), Some(&told(8)));
        assert_eq!(asked.load(Ordering::SeqCst), 3);
    }

    /// A server at an address of its own, which answers every call with this.
    async fn answers(answer: HttpResponse) -> String {
        let (head, _) = answer.into_parts();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let router = Router::new().fallback(move || {
            let head = head.clone();
            async move { HttpResponse::from_parts(head, Body::empty()) }
        });
        let incoming = tonic::transport::server::TcpIncoming::from(listener);
        tokio::spawn(tonic::transport::Server::builder().add_routes(router.into()).serve_with_incoming(incoming));
        address
    }

    async fn cancel(address: &str) -> Status {
        let request = proto::CancelRequest { run: 1 };
        ask(address, Duration::from_millis(500), async |mut control| control.cancel(request).await).await.unwrap_err()
    }

    #[tokio::test]
    async fn the_browser_is_told_what_became_of_a_change_that_was_passed_on() {
        // A refusal, word for word; also one that says the leader itself is not available.
        for refusal in [Status::not_found("no such: naïve"), Status::unavailable("the leader stepped down; perhaps")] {
            let mut sent = refusal.clone();
            sent.metadata_mut().insert("x-inner", "1".parse().unwrap());
            let heard = cancel(&answers(sent.into_http()).await).await;
            assert_eq!((heard.code(), heard.message()), (refusal.code(), refusal.message()));
            assert!(heard.metadata().is_empty(), "{heard:?}");
        }
        let address = answers(ostro_proto::standby_of("http://other.test").into_http()).await;
        let heard = cancel(&address).await;
        let message = format!("the server at {address} does not lead any more, and nothing was changed");
        assert_eq!((heard.code(), heard.message()), (tonic::Code::Unavailable, message.as_str()));
        assert!(heard.metadata().is_empty(), "{heard:?}");

        // The leader refuses this server, or the person. Only the second is the person's to hear as it is.
        for refusal in [Status::unauthenticated("no such"), Status::permission_denied("not in the group")] {
            let address = answers(refusal.clone().into_http()).await;
            let heard = cancel(&address).await;
            assert_eq!((heard.code(), heard.message()), (refusal.code(), refusal.message()));
            let mut of_server = refusal.clone();
            of_server.metadata_mut().insert(identity::OF_SERVER, "1".parse().unwrap());
            let address = answers(of_server.into_http()).await;
            let heard = cancel(&address).await;
            let said = refusal.message();
            let message =
                format!("the leader at {address} refused this server itself, and nothing was changed: {said}");
            assert_eq!((heard.code(), heard.message()), (tonic::Code::Unavailable, message.as_str()));
        }

        // Nobody listens; somebody accepts and never answers; somebody accepts and hangs up.
        let listener = async || tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gone, silent, hangs_up) = (listener().await, listener().await, listener().await);
        let at = |listener: &tokio::net::TcpListener| format!("http://{}", listener.local_addr().unwrap());
        let (nobody, silence, end) = (at(&gone), at(&silent), at(&hangs_up));
        drop(gone);
        tokio::spawn(async move {
            while let Ok((connection, _)) = hangs_up.accept().await {
                tokio::time::sleep(Duration::from_millis(50)).await;
                drop(connection);
            }
        });
        // Something between that answers for the leader, and an answer that lost its end: tonic makes up a status.
        let cut_off = [("content-type", "application/grpc")].into_response();
        let (between, cut_off) = (answers(StatusCode::BAD_GATEWAY.into_response()).await, answers(cut_off).await);
        let unknown = "; the change may or may not have been made";
        for (address, rest) in [
            (nobody, ", and nothing was changed"),
            (silence, unknown),
            (end, unknown),
            (between, unknown),
            (cut_off, unknown),
        ] {
            let start = Instant::now();
            let heard = cancel(&address).await;
            let message = format!("the leader at {address} did not answer{rest}");
            assert_eq!((heard.code(), heard.message()), (tonic::Code::Unavailable, message.as_str()));
            assert!(heard.metadata().is_empty(), "{heard:?}");
            assert!(start.elapsed() < Duration::from_secs(2));
        }
    }

    /// The calls of history wait for no turn, put nothing to the node, do not need the journal's database, where the
    /// lease is, say nothing of the store's own words, and are given up in time also when history's database has gone
    /// silent, which the read pool's limits do not see to.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_call_of_history_asks_the_node_nothing_and_is_given_up_in_time() {
        let Some(scratch) = Scratch::new("past_calls").await else { return };
        let (reads, asked) = tokio::sync::mpsc::channel(100);
        // The node's journal is gone: a call that needed the lease could not answer as below.
        let journal = Scratch::new("past_calls_journal").await.unwrap();
        let gateway = Gateway {
            store: journal.store().await,
            hub: Arc::new(crate::hub::Hub::new(reads)),
            keep: Default::default(),
        };
        journal.drop().await;

        let silent = silent_database().await;
        // And a database in which no server ever wrote history.
        for (url, at_least) in [(&scratch.url, Duration::ZERO), (&silent, HISTORY)] {
            let history = Some(History::new(url, 0).unwrap());
            let pages = super::Pages::new(gateway.clone(), "http://node.test".into(), history, None);
            // Every turn is taken: a call that wanted one would be told that this server is busy.
            let _turns = pages.turns.acquire_many(TURNS as u32).await.unwrap();
            let listed = pages.list_ended_runs(Request::new(Default::default()));
            let shown = pages.get_past_run(Request::new(console::GetPastRunRequest { run: 1 }));
            let latest = pages.get_recent_runs(Request::new(Default::default()));
            let start = Instant::now();
            let answers = timeout(2 * HISTORY, async { tokio::join!(listed, shown, latest) }).await;
            let (listed, shown, latest) = answers.expect("it was never given up");
            for refused in [listed.unwrap_err(), shown.unwrap_err(), latest.unwrap_err()] {
                assert_eq!((refused.code(), refused.message()), (tonic::Code::Unavailable, "history did not answer"));
            }
            assert!(start.elapsed() >= at_least, "{:?}", start.elapsed());
        }
        assert!(asked.is_empty());
        scratch.drop().await;
    }

    /// The URL of a Postgres that opens a session and then says nothing.
    async fn silent_database() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("postgres://who@{}/d?sslmode=disable", listener.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let (mut session, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let length = session.read_u32().await.unwrap();
                    session.read_exact(&mut vec![0; length as usize - 4]).await.unwrap();
                    // AuthenticationOk and ReadyForQuery.
                    session.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I").await.unwrap();
                    tokio::io::copy(&mut session, &mut tokio::io::sink()).await
                });
            }
        });
        url
    }

    /// Two past pages are built at a time, from before their rows are read: a third call waits for a place within the
    /// limit of a read, and is then told that history did not answer.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_third_past_page_waits_for_a_place_and_is_then_refused() {
        let Some((scratch, _, pages)) = with_a_past_run("past_crowded").await else { return };
        let shown = async || pages.get_past_run(Request::new(console::GetPastRunRequest { run: 1 })).await;
        assert_eq!(pages.past_pages.available_permits(), 2);
        // With one place taken there is one.
        let _first = pages.past_pages.acquire().await.unwrap();
        shown().await.unwrap();
        let second = pages.past_pages.acquire().await.unwrap();
        let start = Instant::now();
        let refused = timeout(2 * HISTORY, shown()).await.expect("it was never given up").unwrap_err();
        assert_eq!((refused.code(), refused.message()), (tonic::Code::Unavailable, "history did not answer"));
        assert!(start.elapsed() >= HISTORY, "{:?}", start.elapsed());
        drop(second);
        shown().await.unwrap();
        scratch.drop().await;
    }

    /// A browser that gives up while the rows are read frees its place at once.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_cancelled_call_of_a_past_page_gives_its_place_back() {
        let Some((scratch, _, pages)) = with_a_past_run("past_cancelled").await else { return };
        let history = Some(History::new(&silent_database().await, 0).unwrap());
        let pages = super::Pages { history, ..pages };
        let shown = || pages.get_past_run(Request::new(console::GetPastRunRequest { run: 1 }));
        let mut both = Box::pin(async { tokio::join!(shown(), shown()) });
        let taken = async {
            while pages.past_pages.available_permits() > 0 {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            answered = &mut both => unreachable!("answered before both places were taken: {answered:?}"),
            () = taken => {}
        }
        drop(both);
        assert_eq!(pages.past_pages.available_permits(), 2);
        scratch.drop().await;
    }

    /// Pages of a node whose history holds run 1, whose one task failed for good at its third attempt.
    async fn with_a_past_run(name: &str) -> Option<(Scratch, sqlx::PgPool, super::Pages)> {
        let mut node = Node::new(flow("f", &[task("a", serde_json::json!({}))], serde_json::json!({})));
        node.start(1);
        for retry in [true, true, false] {
            node.run(1, 0, "w");
            node.fail(1, 0, retry.then_some(node.at), None);
        }
        node.finish(1, RunEnd::Failed);
        of_history(&node, name).await
    }

    /// Pages of a node whose history holds what `node` wrote.
    async fn of_history(node: &Node, name: &str) -> Option<(Scratch, sqlx::PgPool, super::Pages)> {
        let (scratch, history) = kept(node, name).await?;
        let db = sqlx::PgPool::connect(&scratch.url).await.unwrap();
        let (reads, _) = tokio::sync::mpsc::channel(1);
        let gateway = Gateway {
            store: scratch.store().await,
            hub: Arc::new(crate::hub::Hub::new(reads)),
            keep: Default::default(),
        };
        let pages = super::Pages::new(gateway, "http://node.test".into(), Some(history), None);
        Some((scratch, db, pages))
    }

    /// These pages, asked of a node that answers as this one does.
    fn answered_by(pages: &super::Pages, node: Node, history: Option<History>) -> super::Pages {
        let (reads, mut asked) = tokio::sync::mpsc::channel(10);
        tokio::spawn(async move {
            while let Some(read) = asked.recv().await {
                node.answer(read);
            }
        });
        let store = pages.gateway.store.clone();
        let gateway = Gateway { store, hub: Arc::new(crate::hub::Hub::new(reads)), keep: Default::default() };
        super::Pages::new(gateway, "http://node.test".into(), history, None)
    }

    /// Run 1 ended, run 2 goes on. In both, `b` has read what `a` returned.
    fn returning() -> Node {
        let reads = serde_json::json!([output_of("x", "a", "return"), input("n", serde_json::json!({"constant": 1}))]);
        let tasks = [task("a", serde_json::json!({})), task("b", serde_json::json!({"inputs": reads}))];
        let mut node = Node::new(flow("f", &tasks, serde_json::json!({})));
        for run in [2, 1] {
            node.at += 10;
            node.start(run);
            node.run(run, 0, "w");
            node.returned(run, 0, vec![inline("return", run.into())]);
            node.run(run, 1, "w");
        }
        node.fail(1, 1, None, None);
        node.finish(1, RunEnd::Failed);
        node
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_tasks_data_is_the_nodes_while_the_run_goes_on_and_then_historys() {
        let Some((scratch, db, pages)) = of_history(&returning(), "data").await else { return };
        let pages = answered_by(&pages, returning(), pages.history.clone());
        let ask = async |pages: &super::Pages, run: i64, task: &str| {
            let request = console::GetTaskDataRequest { run, task: task.into() };
            pages.get_task_data(Request::new(request)).await.map(Response::into_inner)
        };
        let refused = async |pages: &super::Pages, run: i64, task: &str| {
            let refused = ask(pages, run, task).await.unwrap_err();
            (refused.code(), refused.message().to_owned())
        };
        for (run, from_history, given) in [(2, false, "2"), (1, true, "1")] {
            let data = ask(&pages, run, "b").await.unwrap();
            assert_eq!((data.from_history, data.outputs_recorded), (from_history, false), "run {run}");
            assert_eq!(values(&data.inputs), [("x", Some(given)), ("n", Some("1"))], "run {run}");
            let data = ask(&pages, run, "a").await.unwrap();
            assert_eq!((data.from_history, data.outputs_recorded), (from_history, true), "run {run}");
            assert_eq!(values(&data.outputs), [("return", Some(given))], "run {run}");
            let (code, message) = refused(&pages, run, "c").await;
            assert_eq!((code, &*message), (tonic::Code::NotFound, "the run's version of its flow has no such task"));
        }
        assert_eq!(refused(&pages, 3, "a").await.0, tonic::Code::NotFound, "no such run");
        assert_eq!(pages.past_pages.available_permits(), PAST_PAGES);

        // A node without history: what it has itself, and no more.
        let without = answered_by(&pages, returning(), None);
        assert_eq!(values(&ask(&without, 2, "a").await.unwrap().outputs), [("return", Some("2"))]);
        let none = (tonic::Code::FailedPrecondition, "this server keeps no history".to_owned());
        assert_eq!(refused(&without, 1, "a").await, none);

        // Written by a newer server: said in this server's own words.
        sqlx::query("update history.task set outputs_json = '[{}]'").execute(&db).await.unwrap();
        let unread = "this server cannot read what history holds of this run".to_owned();
        assert_eq!(refused(&pages, 1, "a").await, (tonic::Code::Unavailable, unread));

        // History has yet to read that the run ended: it is not said that there is no such run.
        let sql = "update history.run set state = 'running' where run = 1; update history.projected set time_ms = 5";
        sqlx::raw_sql(sql).execute(&db).await.unwrap();
        let behind = "history has not read as far as the end of this run yet".to_owned();
        assert_eq!(refused(&pages, 1, "a").await, (tonic::Code::Unavailable, behind));
        // It has read past the end, and lacks the run for a gap.
        sqlx::query("update history.projected set time_ms = 1000").execute(&db).await.unwrap();
        assert_eq!(refused(&pages, 1, "a").await.0, tonic::Code::NotFound);
        scratch.drop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_tasks_data_waits_for_a_place_and_is_given_up_in_time() {
        let Some((scratch, _, pages)) = of_history(&returning(), "data_late").await else { return };
        let ask = async |pages: &super::Pages| {
            let start = Instant::now();
            let request = console::GetTaskDataRequest { run: 1, task: "a".into() };
            let answer = timeout(2 * HISTORY, pages.get_task_data(Request::new(request))).await;
            let refused = answer.expect("it was never given up").unwrap_err();
            assert_eq!((refused.code(), refused.message()), (tonic::Code::Unavailable, "history did not answer"));
            assert!(start.elapsed() >= HISTORY, "{:?}", start.elapsed());
        };
        let crowded = answered_by(&pages, returning(), pages.history.clone());
        let _places = crowded.past_pages.acquire_many(PAST_PAGES as u32).await.unwrap();
        ask(&crowded).await;
        let silent = History::new(&silent_database().await, 0).unwrap();
        let silent = answered_by(&pages, returning(), Some(silent));
        ask(&silent).await;
        assert_eq!(silent.past_pages.available_permits(), PAST_PAGES);
        scratch.drop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_node_that_does_not_answer_does_not_keep_history_from_it() {
        let Some((scratch, _, refusing)) = of_history(&returning(), "data_silent").await else { return };
        let (reads, _asked) = tokio::sync::mpsc::channel(10);
        let gateway = Gateway { hub: Arc::new(crate::hub::Hub::new(reads)), ..refusing.gateway.clone() };
        let silent = |history| super::Pages::new(gateway.clone(), "http://node.test".into(), history, None);
        let with_history = silent(refusing.history.clone());
        let ask = async |pages: &super::Pages, run: i64| {
            let request = console::GetTaskDataRequest { run, task: "a".into() };
            let answer = timeout(HISTORY, pages.get_task_data(Request::new(request))).await;
            answer.expect("it waits for the node").map(Response::into_inner)
        };
        // More often than there are turns: the first questions keep theirs, since the node may yet answer them.
        for _ in 0..=TURNS {
            let data = ask(&with_history, 1).await.unwrap();
            assert!(data.from_history && data.outputs_recorded, "{data:?}");
        }
        assert_eq!(with_history.turns.available_permits(), 0);
        let data = ask(&refusing, 1).await.unwrap();
        assert!(data.from_history && data.outputs_recorded, "{data:?}");

        // One goes on, the other never was, and this server cannot tell which.
        let without = silent(None);
        for (pages, run) in [(&with_history, 2), (&with_history, 3), (&refusing, 2), (&without, 1)] {
            let refused = ask(pages, run).await.unwrap_err();
            assert_eq!(refused.code(), tonic::Code::Unavailable, "run {run}: {refused}");
        }
        assert_eq!(with_history.past_pages.available_permits(), PAST_PAGES);
        scratch.drop().await;
    }

    /// A newer server may have written what this one cannot read. The browser is told so in this server's own words:
    /// none of the store's, and no SQL.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_past_run_that_cannot_be_read_is_unavailable_in_the_servers_own_words() {
        let Some((scratch, db, pages)) = with_a_past_run("past_unread").await else { return };
        let shown = async || pages.get_past_run(Request::new(console::GetPastRunRequest { run: 1 })).await;
        let listed = async || pages.list_ended_runs(Request::new(Default::default())).await;
        let unavailable = |refused: Status, message: &str| {
            assert_eq!((refused.code(), refused.message()), (tonic::Code::Unavailable, message));
            assert!(refused.metadata().is_empty() && refused.details().is_empty(), "{refused:?}");
        };
        // A trigger that it does not know stops the page from being built. A list does not read it.
        sqlx::query("update history.run set trigger = 'webhook'").execute(&db).await.unwrap();
        unavailable(shown().await.unwrap_err(), "this server cannot read what history holds of this run");
        assert_eq!(listed().await.unwrap().into_inner().runs.len(), 1);
        // A cause of failure that it does not know stops the read itself, of the run and of a list that has it.
        sqlx::query("update history.attempt set failed_by = 'cosmic rays'").execute(&db).await.unwrap();
        unavailable(shown().await.unwrap_err(), "history did not answer");
        unavailable(listed().await.unwrap_err(), "history did not answer");
        scratch.drop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_past_run_says_how_many_attempts_it_leaves_out() {
        let Some((scratch, db, pages)) = with_a_past_run("past_left_out").await else { return };
        let shown = async || {
            let past = pages.get_past_run(Request::new(console::GetPastRunRequest { run: 1 })).await.unwrap();
            let past = past.into_inner();
            let drawn = past.page.unwrap().tasks[0].spans.iter().map(|span| span.attempt).collect::<Vec<_>>();
            (past.attempts_left_out, drawn)
        };
        assert_eq!(shown().await, (0, vec![1, 2, 3]));
        // As history answers for a run with more attempts than it reads at once: fewer than its task's row counts.
        sqlx::query("delete from history.attempt where number = 1").execute(&db).await.unwrap();
        assert_eq!(shown().await, (1, vec![2, 3]));
        scratch.drop().await;
    }

    /// The count's period is the day before the time that the answer gives, by the answering node's clock: of two runs
    /// that failed five minutes to either side of its start, one is counted. Both are listed.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_failed_runs_counted_are_those_of_the_last_24_hours() {
        const DAY: i64 = 86_400_000;
        let mut node = Node::new(flow("f", &[task("a", serde_json::json!({}))], serde_json::json!({})));
        let now = clock::wall();
        for (run, ended) in [(1, now - DAY - 300_000), (2, now - DAY + 300_000)] {
            node.at = ended;
            node.start(run);
            node.run(run, 0, "w");
            node.fail(run, 0, None, None);
            node.finish(run, RunEnd::Failed);
        }
        let Some((scratch, _, pages)) = of_history(&node, "recent_day").await else { return };
        let request = console::GetRecentRunsRequest { flow: String::new(), most: 2 };
        let recent = pages.get_recent_runs(Request::new(request)).await.unwrap().into_inner();
        let runs: Vec<_> = recent.runs.iter().map(|row| row.run).collect();
        assert_eq!((runs, recent.failed), (vec![2, 1], 1));
        let answered = recent.history.unwrap().now_ms;
        assert!(answered >= now);
        assert_eq!(recent.failed_since_ms, answered - DAY);
        scratch.drop().await;
    }

    /// Each answer of `GetSource`, whatever the node knows: it reads object storage alone.
    #[tokio::test(flavor = "multi_thread")]
    async fn source_is_given_as_stored_under_its_hash_or_not_at_all() {
        let Some(scratch) = Scratch::new("source").await else { return };
        let (reads, _asked) = tokio::sync::mpsc::channel(1);
        let gateway = Gateway {
            store: scratch.store().await,
            hub: Arc::new(crate::hub::Hub::new(reads)),
            keep: Default::default(),
        };
        let pages = |storage: Option<Storage>| {
            super::Pages::new(gateway.clone(), "http://node.test".into(), None, storage.map(Arc::new))
        };
        let ask = async |pages: &super::Pages, code_hash: &str| {
            let request = console::GetSourceRequest { code_hash: code_hash.into() };
            let answer = timeout(2 * TURN, pages.get_source(Request::new(request))).await;
            answer.expect("it was never given up").map(|answer| answer.into_inner().text)
        };
        let refused = async |pages: &super::Pages, code_hash: &str| {
            let refused = ask(pages, code_hash).await.unwrap_err();
            (refused.code(), refused.message().to_owned())
        };
        let hash = sha256(b"x");

        // Refused before anything else is looked at.
        let without = pages(None);
        let (upper, not_hex, outside) = (hash.to_uppercase(), "g".repeat(64), format!("../{}", &hash[3..]));
        for wrong in ["", "abc", &hash[1..], &format!("{hash}0"), &upper, &not_hex, &outside] {
            assert_eq!(refused(&without, wrong).await.0, tonic::Code::InvalidArgument, "{wrong:?}");
        }
        let none = (tonic::Code::FailedPrecondition, "this server has no object storage, so it has no source".into());
        assert_eq!(refused(&without, &hash).await, none);

        // A store that takes the connection and says nothing is given up sooner than the client's own limit.
        let mute = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let silent = pages(Some(testing::storage(&format!("http://{}", mute.local_addr().unwrap()))));
        let unanswered = (tonic::Code::Unavailable, "the store did not answer".to_owned());
        let start = Instant::now();
        assert_eq!(refused(&silent, &hash).await, unanswered);
        let took = start.elapsed();
        assert!(took >= Duration::from_secs(3) && took < Duration::from_secs(5), "{took:?}");
        // The connection is closed with it, so calls to a mute store do not collect them.
        let (mut given_up, _) = mute.accept().await.unwrap();
        let ended = timeout(Duration::from_secs(1), given_up.read_to_end(&mut Vec::new())).await;
        ended.expect("the connection stayed open").unwrap();
        // It takes no turn of the pages: with all of them taken it asks the store as ever.
        let turns = silent.turns.acquire_many(TURNS as u32).await.unwrap();
        assert_eq!(refused(&silent, &hash).await, unanswered);
        drop(turns);
        // With every place for reads of the store taken, it waits for one no longer than it would for the store.
        let places = silent.store_reads.acquire_many(STORE_READS as u32).await.unwrap();
        let busy = (tonic::Code::Unavailable, "this server's readers of the store are busy".to_owned());
        let start = Instant::now();
        assert_eq!(refused(&silent, &hash).await, busy);
        let took = start.elapsed();
        assert!(took >= Duration::from_secs(3) && took < Duration::from_secs(5), "{took:?}");
        drop(places);

        let Some(store) = testing::store() else { return scratch.drop().await };
        let bucket = testing::bucket(&store, "get-source", true);
        let put = async |key: &str, body: &[u8]| {
            testing::real(&store, &bucket).put(&source_key(key), body.to_vec(), SystemTime::now()).await.unwrap();
        };
        let stored = pages(Some(testing::real(&store, &bucket)));
        let nothing = (tonic::Code::NotFound, "no source is stored under this hash".into());
        assert_eq!(refused(&stored, &hash).await, nothing);
        let text = "def f() -> None:\n    print('\u{e9}')\n";
        let of_text = sha256(text.as_bytes());
        put(&of_text, text.as_bytes()).await;
        assert_eq!(ask(&stored, &of_text).await.unwrap(), text);

        // Not what was published: other bytes, bytes that are no text, and more than is ever stored.
        put(&hash, b"other").await;
        let binary = [0xff, 0xfe];
        put(&sha256(&binary), &binary).await;
        let long = vec![b'x'; MOST_SOURCE_BYTES + 1];
        put(&sha256(&long), &long).await;
        for damaged in [&hash, &sha256(&binary), &sha256(&long)] {
            let what = "what is stored under this hash is not its source".to_owned();
            assert_eq!(refused(&stored, damaged).await, (tonic::Code::DataLoss, what));
        }
        let longest = vec![b'x'; MOST_SOURCE_BYTES];
        put(&sha256(&longest), &longest).await;
        assert_eq!(ask(&stored, &sha256(&longest)).await.unwrap().len(), MOST_SOURCE_BYTES);

        // The store answers with an error: what it said stays in the log.
        let wrong = pages(Some(testing::with_secret(&store, &bucket, "not-the-secret")));
        let error = (tonic::Code::Unavailable, "the store refused the request".to_owned());
        assert_eq!(refused(&wrong, &of_text).await, error);
        scratch.drop().await;
    }

    /// Run 1 of flow `f`: `a` failed once and runs again, and `b`, which reads it, has had no attempt.
    fn logging() -> Node {
        let reads = serde_json::json!([output_of("x", "a", "return")]);
        let tasks = [task("a", serde_json::json!({})), task("b", serde_json::json!({"inputs": reads}))];
        let mut node = Node::new(flow("f", &tasks, serde_json::json!({})));
        node.start(1);
        node.run(1, 0, "w");
        node.fail(1, 0, Some(node.at), None);
        node.run(1, 0, "w");
        node
    }

    /// Pages that ask a node that answers as `node` does, and read logs from `storage`.
    fn logs_of(pages: &super::Pages, node: Node, history: Option<History>, storage: Option<Storage>) -> super::Pages {
        super::Pages { storage: storage.map(Arc::new), ..answered_by(pages, node, history) }
    }

    /// Writes an object of a log of run 1 of flow `f`, as its worker does.
    async fn stored_by(storage: &Storage, task: &str, attempt: u32, name: &str, body: &[u8]) {
        let key = log_key("n", "f", 1, task, attempt, name).unwrap();
        storage.put(&key, body.to_vec(), SystemTime::now()).await.unwrap();
    }

    fn end_of_log(chunks: u32, bytes: usize, cut: bool) -> Vec<u8> {
        serde_json::json!({"chunks": chunks, "bytes": bytes, "cut": cut}).to_string().into_bytes()
    }

    async fn log_of(
        pages: &super::Pages,
        run: i64,
        task: &str,
        attempt: u32,
        wanted: Option<Where>,
    ) -> Result<console::TaskLog, Status> {
        let request = console::GetTaskLogRequest { run, task: task.into(), attempt, r#where: wanted };
        let answer = timeout(2 * HISTORY, pages.get_task_log(Request::new(request))).await;
        answer.expect("it was never given up").map(Response::into_inner)
    }

    /// `text`, `first`, `next`, `ended`, `cut` and `bytes` of an answer for `a`'s second attempt.
    async fn part(pages: &super::Pages, wanted: Option<Where>) -> (String, u32, u32, bool, bool, u64) {
        let log = log_of(pages, 1, "a", 2, wanted).await.unwrap();
        let text = String::from_utf8_lossy(&log.text).into_owned();
        (text, log.first, log.next, log.ended, log.cut, log.bytes)
    }

    async fn no_log(pages: &super::Pages, run: i64, task: &str, attempt: u32) -> (tonic::Code, String) {
        let refused = log_of(pages, run, task, attempt, None).await.unwrap_err();
        (refused.code(), refused.message().to_owned())
    }

    /// Relays to the store at `to`, a connection for each request, and notes the first line of each. The `stall`th request and those after it are taken and never answered.
    async fn relay(to: &str, stall: usize) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let asked: Arc<Mutex<Vec<String>>> = Arc::default();
        let (to, noted) = (to.strip_prefix("http://").unwrap().to_owned(), asked.clone());
        tokio::spawn(async move {
            let mut unanswered = Vec::new();
            loop {
                let (mut client, _) = listener.accept().await.unwrap();
                let mut head = Vec::with_capacity(4096);
                client.read_buf(&mut head).await.unwrap();
                testing::closing(&mut head);
                let count = {
                    let mut noted = noted.lock().unwrap();
                    noted.push(String::from_utf8_lossy(&head).lines().next().unwrap().to_owned());
                    noted.len()
                };
                if count >= stall {
                    unanswered.push(client);
                    continue;
                }
                let to = to.clone();
                tokio::spawn(async move {
                    let mut store = tokio::net::TcpStream::connect(to).await.unwrap();
                    store.write_all(&head).await.unwrap();
                    drop(tokio::io::copy_bidirectional(&mut client, &mut store).await);
                });
            }
        });
        (address, asked)
    }

    /// The chunks a worker stored, asked for from a number, before one, and as the newest; the end once it is there.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_log_is_read_forward_and_back_as_its_worker_stored_it() {
        let Some(store) = testing::store() else { return };
        let Some((scratch, _, pages)) = of_history(&logging(), "log_parts").await else { return };
        let bucket = testing::bucket(&store, "log-parts", true);
        let worker = testing::real(&store, &bucket);
        let pages = logs_of(&pages, logging(), None, Some(testing::real(&store, &bucket)));
        let none = |first| (String::new(), first, first, false, false, 0);

        // Nothing is stored yet.
        assert_eq!(part(&pages, None).await, none(0));
        assert_eq!(part(&pages, Some(Where::From(0))).await, none(0));
        assert_eq!(part(&pages, Some(Where::Before(4))).await, none(4));

        for (number, line) in ["one\n", "two\n", "three\n"].into_iter().enumerate() {
            stored_by(&worker, "a", 2, &log_chunk(number as u32), line.as_bytes()).await;
        }
        let under_way = |text: &str, first, next| (text.to_owned(), first, next, false, false, 0);
        assert_eq!(part(&pages, None).await, under_way("one\ntwo\nthree\n", 0, 3));
        assert_eq!(part(&pages, Some(Where::From(1))).await, under_way("two\nthree\n", 1, 3));
        assert_eq!(part(&pages, Some(Where::Before(2))).await, under_way("one\ntwo\n", 0, 2));
        assert_eq!(part(&pages, Some(Where::From(3))).await, none(3));
        assert_eq!(part(&pages, Some(Where::From(9))).await, none(9));
        assert_eq!(part(&pages, Some(Where::From(u32::MAX))).await, none(u32::MAX));
        assert_eq!(part(&pages, Some(Where::Before(0))).await, none(0));
        // The attempt before is a log of its own.
        assert_eq!(log_of(&pages, 1, "a", 1, None).await.unwrap(), console::TaskLog::default());

        // What the task wrote is given as it is, text or not.
        let binary = [0xff, 0x00, 0x1b, b'['];
        stored_by(&worker, "a", 2, &log_chunk(3), &binary).await;
        assert_eq!(log_of(&pages, 1, "a", 2, Some(Where::From(3))).await.unwrap().text, binary);

        stored_by(&worker, "a", 2, LOG_END, &end_of_log(4, 18, false)).await;
        let ended = |text: &str, first, next, reached| (text.to_owned(), first, next, reached, false, 18);
        let tail = String::from_utf8_lossy(&binary).into_owned();
        let all = format!("one\ntwo\nthree\n{tail}");
        assert_eq!(part(&pages, None).await, ended(&all, 0, 4, true));
        assert_eq!(part(&pages, Some(Where::From(2))).await, ended(&format!("three\n{tail}"), 2, 4, true));
        assert_eq!(part(&pages, Some(Where::From(4))).await, ended("", 4, 4, true));
        // A number past the end of a log that ended is its end.
        assert_eq!(part(&pages, Some(Where::From(9))).await, ended("", 4, 4, true));
        assert_eq!(part(&pages, Some(Where::Before(9))).await, ended(&all, 0, 4, true));
        // Its size is told as soon as the end is stored, whether or not the answer reaches it.
        assert_eq!(part(&pages, Some(Where::Before(2))).await, ended("one\ntwo\n", 0, 2, false));
        assert_eq!(part(&pages, Some(Where::Before(0))).await, ended("", 0, 0, false));

        // An attempt that printed nothing.
        stored_by(&worker, "a", 1, LOG_END, &end_of_log(0, 0, false)).await;
        let nothing = console::TaskLog { ended: true, ..Default::default() };
        assert_eq!(log_of(&pages, 1, "a", 1, None).await.unwrap(), nothing);
        assert_eq!(log_of(&pages, 1, "a", 1, Some(Where::From(0))).await.unwrap(), nothing);
        scratch.drop().await;
    }

    /// Whole chunks, a MiB of them and 64 of them at most, forward and back.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_holds_whole_chunks_of_a_mib_and_64_of_them_at_most() {
        let Some(store) = testing::store() else { return };
        let Some((scratch, _, pages)) = of_history(&logging(), "log_bounds").await else { return };
        let bucket = testing::bucket(&store, "log-bounds", true);
        let worker = testing::real(&store, &bucket);
        let pages = logs_of(&pages, logging(), None, Some(testing::real(&store, &bucket)));
        let numbers = async |attempt: u32, wanted: Option<Where>, size: usize| {
            let log = log_of(&pages, 1, "a", attempt, wanted).await.unwrap();
            assert_eq!(log.text.len() % size, 0, "half a chunk");
            let found: Vec<u8> = log.text.chunks(size).map(|chunk| chunk[0]).collect();
            (found, log.first, log.next, log.ended, log.cut, log.bytes)
        };

        const CHUNK: usize = 256 * 1024;
        for number in 0..6u8 {
            stored_by(&worker, "a", 2, &log_chunk(number.into()), &vec![number; CHUNK]).await;
        }
        stored_by(&worker, "a", 2, LOG_END, &end_of_log(6, 6 * CHUNK, true)).await;
        let size = 6 * CHUNK as u64;
        assert_eq!(numbers(2, None, CHUNK).await, (vec![2, 3, 4, 5], 2, 6, true, true, size));
        assert_eq!(numbers(2, Some(Where::Before(2)), CHUNK).await, (vec![0, 1], 0, 2, false, true, size));
        assert_eq!(numbers(2, Some(Where::From(0)), CHUNK).await, (vec![0, 1, 2, 3], 0, 4, false, true, size));
        assert_eq!(numbers(2, Some(Where::From(4)), CHUNK).await, (vec![4, 5], 4, 6, true, true, size));

        // A chunk a little longer than a worker cuts them does not fit after three of the others, forward or back.
        let put = async |number: u8, size: usize| {
            stored_by(&worker, "a", 2, &log_chunk(number.into()), &vec![number; size]).await;
        };
        put(3, CHUNK + 1024).await;
        assert_eq!(numbers(2, Some(Where::From(0)), CHUNK).await, (vec![0, 1, 2], 0, 3, false, true, size));
        put(3, CHUNK).await;
        put(2, CHUNK + 1024).await;
        assert_eq!(numbers(2, None, CHUNK).await, (vec![3, 4, 5], 3, 6, true, true, size));

        // Many small ones, as of a task that prints a line now and then.
        for number in 0..70u8 {
            stored_by(&worker, "a", 1, &log_chunk(number.into()), &[number]).await;
        }
        let of = |first: u8, next: u8| {
            ((first..next).collect::<Vec<_>>(), u32::from(first), u32::from(next), false, false, 0)
        };
        assert_eq!(numbers(1, None, 1).await, of(6, 70));
        assert_eq!(numbers(1, Some(Where::Before(6)), 1).await, of(0, 6));
        assert_eq!(numbers(1, Some(Where::From(0)), 1).await, of(0, 64));
        assert_eq!(numbers(1, Some(Where::From(64)), 1).await, of(64, 70));
        scratch.drop().await;
    }

    /// Without an end the newest chunk is searched for, by numbers that double and then halves; with one, not at all.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_newest_chunk_of_a_log_without_an_end_is_found_by_a_few_requests() {
        let Some(store) = testing::store() else { return };
        let Some((scratch, _, pages)) = of_history(&logging(), "log_search").await else { return };
        let bucket = testing::bucket(&store, "log-search", true);
        let worker = Arc::new(testing::real(&store, &bucket));
        let (address, asked) = relay(&store.0, usize::MAX).await;
        let through = testing::real(&(address, store.1.clone(), store.2.clone()), &bucket);
        let pages = logs_of(&pages, logging(), None, Some(through));
        let requests = |method: &str| {
            let asked = asked.lock().unwrap();
            asked.iter().filter(|line| line.starts_with(method)).count()
        };

        let mut written = 0;
        for (chunks, searched) in [(1u32, 3), (2, 3), (5, 5), (1000, 19)] {
            let mut writing = tokio::task::JoinSet::new();
            for number in written..chunks {
                let worker = worker.clone();
                writing.spawn(async move {
                    stored_by(&worker, "a", 2, &log_chunk(number), format!("{number}\n").as_bytes()).await;
                });
                if writing.len() == 32 {
                    writing.join_next().await.unwrap().unwrap();
                }
            }
            while let Some(wrote) = writing.join_next().await {
                wrote.unwrap();
            }
            written = chunks;

            asked.lock().unwrap().clear();
            let (text, first, next, ended, ..) = part(&pages, None).await;
            let from = chunks.saturating_sub(64);
            let newest: String = (from..chunks).map(|number| format!("{number}\n")).collect();
            assert_eq!((text, first, next, ended), (newest, from, chunks, false), "{chunks} chunks");
            // The end, the search, and the chunks of the answer.
            let read = (requests("HEAD "), requests("GET "));
            assert_eq!(read, (searched, 1 + (chunks - from) as usize), "{chunks} chunks");
        }

        stored_by(&worker, "a", 2, LOG_END, &end_of_log(1000, 3890, false)).await;
        asked.lock().unwrap().clear();
        assert_eq!(part(&pages, None).await.1, 936);
        assert_eq!((requests("HEAD "), requests("GET ")), (0, 65));
        scratch.drop().await;
    }

    /// The 3 s are for all the requests together. What was read by then is given, whole chunks and in order; with no
    /// chunk in hand the store did not answer.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_was_read_when_the_time_ran_out_is_given() {
        let Some(store) = testing::store() else { return };
        let Some((scratch, _, pages)) = of_history(&logging(), "log_late").await else { return };
        let bucket = testing::bucket(&store, "log-late", true);
        let worker = testing::real(&store, &bucket);
        for number in 0..5u32 {
            stored_by(&worker, "a", 2, &log_chunk(number), format!("{number}\n").as_bytes()).await;
        }
        stored_by(&worker, "a", 2, LOG_END, &end_of_log(5, 10, false)).await;
        // Another attempt, of a log without an end.
        stored_by(&worker, "a", 1, &log_chunk(0), b"0\n").await;
        // The first request is for the end, then one for each chunk, with those of the search before them when there
        // is no end.
        let stalling = async |stall: usize| {
            let (address, asked) = relay(&store.0, stall).await;
            let through = testing::real(&(address, store.1.clone(), store.2.clone()), &bucket);
            (logs_of(&pages, logging(), None, Some(through)), asked)
        };
        let late = async |stall: usize, wanted: Option<Where>| {
            let (pages, _) = stalling(stall).await;
            let start = Instant::now();
            let answer = log_of(&pages, 1, "a", 2, wanted).await;
            let took = start.elapsed();
            assert!(took >= Duration::from_secs(3) && took < Duration::from_secs(5), "{took:?}");
            answer
        };
        let searching = async {
            let (pages, asked) = stalling(3).await;
            let answer = log_of(&pages, 1, "a", 1, None).await;
            assert!(asked.lock().unwrap()[2].starts_with("HEAD "), "{asked:?}");
            answer
        };
        let (newest, forward, only_end, nothing, searching) = tokio::join!(
            late(4, None),
            late(4, Some(Where::From(0))),
            late(2, None),
            late(1, Some(Where::From(0))),
            searching
        );
        let given = |log: console::TaskLog| (log.text, log.first, log.next, log.ended, log.bytes);
        assert_eq!(given(newest.unwrap()), (b"3\n4\n".to_vec(), 3, 5, true, 10));
        assert_eq!(given(forward.unwrap()), (b"0\n1\n".to_vec(), 0, 2, false, 10));
        for refused in [only_end.unwrap_err(), nothing.unwrap_err(), searching.unwrap_err()] {
            let said = (refused.code(), refused.message());
            assert_eq!(said, (tonic::Code::Unavailable, "the store did not answer"));
        }
        scratch.drop().await;
    }

    /// The end comes from a worker, and is held to what a worker can have stored.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_cannot_be_a_log_is_data_loss() {
        let Some(store) = testing::store() else { return };
        let Some((scratch, _, pages)) = of_history(&logging(), "log_damaged").await else { return };
        let bucket = testing::bucket(&store, "log-damaged", true);
        let worker = testing::real(&store, &bucket);
        let pages = logs_of(&pages, logging(), None, Some(testing::real(&store, &bucket)));
        let damaged = (tonic::Code::DataLoss, "what is stored as this attempt's log is damaged".to_owned());
        let refused = async |wanted: Option<Where>| {
            let refused = log_of(&pages, 1, "a", 2, wanted).await.unwrap_err();
            (refused.code(), refused.message().to_owned())
        };

        stored_by(&worker, "a", 2, &log_chunk(0), b"one\n").await;
        let long = format!(r#"{{"chunks": 1, "bytes": 4, "cut": false{}}}"#, " ".repeat(2000));
        for end in [
            "",
            "nonsense",
            r#"{"chunks": 1}"#,
            r#"{"chunks": -1, "bytes": 4, "cut": false}"#,
            r#"{"chunks": 4294967296, "bytes": 4294967296, "cut": false}"#,
            r#"{"chunks": 5, "bytes": 4, "cut": false}"#,
            r#"{"chunks": 0, "bytes": 4, "cut": false}"#,
            r#"{"chunks": 1, "bytes": 300000, "cut": false}"#,
            r#"{"chunks": 100, "bytes": 17100000, "cut": true}"#,
            &long,
        ] {
            stored_by(&worker, "a", 2, LOG_END, end.as_bytes()).await;
            assert_eq!(refused(None).await, damaged, "{end}");
            assert_eq!(refused(Some(Where::From(0))).await, damaged, "{end}");
        }

        // An end that counts a chunk that is not stored: what is there is given, and the gap is data loss.
        stored_by(&worker, "a", 2, &log_chunk(1), b"two\n").await;
        stored_by(&worker, "a", 2, LOG_END, &end_of_log(3, 12, false)).await;
        assert_eq!(part(&pages, Some(Where::From(0))).await, ("one\ntwo\n".to_owned(), 0, 2, false, false, 12));
        assert_eq!(part(&pages, Some(Where::Before(2))).await.0, "one\ntwo\n");
        for wanted in [None, Some(Where::From(2)), Some(Where::Before(3))] {
            assert_eq!(refused(wanted).await, damaged, "{wanted:?}");
        }

        // A chunk longer than a worker writes is not read into memory, whatever its end says.
        stored_by(&worker, "a", 1, &log_chunk(0), b"one\n").await;
        stored_by(&worker, "a", 1, &log_chunk(1), &vec![b'x'; 257 * 1024 + 1]).await;
        let log = log_of(&pages, 1, "a", 1, Some(Where::From(0))).await.unwrap();
        assert_eq!((log.text, log.next), (b"one\n".to_vec(), 1));
        for wanted in [None, Some(Where::From(1))] {
            let refused = log_of(&pages, 1, "a", 1, wanted).await.unwrap_err();
            assert_eq!((refused.code(), refused.message().to_owned()), damaged, "{wanted:?}");
        }
        // One just over 256 KiB still is.
        stored_by(&worker, "a", 1, &log_chunk(1), &vec![b'x'; 257 * 1024]).await;
        assert_eq!(log_of(&pages, 1, "a", 1, Some(Where::From(1))).await.unwrap().text.len(), 257 * 1024);
        scratch.drop().await;
    }

    /// The run and the task are looked up as for a task's data, and an attempt the task never had is none.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_log_is_of_an_attempt_the_task_has_had() {
        let Some((scratch, _, pages)) = of_history(&logging(), "log_lookup").await else { return };
        // Nothing listens there: what is refused below does not reach it, and what does is told so.
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let nobody = format!("http://{}", closed.local_addr().unwrap());
        drop(closed);
        let not_found = |message: &str| (tonic::Code::NotFound, message.to_owned());
        let no_attempt = not_found("the task has had no attempt of this number");
        let silent = (tonic::Code::Unavailable, "the store did not answer".to_owned());

        let without = logs_of(&pages, logging(), None, None);
        let no_storage = "this server has no object storage, so it has no logs".to_owned();
        for run in [1, 7] {
            let said = (tonic::Code::FailedPrecondition, no_storage.clone());
            assert_eq!(no_log(&without, run, "a", 1).await, said);
        }

        let unkept = logs_of(&pages, logging(), None, Some(testing::storage(&nobody)));
        for attempt in [1, 2] {
            assert_eq!(no_log(&unkept, 1, "a", attempt).await, silent);
        }
        for (task, attempt) in [("a", 0), ("a", 3), ("a", u32::MAX), ("b", 1)] {
            assert_eq!(no_log(&unkept, 1, task, attempt).await, no_attempt, "{task} {attempt}");
        }
        let no_task = not_found("the run's version of its flow has no such task");
        assert_eq!(no_log(&unkept, 1, "c", 1).await, no_task);
        let no_history = (tonic::Code::FailedPrecondition, "this server keeps no history".to_owned());
        assert_eq!(no_log(&unkept, 7, "a", 1).await, no_history);
        let with = logs_of(&pages, logging(), pages.history.clone(), Some(testing::storage(&nobody)));
        let no_run = not_found("this server has no such unfinished run, and history no such run that ended");
        assert_eq!(no_log(&with, 7, "a", 1).await, no_run);

        // A node that still has an ended run answers for its logs itself, with history or without.
        let kept = logs_of(&pages, returning(), None, Some(testing::storage(&nobody)));
        assert_eq!(no_log(&kept, 1, "b", 1).await, silent);
        assert_eq!(no_log(&kept, 1, "b", 2).await, no_attempt);
        assert_eq!(no_log(&kept, 1, "c", 1).await, no_task);

        // With names that cannot be in a key the worker could store nothing, so there is nothing to ask the store for.
        let long = "x".repeat(1100);
        let mut node = Node::new(flow("f", &[task(&long, serde_json::json!({}))], serde_json::json!({})));
        node.start(1);
        node.run(1, 0, "w");
        let unnamed = logs_of(&pages, node, None, Some(testing::storage(&nobody)));
        for (wanted, first) in [(None, 0), (Some(Where::From(5)), 5), (Some(Where::Before(2)), 2)] {
            let empty = console::TaskLog { first, next: first, ..Default::default() };
            assert_eq!(log_of(&unnamed, 1, &long, 1, wanted).await.unwrap(), empty);
        }
        scratch.drop().await;
    }

    /// Of a run that only history has, and of one of which history has no row for the task.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_log_of_a_run_that_only_history_knows_is_given() {
        let Some(store) = testing::store() else { return };
        // `a` failed for good at its third attempt, and `b`, after it, was never run.
        let tasks = [task("a", serde_json::json!({})), task("b", serde_json::json!({"after": ["a"]}))];
        let mut node = Node::new(flow("f", &tasks, serde_json::json!({})));
        node.start(1);
        for retry in [true, true, false] {
            node.run(1, 0, "w");
            node.fail(1, 0, retry.then_some(node.at), None);
        }
        node.fold(Fact::TaskSkipped { at: node.at, run: 1, task: 1, reason: SkipReason::UpstreamFailed });
        node.finish(1, RunEnd::Failed);
        let Some((scratch, _, pages)) = of_history(&node, "log_past").await else { return };
        let bucket = testing::bucket(&store, "log-past", true);
        stored_by(&testing::real(&store, &bucket), "a", 3, &log_chunk(0), b"the last\n").await;
        let empty = Node::new(flow("f", &tasks, serde_json::json!({})));
        let pages = logs_of(&pages, empty, pages.history.clone(), Some(testing::real(&store, &bucket)));

        assert_eq!(log_of(&pages, 1, "a", 3, None).await.unwrap().text, b"the last\n");
        assert_eq!(log_of(&pages, 1, "a", 1, None).await.unwrap(), console::TaskLog::default());
        let no_attempt = (tonic::Code::NotFound, "the task has had no attempt of this number".to_owned());
        assert_eq!(no_log(&pages, 1, "a", 4).await, no_attempt);
        assert_eq!(no_log(&pages, 1, "b", 1).await, no_attempt);
        assert_eq!(no_log(&pages, 1, "c", 1).await.0, tonic::Code::NotFound);
        assert_eq!(pages.past_pages.available_permits(), PAST_PAGES);
        scratch.drop().await;
    }

    /// The node's turn is given back before the store is asked, and the store's places bound what waits for it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_log_waits_for_the_store_in_the_places_of_its_reads_and_holds_no_turn() {
        let Some((scratch, _, pages)) = of_history(&logging(), "log_mute").await else { return };
        let mute = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage = testing::storage(&format!("http://{}", mute.local_addr().unwrap()));
        let pages = logs_of(&pages, logging(), None, Some(storage));
        let start = Instant::now();
        let call = tokio::spawn({
            let pages = pages.clone();
            async move { no_log(&pages, 1, "a", 2).await }
        });
        let (mut given_up, _) = timeout(HISTORY, mute.accept()).await.expect("the store was never asked").unwrap();
        assert_eq!(pages.turns.available_permits(), TURNS);
        assert_eq!(pages.store_reads.available_permits(), STORE_READS - 1);
        let silent = (tonic::Code::Unavailable, "the store did not answer".to_owned());
        assert_eq!(call.await.unwrap(), silent);
        let took = start.elapsed();
        assert!(took >= Duration::from_secs(3) && took < Duration::from_secs(5), "{took:?}");
        let ended = timeout(Duration::from_secs(1), given_up.read_to_end(&mut Vec::new())).await;
        ended.expect("the connection stayed open").unwrap();

        let places = pages.store_reads.acquire_many(STORE_READS as u32).await.unwrap();
        let busy = (tonic::Code::Unavailable, "this server's readers of the store are busy".to_owned());
        assert_eq!(no_log(&pages, 1, "a", 2).await, busy);
        drop(places);

        // The wait for a place and the reads have one limit: a place that comes late leaves the reads what is left.
        let places = pages.store_reads.acquire_many(STORE_READS as u32).await.unwrap();
        let start = Instant::now();
        let freed = async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            drop(places);
        };
        let (said, ()) = tokio::join!(no_log(&pages, 1, "a", 2), freed);
        assert_eq!(said, silent);
        let took = start.elapsed();
        assert!(took >= Duration::from_secs(3) && took < Duration::from_millis(4500), "{took:?}");
        scratch.drop().await;
    }

    /// The store answers with an error: what it said stays in the log.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_store_that_refuses_a_log_is_unavailable_in_the_servers_own_words() {
        let Some(store) = testing::store() else { return };
        let Some((scratch, _, pages)) = of_history(&logging(), "log_refused").await else { return };
        let bucket = testing::bucket(&store, "log-refused", true);
        let wrong = testing::with_secret(&store, &bucket, "not-the-secret");
        let pages = logs_of(&pages, logging(), None, Some(wrong));
        let refused = (tonic::Code::Unavailable, "the store refused the request".to_owned());
        assert_eq!(no_log(&pages, 1, "a", 2).await, refused);
        scratch.drop().await;
    }

    /// The node's part is played by the test: it takes the questions and answers when it likes.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_page_keeps_its_turn_until_the_node_has_answered() {
        let Ok(admin_url) = std::env::var("TEST_DATABASE_URL") else {
            assert!(std::env::var_os("CI").is_none(), "SKIPPED: TEST_DATABASE_URL is not set (and CI is set)");
            eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
            return;
        };
        let admin = sqlx::PgPool::connect(&admin_url).await.unwrap();
        let database = format!("ostro_test_server_turns_{}", std::process::id());
        let sql = |sql: String| sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin);
        sql(format!("drop database if exists {database} with (force)")).await.unwrap();
        sql(format!("create database {database}")).await.unwrap();
        let url = format!("{}/{database}", admin_url.rsplit_once('/').unwrap().0);
        let store = ostro_store::Store::connect(&url, 0, 5).await.unwrap();
        store.create().await.unwrap();

        let (reads, mut asked) = tokio::sync::mpsc::channel(100);
        let hub = Arc::new(crate::hub::Hub::new(reads));
        let pages =
            super::Pages::new(Gateway { store, hub, keep: Default::default() }, "http://node.test".into(), None, None);
        let overview = || {
            let pages = pages.clone();
            tokio::spawn(async move { pages.get_overview(Request::new(console::GetOverviewRequest {})).await })
        };
        // Two browsers ask and give up. The node still has both questions, so nobody else gets a turn.
        let browsers = [overview(), overview()];
        let questions = [asked.recv().await.unwrap(), asked.recv().await.unwrap()];
        browsers.iter().for_each(tokio::task::JoinHandle::abort);
        let start = Instant::now();
        let third = timeout(2 * TURN, overview()).await.expect("a third question reached the node");
        let refused = third.unwrap().unwrap_err();
        assert_eq!(
            (refused.code(), refused.message()),
            (tonic::Code::Unavailable, "this server is busy with other pages, so it did not build this one")
        );
        assert!(start.elapsed() >= TURN, "{:?}", start.elapsed());
        assert!(asked.is_empty());

        let answer = |question| {
            let Read::Overview { leads: Leads { epoch: None, agents: None }, reply } = question else {
                panic!("another question")
            };
            let head = Some(console::Head { seq: 5, as_of_ms: 1, ..Default::default() });
            drop(reply.send(Ok(Answer::Overview(Arc::new(console::Overview { head, ..Default::default() })))));
        };
        let next = overview();
        questions.into_iter().for_each(answer);
        answer(asked.recv().await.unwrap());
        let head = next.await.unwrap().unwrap().into_inner().head.unwrap();
        assert!(head.now_ms > 1_700_000_000_000, "{head:?}");
        let node = "http://node.test".to_owned();
        // Nobody holds the lease of an empty journal.
        let expected = console::Head { seq: 5, as_of_ms: 1, node, now_ms: head.now_ms, ..Default::default() };
        assert_eq!(head, expected);

        // Without its database the node says so at once, also when no turn is free.
        let _browsers = [overview(), overview()];
        let _questions = [asked.recv().await.unwrap(), asked.recv().await.unwrap()];
        sql(format!("drop database {database} with (force)")).await.unwrap();
        let refused = timeout(TURN / 2, overview()).await.expect("it waited for a turn").unwrap().unwrap_err();
        let message = "the journal's database did not answer, so this server cannot say who leads";
        assert_eq!((refused.code(), refused.message()), (tonic::Code::Unavailable, message));
        // The browser gets it as the server's own words, in the headers.
        let app = App::new("unavailable");
        let router = router(pages.clone(), app.0.join("dist"), vec![HOST.into()], Callers::default());
        let answer = router.oneshot(call(OVERVIEW).body(frame(&[])).unwrap()).await.unwrap();
        assert_eq!(answer.headers()["grpc-status"], "14");
        assert_eq!(answer.headers()["grpc-message"].to_str().unwrap().replace("%20", " "), message);
        drop(pages);
        sql(format!("drop database if exists {database} with (force)")).await.unwrap();
    }
}
