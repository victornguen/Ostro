//! Who is calling: each request to a server carries a known caller, its principal, or is refused.
//!
//! What a caller may do is decided right after, in the same layer, by [`Access`].

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use axum::extract::{Request as HttpRequest, State};
use axum::http::HeaderMap;
use axum::http::header::AUTHORIZATION;
use axum::middleware::{self, Next};
use axum::response::Response as HttpResponse;
use ostro_blob::{is_sha256, sha256};
use ostro_store::Actor;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use tonic::metadata::{AsciiMetadataValue, MetadataValue};
use tonic::service::Routes;
use tonic::{Code, Request, Status};
use tracing::{debug, info, warn};

use crate::access::{self, Access};
use crate::oidc::{Oidc, Web};
use crate::signin::{self, Browsers, Session, Who};
use crate::webhook::Webhook;

/// What the names of the groups begin with that give rights between the system's own parts. Only the file of tokens
/// puts a caller in one.
pub const SYSTEM: &str = "system:";
/// The group of the servers themselves. A caller in it may make a request for somebody else ([`FOR`]).
pub const SERVERS: &str = "system:servers";
/// The group of the agents. Only a caller in it may attach as one.
pub const AGENTS: &str = "system:agents";

/// The metadata in which a server that passes a request on says whose it is: a [`Principal`] in JSON.
pub const FOR: &str = "x-ostro-for";

/// On a refusal of the server that passed a request on, and not of the person it was from.
pub const OF_SERVER: &str = "x-ostro-refused-server";

/// The most that one row of the record of who did what takes in a batch of the leader's.
pub const MOST_AUDIT_BYTES: usize = 256 * 1024;
/// How much of it is left for what was done. Only the rows that are written in a batch need it, and those have names of
/// 250 bytes at most, two in the details and one as the target, of which JSON may write a byte as six. `Revoke` takes a
/// role and a subject of 4,096 bytes each, so its row can be larger, but that is no part of a batch.
const WHAT_WAS_DONE: usize = 8 * 1024;

/// How long after a look at the file of tokens the next one is.
const LOOK: Duration = Duration::from_secs(1);
/// How long one look waits for the disk.
const READ: Duration = Duration::from_secs(5);

/// How a caller's name was proven.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", try_from = "Json")]
pub enum Proven {
    /// Not at all: this server asks nobody.
    Anonymous,
    /// By a token of the server's file.
    Token,
    /// By the word of the server `by`, to which it was `proven`.
    OnBehalfOf { by: String, proven: Box<Proven> },
    /// In another way, by the word for it, alone or with more about it: of [`SignIn`], or one that a newer server knows
    /// and this one does not.
    #[serde(untagged)]
    Other(Json),
}

impl Proven {
    /// How the caller itself was proven, through however many servers it came.
    pub fn own(&self) -> &Self {
        match self {
            Self::OnBehalfOf { proven, .. } => proven.own(),
            proven => proven,
        }
    }

    /// The word for that.
    pub fn word(&self) -> &str {
        match self.own() {
            Self::Token => "token",
            Self::Other(Json::String(word)) => word,
            Self::Other(Json::Object(one)) => one.keys().next().map_or("", String::as_str),
            _ => "anonymous",
        }
    }

    /// Whether nobody asked the caller itself.
    fn by_nobody(&self) -> bool {
        *self.own() == Self::Anonymous
    }
}

impl TryFrom<Json> for Proven {
    type Error = &'static str;

    fn try_from(proof: Json) -> Result<Self, Self::Error> {
        const NONE: &str = "this is no proof of who a caller is";
        let (word, about) = match &proof {
            Json::String(word) => (word, None),
            Json::Object(one) if one.len() == 1 => {
                one.iter().next().map(|(word, about)| (word, Some(about))).ok_or(NONE)?
            }
            _ => return Err(NONE),
        };
        match (word.as_str(), about) {
            ("anonymous", None) => Ok(Self::Anonymous),
            ("token", None) => Ok(Self::Token),
            ("on_behalf_of", Some(about)) => {
                let by = about.get("by").and_then(Json::as_str).filter(|by| is_name(by)).ok_or(NONE)?;
                let proven = about.get("proven").cloned().ok_or(NONE)?;
                Ok(Self::OnBehalfOf { by: by.into(), proven: Box::new(proven.try_into()?) })
            }
            // A known word in another shape or spelling is not a new one: it may say that nobody was asked.
            _ => {
                let plain = word.replace(['_', '-', ' '], "").to_lowercase();
                let known = ["", "anonymous", "token", "onbehalfof"].contains(&plain.as_str());
                if known { Err(NONE) } else { Ok(Self::Other(proof)) }
            }
        }
    }
}

/// Who makes a request. Every handler finds it in the request's extensions, by [`caller`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Principal {
    pub name: String,
    pub groups: Vec<String>,
    pub proven: Proven,
}

impl Principal {
    pub fn anonymous() -> Self {
        Self { name: "anonymous".into(), groups: vec![], proven: Proven::Anonymous }
    }

    /// Whether this caller itself presents a token of the file in this group of the system's. The name of the group
    /// alone gives no right: other ways to prove a caller, and other servers, have groups of their own making.
    pub fn has_token_in(&self, group: &str) -> bool {
        self.proven == Proven::Token && self.groups.iter().any(|one| one == group)
    }

    /// Whether this caller's word for who somebody else is counts.
    fn may_speak_for_others(&self) -> bool {
        self.has_token_in(SERVERS)
    }

    /// Who the record of who did what says made a change. An error must stop the change: what cannot be recorded is not
    /// done. The file of tokens and another server may say more, and other things, than is taken from outside.
    pub fn actor(&self) -> Result<Actor, Status> {
        let via = match &self.proven {
            Proven::OnBehalfOf { by, .. } => by.clone(),
            _ => String::new(),
        };
        let actor = if self.proven.by_nobody() {
            Actor { via, ..Actor::default() }
        } else {
            Actor { name: self.name.clone(), proven: self.proven.word().into(), groups: self.groups.clone(), via }
        };
        let texts = [&actor.name, &actor.proven, &actor.via];
        if texts.into_iter().chain(&actor.groups).any(|text| text.contains('\0')) {
            return Err(Status::failed_precondition(
                "nothing was changed: the name of this caller, of one of its groups or of the server that passed the \
                 call on has a zero character, which the record of who did what cannot hold",
            ));
        }
        let (bytes, most) = (actor.bytes(), MOST_AUDIT_BYTES - WHAT_WAS_DONE);
        if bytes > most {
            return Err(Status::failed_precondition(format!(
                "nothing was changed: the name and the groups of this caller have {bytes} bytes, and the record of who \
                 did what holds {most}"
            )));
        }
        Ok(actor)
    }

    /// The value of [`FOR`] with which a server passes this caller's request on. An error must keep the request here,
    /// or it would go out as the server's own.
    pub fn passed_on(&self) -> Result<AsciiMetadataValue, Status> {
        let unsaid = || Status::internal("cannot say who the request is from");
        let json = serde_json::to_string(self).map_err(|_| unsaid())?;
        // Metadata is printable ASCII, and a name need not be. What is not ASCII is in one of the JSON's strings, where
        // it may be escaped.
        let mut ascii = String::with_capacity(json.len());
        for unit in json.encode_utf16() {
            match u8::try_from(unit) {
                Ok(byte @ b' '..=b'~') => ascii.push(byte.into()),
                _ => drop(write!(ascii, "\\u{unit:04x}")),
            }
        }
        ascii.parse().map_err(|_| unsaid())
    }
}

/// The caller of a request that came through [`ask`]. One that did not is refused, not taken for anybody's.
pub fn caller<T>(request: &Request<T>) -> Result<Principal, Status> {
    let caller = request.extensions().get().cloned();
    caller.ok_or_else(|| Status::internal("nobody asked who makes this request"))
}

/// The same caller's request of another service in this process.
pub fn from<T>(caller: &Principal, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(caller.clone());
    request
}

/// Whom a token is of, by the word of something outside the cluster: a name, and groups.
pub type Outsider = (String, Vec<String>);

/// What is taken of an [`Outsider`], and how many of the groups are not. It is small, whatever was said.
#[derive(Clone, Debug, PartialEq)]
pub struct Taken {
    pub name: String,
    pub groups: Vec<String>,
    pub left_out: usize,
}

/// What is taken of what `word` says, or why nothing is, without what it was.
pub fn taken(word: &str, (name, groups): Outsider) -> Result<Taken, String> {
    if !is_plain(&name) {
        return Err(format!(
            "the name that {word} gives this caller is not taken: it is blank, begins or ends with white space, has a \
             character that is not seen, or is longer than {LONGEST_NAME} bytes"
        ));
    }
    let given = groups.len();
    if given > MOST_GROUPS {
        return Err(format!("{word} gives this caller more than {MOST_GROUPS} groups, which are not taken"));
    }
    let groups: Vec<_> = groups.into_iter().filter(|group| is_plain(group) && !group.starts_with(SYSTEM)).collect();
    Ok(Taken { name, left_out: given - groups.len(), groups })
}

/// Asks something outside the cluster whose a token is.
pub enum SignIn {
    Oidc(Oidc),
    Webhook(Webhook),
}

/// An error unless what is asked at `url`, which `name` names, is encrypted or need not be, as `plain` says by the
/// setting `by`. `why` says what comes of plain HTTP.
pub fn encrypted(name: &str, url: &str, plain: bool, by: &str, why: &str) -> anyhow::Result<()> {
    let https = ostro_http::is_https(url).with_context(|| name.to_owned())?;
    ensure!(https || plain, "{name} is not encrypted, and {why}: it must begin with https://, or {by} be `yes`");
    Ok(())
}

/// How many callers are remembered as warned about.
const MOST_WARNED: usize = 10_000;
/// The longest name of a caller or a group that is taken from outside, in bytes.
const LONGEST_NAME: usize = 256;
/// The most groups of one caller.
const MOST_GROUPS: usize = 256;

/// How this server tells who calls it. By default it does not: every caller is `anonymous`.
#[derive(Clone, Default)]
pub struct Callers {
    file: Option<watch::Receiver<Known>>,
    /// Asked for a token that the file does not have.
    sign_in: Option<Arc<SignIn>>,
    /// The names of those whose groups were not all taken, and that was said.
    warned: Arc<Mutex<HashSet<String>>>,
    /// What those may do who are asked. Without it they may do nothing.
    access: Access,
    /// By what a browser's session is known, which counts only on a port that has it: the console's.
    browsers: Option<Arc<Browsers>>,
}

impl Callers {
    /// By the file of tokens at `path`, which a task of its own reads again while somebody asks.
    pub async fn from_file(path: PathBuf) -> anyhow::Result<Self> {
        let read = move || read(path.clone());
        let text = timeout(READ, read()).await.context(UNREAD)??;
        let (sender, known) = watch::channel(parse(&text)?);
        tokio::spawn(read_again(read, text, sender));
        Ok(Self { file: Some(known), ..Self::default() })
    }

    /// And, for a token that is not in the file, by `sign_in`.
    #[must_use]
    pub fn or_by(self, sign_in: SignIn) -> Self {
        Self { sign_in: Some(sign_in.into()), ..self }
    }

    #[must_use]
    pub fn who_may(self, access: Access) -> Self {
        Self { access, ..self }
    }

    /// And, for a request without a token, by the session of a browser.
    #[must_use]
    pub fn with_browsers(self, browsers: Option<Browsers>) -> Self {
        Self { browsers: browsers.map(Arc::new), ..self }
    }

    pub fn browsers(&self) -> Option<&Browsers> {
        self.browsers.as_deref()
    }

    /// The provider, if people sign in at the console through it.
    pub fn web(&self) -> Option<(&Oidc, &Web)> {
        match self.sign_in.as_deref() {
            Some(SignIn::Oidc(oidc)) => oidc.web().map(|web| (oidc, web)),
            _ => None,
        }
    }

    pub fn have_a_file(&self) -> bool {
        self.file.is_some()
    }

    pub fn are_asked(&self) -> bool {
        self.file.is_some() || self.sign_in.is_some()
    }

    /// Who presents the token of these headers.
    async fn presenter(&self, headers: &HeaderMap) -> Result<Principal, Status> {
        if let Some(session) = self.session(headers)? {
            return self.of_session(session);
        }
        let token = token(headers)?;
        let known = self.file.as_ref().and_then(|file| file.borrow().get(&sha256(token)).cloned());
        let (word, who) = match (known, self.sign_in.as_deref()) {
            (Some(known), _) => return Ok(known),
            (None, None) => return Err(Status::unauthenticated("no such token is known here")),
            (None, Some(SignIn::Oidc(oidc))) => {
                ("oidc", taken("oidc", oidc.caller(token).await?).map_err(Status::unauthenticated)?)
            }
            (None, Some(SignIn::Webhook(webhook))) => ("webhook", webhook.caller(token).await?),
        };
        Ok(self.outsider(word, who))
    }

    /// The session by which the caller is known, if it is by one: a token that is sent as well decides alone.
    pub fn session(&self, headers: &HeaderMap) -> Result<Option<Session>, Status> {
        match &self.browsers {
            Some(browsers) if !headers.contains_key(AUTHORIZATION) => browsers.session(headers, signin::now()),
            _ => Ok(None),
        }
    }

    /// Who is signed in by this session now. A way to sign in that was switched off ends its sessions.
    fn of_session(&self, session: Session) -> Result<Principal, Status> {
        let ended = || Status::unauthenticated("the session no longer counts: sign in again");
        match session.who {
            Who::Token { sha256 } => self.person(&sha256).map_err(|_| ended()),
            Who::Oidc { name, groups } => {
                let taken = taken("oidc", (name, groups)).ok().filter(|taken| taken.left_out == 0);
                let taken = taken.filter(|_| self.web().is_some()).ok_or_else(ended)?;
                Ok(Principal { name: taken.name, groups: taken.groups, proven: Proven::Other("oidc".into()) })
            }
        }
    }

    /// Whose the token of this digest is by the file now, if it is a person's or an automation's. One of the system's
    /// own parts could speak for others, and a browser never may.
    pub fn person(&self, digest: &str) -> Result<Principal, NoPerson> {
        let known = self.file.as_ref().and_then(|file| file.borrow().get(digest).cloned()).ok_or(NoPerson::Unknown)?;
        if known.groups.iter().any(|group| group.starts_with(SYSTEM)) { Err(NoPerson::Program) } else { Ok(known) }
    }

    /// The caller of whom something outside the cluster, known by `word`, says this.
    fn outsider(&self, word: &str, Taken { name, groups, left_out }: Taken) -> Principal {
        if left_out > 0 {
            let mut warned = self.warned.lock().unwrap_or_else(PoisonError::into_inner);
            if warned.len() < MOST_WARNED && warned.insert(name.clone()) {
                // Without what they were: that is the other side's text.
                warn!(
                    caller = name,
                    left_out,
                    "groups are not taken from {word}: only OSTRO_TOKENS gives one that begins with `{SYSTEM}`, and one \
                     that would not be taken as a caller's name is none"
                );
            }
        }
        Principal { name, groups, proven: Proven::Other(word.into()) }
    }

    /// Whose request this is, by its headers. No refusal repeats what was sent as a token.
    async fn principal(&self, headers: &HeaderMap) -> Result<Principal, Status> {
        let caller =
            if self.are_asked() { self.presenter(headers).await.map_err(of_server)? } else { Principal::anonymous() };
        let mut told = headers.get_all(FOR).iter();
        let Some(person) = told.next() else { return Ok(caller) };
        let person = told.next().is_none().then_some(person);
        let person = person.and_then(|person| serde_json::from_slice::<Principal>(person.as_bytes()).ok());
        let person = person.filter(|person| is_name(&person.name));
        let nobody = person.as_ref().is_some_and(|person| person.proven.by_nobody());
        if nobody && !self.are_asked() {
            return Ok(caller); // nobody asked there, and nobody asks here
        }
        // Refused rather than ignored: whoever sends it takes it to count.
        if !self.are_asked() {
            return Err(of_server(Status::permission_denied(format!(
                "{FOR} counts only at a server that asks who calls, and the one that refuses it has neither OSTRO_TOKENS \
                 nor OSTRO_AUTH"
            ))));
        }
        if !caller.may_speak_for_others() {
            let message = format!("{FOR} is for servers alone, and {:?} is not in the group {SERVERS}", caller.name);
            return Err(of_server(Status::permission_denied(message)));
        }
        let Some(Principal { name, groups, proven }) = person else {
            return Err(Status::invalid_argument(format!("{FOR} does not say who the request is from")));
        };
        if nobody {
            return Err(Status::unauthenticated(format!(
                "the server {:?} passed this on and asked nobody who was calling: it has neither OSTRO_TOKENS nor \
                 OSTRO_AUTH",
                caller.name
            )));
        }
        Ok(Principal { name, groups, proven: Proven::OnBehalfOf { by: caller.name, proven: proven.into() } })
    }
}

/// Why a token of the file opens no session.
#[derive(Debug)]
pub enum NoPerson {
    Unknown,
    Program,
}

fn of_server(mut refusal: Status) -> Status {
    refusal.metadata_mut().insert(OF_SERVER, MetadataValue::from_static("1"));
    refusal
}

/// `Control`, wherever it is served, behind [`ask`].
pub fn asked(callers: Callers, service: Routes) -> Routes {
    service.into_axum_router().route_layer(middleware::from_fn_with_state(callers, ask)).into()
}

/// The layer in front of every service: a call is known to be somebody's who may make it, or refused before its body is
/// read.
pub async fn ask(State(callers): State<Callers>, mut request: HttpRequest, next: Next) -> HttpResponse {
    let rpc = request.uri().path();
    match callers.principal(request.headers()).await {
        Ok(caller) => {
            if let Proven::OnBehalfOf { by, proven } = &caller.proven {
                debug!(rpc, caller = caller.name, groups = ?caller.groups, by, ?proven, "on behalf of somebody else");
            }
            // Also of somebody who was passed on: the server before may go by what no longer holds.
            if callers.are_asked()
                && let Err(refusal) = callers.access.allow(rpc, &caller).await
            {
                return refusal.into_http();
            }
            request.extensions_mut().insert(caller);
            request.extensions_mut().insert(callers.access.clone());
            request.extensions_mut().insert(callers);
            next.run(request).await
        }
        // A session that has ended is nobody's, and the page has to hear how to begin another.
        Err(refusal) if access::needs_no_caller(rpc) && refusal.code() == Code::Unauthenticated => {
            // Else this would be the one call at which tokens can be tried unseen.
            if request.headers().contains_key(AUTHORIZATION) {
                warn!(rpc, "took a caller for nobody: {}", refusal.message());
            }
            request.extensions_mut().insert(callers.access.clone());
            request.extensions_mut().insert(callers);
            next.run(request).await
        }
        Err(refusal) => {
            warn!(rpc, "refused a request: {}", refusal.message());
            refusal.into_http()
        }
    }
}

/// Who a token of the file is, by the SHA-256 of the token. A lookup's time tells of the digest at most, which gives
/// nobody the token.
type Known = HashMap<String, Principal>;

/// The token that a caller presents.
fn token(headers: &HeaderMap) -> Result<&[u8], Status> {
    let mut sent = headers.get_all(AUTHORIZATION).iter();
    let Some(value) = sent.next() else {
        return Err(Status::unauthenticated(
            "no token: this server takes `authorization: Bearer TOKEN`, and its programs send what OSTRO_TOKEN_FILE or \
             OSTRO_TOKEN has",
        ));
    };
    let token = value.as_bytes().split_at_checked(7).filter(|_| sent.next().is_none());
    let token = token.filter(|(scheme, token)| scheme.eq_ignore_ascii_case(b"bearer ") && !token.is_empty());
    let token = token.map(|(_, token)| token);
    token.ok_or_else(|| Status::unauthenticated("the authorization is not one `Bearer TOKEN`"))
}

const UNREAD: &str = "the disk did not give it within 5 s";

/// The file's text. Only a regular file has one: a pipe would wait for whoever writes to it, and give each text once.
pub async fn read(path: PathBuf) -> anyhow::Result<Vec<u8>> {
    ensure!(tokio::fs::metadata(&path).await?.is_file(), "it is not a regular file");
    Ok(tokio::fs::read(&path).await?)
}

/// Reads the file every second and takes what it says if that is another text than before: its time and size may be
/// those of the text before. Ends when nobody asks [`Callers`] any more.
async fn read_again<R>(read: impl Fn() -> R, text: Vec<u8>, known: watch::Sender<Known>)
where
    R: Future<Output = anyhow::Result<Vec<u8>>>,
{
    // What it said last, good or not. `None`: it could not be read.
    let mut last = Some(text);
    // One that the disk has not answered yet. It holds a thread for as long as that takes, so no second one is begun.
    let mut under_way = None;
    loop {
        tokio::select! {
            () = known.closed() => return,
            () = sleep(LOOK) => {}
        }
        let mut reading = under_way.take().unwrap_or_else(|| Box::pin(read()));
        let read = timeout(READ, &mut reading).await.unwrap_or_else(|_| {
            under_way = Some(reading);
            Err(anyhow::anyhow!(UNREAD))
        });
        // Said when it begins, and not at each new try.
        if read.as_ref().ok() == last.as_ref() {
            continue;
        }
        let taken = match &read {
            Ok(text) => parse(text),
            Err(error) => Err(anyhow::anyhow!("{error:#}")),
        };
        last = read.ok();
        match taken {
            Ok(principals) => {
                info!(tokens = principals.len(), "read OSTRO_TOKENS again");
                known.send_replace(principals);
            }
            Err(error) => warn!("OSTRO_TOKENS is not taken, and the tokens it had before still count: {error:#}"),
        }
    }
}

/// Whether this can be a caller's name, whoever says it.
pub fn is_name(name: &str) -> bool {
    !name.trim().is_empty()
}

/// Those that take no room, those that end a line for some readers, and those that turn the direction of the text around
/// them.
pub fn unseen(one: char) -> bool {
    one.is_control()
        || matches!(one, '\u{200b}'..='\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2060}'..='\u{2069}' | '\u{feff}')
}

/// Whether a name from outside is one that a reader sees whole, and as it is, wherever it is written.
pub fn is_plain(name: &str) -> bool {
    is_name(name) && name.trim() == name && name.len() <= LONGEST_NAME && !name.contains(unseen)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    sha256: String,
    name: String,
    groups: Vec<String>,
}

/// The principals of a file's text, by digest. An error names an entry by its place and repeats nothing of the text,
/// as a token may have been written there by mistake, but for the name of an entry that is whole.
fn parse(text: &[u8]) -> anyhow::Result<Known> {
    const FORM: &str = r#"{"sha256": "64 hex digits", "name": "...", "groups": ["..."]}"#;
    let entries: Vec<Json> = serde_json::from_slice(text).map_err(|error| {
        anyhow::anyhow!("it is not a JSON list of {FORM}: line {}, column {}", error.line(), error.column())
    })?;
    // It would lock out the servers themselves, and is more likely a template that came out empty.
    ensure!(!entries.is_empty(), "it names nobody");
    let mut principals = HashMap::new();
    for (place, entry) in (1..).zip(entries) {
        let entry = serde_json::from_value(entry).ok();
        let Entry { sha256, name, groups } = entry.with_context(|| format!("entry {place} is not {FORM}"))?;
        let digest = sha256.to_ascii_lowercase();
        ensure!(is_sha256(&digest), "entry {place}: its sha256 is not 64 hex digits");
        ensure!(is_name(&name), "entry {place} has no name");
        ensure!(
            digest != ostro_blob::sha256(b""),
            "entry {place}, {name:?}: its sha256 was made of an empty text, so there is no such token: the variable with \
             the token was probably not set then"
        );
        if principals.insert(digest, Principal { name, groups, proven: Proven::Token }).is_some() {
            bail!("entry {place} has the sha256 of an entry before it");
        }
    }
    Ok(principals)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    use super::*;

    fn entry(token: &str, name: &str, groups: &[&str]) -> Json {
        serde_json::json!({"sha256": sha256(token.as_bytes()), "name": name, "groups": groups})
    }

    fn headers(sent: &[(&'static str, &str)]) -> HeaderMap {
        sent.iter().map(|(name, value)| (name.parse().unwrap(), value.parse().unwrap())).collect()
    }

    /// A file of tokens. Removed when dropped.
    struct File(PathBuf);

    impl File {
        fn new(name: &str, entries: &[Json]) -> Self {
            let file = Self(std::env::temp_dir().join(format!("ostro_u_{name}_{}", std::process::id())));
            file.write(&Json::from(entries).to_string());
            file
        }

        fn write(&self, text: &str) {
            std::fs::write(&self.0, text).unwrap();
        }

        async fn callers(&self) -> Callers {
            Callers::from_file(self.0.clone()).await.unwrap()
        }
    }

    impl Drop for File {
        fn drop(&mut self) {
            drop(std::fs::remove_file(&self.0));
        }
    }

    #[test]
    fn a_file_gives_its_principals_by_digest() {
        let mut upper = entry("b", "b", &[]);
        upper["sha256"] = upper["sha256"].as_str().unwrap().to_uppercase().into();
        let known = parse(Json::from([entry("a", "zo\u{eb}", &["data-eng"]), upper]).to_string().as_bytes()).unwrap();
        let of = |token: &str| known.get(&sha256(token.as_bytes()));
        let groups = vec!["data-eng".to_owned()];
        assert_eq!(of("a"), Some(&Principal { name: "zo\u{eb}".into(), groups, proven: Proven::Token }));
        assert_eq!(of("b").unwrap().name, "b");
        assert_eq!((known.len(), of("c")), (2, None));
    }

    #[test]
    fn a_file_that_is_wrong_is_refused_by_the_place_of_the_entry_and_nothing_of_it_is_repeated() {
        let good = entry("a", "a", &[]);
        let with = |name: &str, value: Json| {
            let mut entry = entry("SECRET", "b", &[]);
            entry[name] = value;
            Json::from([good.clone(), entry]).to_string()
        };
        let digest = sha256(b"SECRET");
        for (text, why) in [
            (String::new(), "line 1"),
            ("SECRET".into(), "line 1"),
            ("[\n\"SECRET\"".into(), "line 2"),
            (good.to_string(), "not a JSON list"),
            ("[]".into(), "names nobody"),
            (r#"["SECRET"]"#.into(), "entry 1 is not"),
            (with("SECRET", 1.into()), "entry 2 is not"),
            (with("groups", "SECRET".into()), "entry 2 is not"),
            (with("sha256", "SECRET".into()), "entry 2: its sha256 is not 64 hex digits"),
            (with("sha256", digest[1..].into()), "entry 2: its sha256 is not 64 hex digits"),
            (with("sha256", format!("g{}", &digest[1..]).into()), "entry 2: its sha256 is not 64 hex digits"),
            (with("name", "".into()), "entry 2 has no name"),
            (with("name", " ".into()), "entry 2 has no name"),
            (with("sha256", good["sha256"].clone()), "entry 2 has the sha256 of an entry before it"),
            (with("sha256", sha256(b"").into()), "entry 2, \"b\": its sha256 was made of an empty text"),
            (with("sha256", sha256(b"").to_uppercase().into()), "entry 2, \"b\": its sha256 was made of an empty text"),
        ] {
            let said = format!("{:#}", parse(text.as_bytes()).unwrap_err());
            assert!(said.contains(why), "{text}: {said}");
            assert!(!said.contains("SECRET") && !said.contains(&digest[1..]), "{said}");
        }
    }

    /// No file says this, as it is refused when it is read. The form does not rest on that.
    #[tokio::test]
    async fn an_empty_token_opens_no_session_even_if_it_were_somebodys() {
        use axum::http::{Request, StatusCode};
        use tower::ServiceExt as _;
        let of = |name: &str| Principal { name: name.into(), groups: vec![], proven: Proven::Token };
        let known = [(sha256(b""), of("nobody")), (sha256(b"right"), of("somebody"))].into();
        let key = crate::tests::Secret::new("empty", &[7; 32]);
        let get = |name: &str| match name {
            "OSTRO_SESSION_KEY_FILE" => Some(key.path().to_owned()),
            "OSTRO_CONSOLE_URL" => Some("https://ostro.example.com".into()),
            _ => None,
        };
        let browsers = Browsers::from(get, &["ostro.example.com".into()]).await.unwrap();
        let callers = Callers { file: Some(watch::channel(known).1), ..Callers::default() };
        let routes = signin::routes(callers.with_browsers(Some(browsers)));
        for (token, status) in
            [("right", StatusCode::NO_CONTENT), ("", StatusCode::UNAUTHORIZED), (" \n", StatusCode::UNAUTHORIZED)]
        {
            let request = Request::post("/auth/token").header("origin", "https://ostro.example.com");
            let body = axum::body::Body::from(serde_json::json!({"token": token}).to_string());
            let request = request.body(body).unwrap();
            let answer = routes.clone().oneshot(request).await.unwrap();
            assert_eq!(answer.status(), status, "{token:?}");
            assert_eq!(answer.headers().contains_key("set-cookie"), status == StatusCode::NO_CONTENT);
        }
    }

    #[tokio::test]
    async fn a_caller_is_who_its_token_is_and_nobody_without_one() {
        let file = File::new("lookup", &[entry("right", "somebody", &["data-eng"])]);
        let callers = file.callers().await;
        for sent in ["Bearer right", "bearer right", "BEARER right"] {
            let caller = callers.principal(&headers(&[("authorization", sent)])).await.unwrap();
            assert_eq!((&*caller.name, &caller.groups[..]), ("somebody", &["data-eng".to_owned()][..]), "{sent}");
            assert_eq!(caller.proven, Proven::Token);
        }
        let digest = sha256(b"right");
        for sent in [
            &[][..],
            &["wrong"],
            &["right"],
            &["Bearer"],
            &["Bearer "],
            &["Bearer wrong"],
            &["Bearer  right"],
            &["Bearer right "],
            &["Basic right"],
            &[&format!("Bearer {digest}")],
            &["Bearer right", "Bearer right"],
        ] {
            let mut all = HeaderMap::new();
            for value in sent {
                all.append(AUTHORIZATION, value.parse().unwrap());
            }
            let refused = callers.principal(&all).await.unwrap_err();
            assert_eq!(refused.code(), tonic::Code::Unauthenticated, "{sent:?}");
            assert!(!refused.message().contains("right") && !refused.message().contains("wrong"), "{refused}");
        }
        // One that asks nobody does not look at what is sent either.
        for sent in [&[][..], &[("authorization", "Bearer right")]] {
            assert_eq!(Callers::default().principal(&headers(sent)).await.unwrap(), Principal::anonymous());
        }
    }

    /// Also what the log says of it. No other test may come to these lines: one that does without a subscriber turns
    /// them off for the whole process.
    ///
    /// The clock of the test runs ahead only while nothing else is to be done.
    #[tokio::test(start_paused = true)]
    async fn a_changed_file_is_taken_within_two_seconds_and_a_wrong_one_leaves_the_last_good_one() {
        const NOTHING: (usize, usize) = (0, 0);
        const WRONG: (usize, usize) = (1, 0);
        const GOOD: (usize, usize) = (0, 1);
        let (a, b, c) = (entry("a", "a", &[]), entry("b", "b", &[]), entry("c", "c", &[]));
        let text = |entries: &[&Json]| Json::from(entries.iter().copied().cloned().collect::<Vec<_>>()).to_string();
        let file = File::new("reload", std::slice::from_ref(&a));
        let callers = file.callers().await;
        let log = crate::tests::Log::default();
        let _guard = tracing::subscriber::set_default(log.subscriber("info"));
        // How many warnings and how much good news were logged since the last time.
        let said = || {
            let said = String::from_utf8(std::mem::take(&mut *log.0.lock().unwrap())).unwrap();
            assert!(!said.contains("ostro_u_reload"), "a token may have been given for the file's name: {said}");
            let warned = said.lines().filter(|line| line.contains("WARN") && line.contains("still count"));
            (warned.count(), said.matches("read OSTRO_TOKENS again").count())
        };
        // Whose tokens count two seconds after this change, and what was said until some looks later.
        let after = async |change: &dyn Fn()| {
            change();
            sleep(2 * LOOK).await;
            let sent = |token| headers(&[("authorization", &format!("Bearer {token}"))]);
            let mut known = [false; 3];
            for (known, token) in known.iter_mut().zip(["a", "b", "c"]) {
                *known = callers.principal(&sent(token)).await.is_ok();
            }
            sleep(3 * LOOK).await;
            (known, said())
        };
        assert_eq!(after(&|| {}).await, ([true, false, false], NOTHING));
        assert_eq!(after(&|| file.write(&text(&[&a, &b]))).await, ([true, true, false], GOOD));
        assert_eq!(after(&|| file.write(&text(&[&b]))).await, ([false, true, false], GOOD));
        // An empty list would lock out the servers themselves.
        for wrong in ["", "[1]", "[]"] {
            assert_eq!(after(&|| file.write(wrong)).await, ([false, true, false], WRONG), "{wrong:?}");
        }
        let gone = || std::fs::remove_file(&file.0).unwrap();
        assert_eq!(after(&gone).await, ([false, true, false], WRONG));
        // The text that was good before is good news again.
        assert_eq!(after(&|| file.write(&text(&[&b]))).await, ([false, true, false], GOOD));
        // Of the same size, and with the time put back.
        let replace = || {
            let time = std::fs::metadata(&file.0).unwrap().modified().unwrap();
            file.write(&text(&[&c]));
            std::fs::File::options().write(true).open(&file.0).unwrap().set_modified(time).unwrap();
        };
        assert_eq!(after(&replace).await, ([false, false, true], GOOD));

        // As from a disk that does not answer for a while: one read is under way, however long that takes.
        let (reads, answers) = (AtomicUsize::new(0), Arc::new(tokio::sync::Notify::new()));
        let text = Json::from([a]).to_string().into_bytes();
        let read = {
            let (answers, text) = (answers.clone(), text.clone());
            move || {
                let (first, answers, text) = (reads.fetch_add(1, SeqCst) == 0, answers.clone(), text.clone());
                async move {
                    if first {
                        answers.notified().await;
                    }
                    Ok(text)
                }
            }
        };
        let (sender, known) = watch::channel(parse(&text).unwrap());
        let task = tokio::spawn(read_again(read, text, sender));
        sleep(LOOK + READ / 2).await;
        assert_eq!(said(), NOTHING);
        sleep(READ).await;
        assert_eq!(said(), WRONG);
        sleep(10 * READ).await;
        assert_eq!(said(), NOTHING);
        assert_eq!(known.borrow().len(), 1);
        answers.notify_one();
        sleep(2 * LOOK).await;
        assert_eq!(said(), GOOD);
        drop(known);
        sleep(LOOK).await;
        assert!(task.is_finished());
    }

    #[tokio::test(start_paused = true)]
    async fn the_file_is_read_no_more_once_nobody_asks() {
        let file = File::new("ends", &[entry("a", "a", &[])]);
        let callers = file.callers().await;
        let tasks = || tokio::runtime::Handle::current().metrics().num_alive_tasks();
        sleep(LOOK).await;
        assert_eq!(tasks(), 1);
        drop(callers);
        sleep(LOOK).await;
        assert_eq!(tasks(), 0);
    }

    fn person(proven: Proven) -> Principal {
        Principal {
            name: "zo\u{eb} \u{1f600} \"\u{7f}".into(),
            groups: vec!["data-eng".into(), SERVERS.into()],
            proven,
        }
    }

    fn sent(token: &str, told: &[&str]) -> HeaderMap {
        let mut all = headers(&[("authorization", &format!("Bearer {token}"))]);
        for told in told {
            all.append(FOR, told.parse().unwrap());
        }
        all
    }

    /// The code of a refusal, and whether it is of the server that passed the request on.
    async fn refusal(callers: &Callers, headers: &HeaderMap) -> (tonic::Code, bool) {
        let refused = callers.principal(headers).await.unwrap_err();
        (refused.code(), refused.metadata().contains_key(OF_SERVER))
    }

    #[tokio::test]
    async fn a_request_for_somebody_else_is_taken_from_a_server_and_refused_from_anybody_else() {
        use tonic::Code::{InvalidArgument, PermissionDenied, Unauthenticated};
        let known = [entry("server", "node", &["x", SERVERS]), entry("client", "client", &["x", AGENTS])];
        let file = File::new("behalf", &known);
        let (callers, open) = (file.callers().await, Callers::default());
        let told = person(Proven::Token).passed_on().unwrap();
        let told = told.to_str().unwrap();

        assert_eq!(callers.principal(&sent("server", &[])).await.unwrap().name, "node");
        assert_eq!(callers.principal(&sent("client", &[])).await.unwrap().name, "client");
        let passed = callers.principal(&sent("server", &[told])).await.unwrap();
        let proven = Proven::OnBehalfOf { by: "node".into(), proven: Proven::Token.into() };
        assert_eq!(passed, person(proven));
        for told in [told, "", "{}"] {
            assert_eq!(refusal(&callers, &sent("client", &[told])).await, (PermissionDenied, true), "{told}");
            // Where nobody is asked, nobody is a server.
            assert_eq!(refusal(&open, &sent("server", &[told])).await, (PermissionDenied, true), "{told}");
            // An unknown caller is told no more than that.
            assert_eq!(refusal(&callers, &sent("nobody", &[told])).await, (Unauthenticated, true), "{told}");
        }
        // A server that cannot be understood does not get to act as itself instead.
        let blank = r#"{"name": " ", "groups": [], "proven": "token"}"#;
        for wrong in [&[told, told][..], &[""], &["somebody"], &[blank], &[r#"{"name": "a", "groups": []}"#]] {
            assert_eq!(refusal(&callers, &sent("server", wrong)).await, (InvalidArgument, false), "{wrong:?}");
        }
    }

    #[tokio::test]
    async fn a_caller_whom_the_server_before_did_not_ask_is_refused_where_callers_are_asked() {
        let file = File::new("unasked", &[entry("server", "node", &[SERVERS])]);
        let (callers, open) = (file.callers().await, Callers::default());
        let twice = Proven::OnBehalfOf { by: "another".into(), proven: Proven::Anonymous.into() };
        for nobody in [Principal::anonymous(), person(Proven::Anonymous), person(twice)] {
            let told = nobody.passed_on().unwrap();
            let sent = sent("server", &[told.to_str().unwrap()]);
            let refused = callers.principal(&sent).await.unwrap_err();
            assert_eq!(refused.code(), tonic::Code::Unauthenticated);
            assert!(refused.message().contains("\"node\"") && refused.message().contains("asked nobody"), "{refused}");
            // It is what is true of the person, and not of the server's token.
            assert!(!refused.metadata().contains_key(OF_SERVER));
            assert_eq!(open.principal(&sent).await.unwrap(), Principal::anonymous());
        }
    }

    /// The group's name in what a server says of a person, or in what another way of proving says, makes no server.
    #[test]
    fn only_a_token_of_the_file_gives_the_right_to_speak_for_others() {
        let passed = Proven::OnBehalfOf { by: "node".into(), proven: Proven::Token.into() };
        let may = [Proven::Token, passed, Proven::Other("oidc".into()), Proven::Anonymous]
            .map(|proven| person(proven).may_speak_for_others());
        assert_eq!(may, [true, false, false, false]);
        assert!(!Principal { groups: vec![], ..person(Proven::Token) }.may_speak_for_others());
    }

    /// The name and the groups come from outside, and end in logs, on pages and in what gives rights.
    ///
    /// Also what the log says: no other test may come to that line, as above.
    #[test]
    fn what_is_said_of_a_caller_outside_is_taken_only_if_it_can_be_a_name() {
        let callers = Callers::default();
        let of = |name: &str, groups: &[String]| {
            taken("oidc", (name.into(), groups.into())).map(|taken| callers.outsider("oidc", taken))
        };
        let refused = |outcome: Result<Principal, String>| {
            let refused = outcome.unwrap_err();
            assert!(!refused.contains("zoe"), "{refused}");
        };
        for name in ["zoe", "Zo\u{eb} \u{3a9}", "zoe@example.com", "mi\u{212a}e", &"x".repeat(256)] {
            let caller = of(name, &[]).unwrap();
            assert_eq!((&*caller.name, caller.proven), (name, Proven::Other("oidc".into())));
        }
        let mut wrong =
            ["", " ", " zoe", "zoe ", "\u{a0}zoe", "zoe\n", "z\noe", "zoe\0", "zoe\u{1b}[31m", "zoe\u{85}x"]
                .map(str::to_owned)
                .to_vec();
        for (first, last) in [('\u{200b}', '\u{200f}'), ('\u{2028}', '\u{202e}'), ('\u{2060}', '\u{2069}')] {
            wrong.extend((first..=last).map(|unseen| format!("zoe{unseen}x")));
        }
        wrong.extend(["zoe\u{feff}x".into(), "x".repeat(257), "\u{eb}".repeat(129)]);
        for name in &wrong {
            refused(of(name, &[]));
        }
        let many: Vec<_> = (0..257).map(|number| format!("g{number}")).collect();
        assert_eq!(of("zoe", &many[1..]).unwrap().groups, many[1..]);
        refused(of("zoe", &many));

        // One that cannot be taken is left out alone, and that is said once, without what it was.
        let log = crate::tests::Log::default();
        let _guard = tracing::subscriber::set_default(log.subscriber("info"));
        wrong.extend([SERVERS.into(), AGENTS.into(), "system:SECRET".into()]);
        let left_out = wrong.len();
        wrong.extend(["data-eng".into(), "/system:servers".into()]);
        for _ in 0..2 {
            let caller = of("zoe", &wrong).unwrap();
            assert_eq!(caller.groups, ["data-eng", "/system:servers"]);
            assert!(!caller.may_speak_for_others());
        }
        let said = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        assert_eq!(said.lines().count(), 1, "{said}");
        for what in ["WARN", "are not taken", "oidc", "zoe", &format!("left_out={left_out}")] {
            assert!(said.contains(what), "without {what}: {said}");
        }
        assert!(!said.contains("SECRET") && !said.contains("servers"), "{said}");
    }

    /// As from a newer server while the servers are replaced one by one.
    #[tokio::test]
    async fn a_proof_that_this_server_does_not_know_is_taken_with_its_word() {
        let file = File::new("other", &[entry("server", "node", &[SERVERS])]);
        let callers = file.callers().await;
        for word in [serde_json::json!("oidc"), serde_json::json!({"oidc": {"issuer": "https://sso.example.com"}})] {
            let told = serde_json::json!({"name": "a", "groups": [], "proven": word}).to_string();
            let caller = callers.principal(&sent("server", &[&told])).await.unwrap();
            assert_eq!(caller.proven, Proven::OnBehalfOf { by: "node".into(), proven: Proven::Other(word).into() });
            // The next server is told the same word.
            let told = caller.passed_on().unwrap();
            let next = callers.principal(&sent("server", &[told.to_str().unwrap()])).await.unwrap();
            assert_eq!(next.proven, Proven::OnBehalfOf { by: "node".into(), proven: caller.proven.into() });
        }
    }

    /// A known word in another shape is not a new one: it may say that nobody was asked.
    #[tokio::test]
    async fn what_is_no_proof_and_a_known_one_in_a_wrong_shape_are_refused() {
        use serde_json::json;
        let file = File::new("shapes", &[entry("server", "node", &[SERVERS])]);
        let callers = file.callers().await;
        for wrong in [
            json!(null),
            json!(42),
            json!(true),
            json!([]),
            json!(["oidc"]),
            json!(""),
            json!(" "),
            json!({}),
            json!({"": 1}),
            json!({"oidc": 1, "saml": 1}),
            json!("Anonymous"),
            json!("TOKEN"),
            json!("onBehalfOf"),
            json!("on_behalf_of"),
            json!({"anonymous": {}}),
            json!({"anonymous": null}),
            json!({"token": null}),
            json!({"Token": 1}),
            json!({"on_behalf_of": null}),
            json!({"on_behalf_of": {"proven": "anonymous"}}),
            json!({"on_behalf_of": {"by": " ", "proven": "token"}}),
            json!({"on_behalf_of": {"by": 1, "proven": "token"}}),
            json!({"on_behalf_of": {"by": "a"}}),
            json!({"on_behalf_of": ["a", "token"]}),
            json!({"on_behalf_of": {"by": "a", "proven": null}}),
        ] {
            let told = json!({"name": "a", "groups": [], "proven": wrong}).to_string();
            let refused = refusal_or_caller(&callers, &told).await;
            assert_eq!(refused, Err(tonic::Code::InvalidArgument), "{wrong}");
        }
    }

    async fn refusal_or_caller(callers: &Callers, told: &str) -> Result<Principal, tonic::Code> {
        callers.principal(&sent("server", &[told])).await.map_err(|refused| refused.code())
    }

    /// The operator is sent to what is missing: the file at one, the group at the other.
    #[tokio::test]
    async fn a_refusal_to_hear_of_somebody_else_names_its_reason() {
        let file = File::new("reason", &[entry("client", "client", &[])]);
        let (callers, open) = (file.callers().await, Callers::default());
        let told = person(Proven::Token).passed_on().unwrap();
        let sent = sent("client", &[told.to_str().unwrap()]);
        let of = async |callers: &Callers| callers.principal(&sent).await.unwrap_err().message().to_owned();
        let (group, unasked) = (of(&callers).await, of(&open).await);
        assert!(group.contains("\"client\"") && group.contains(SERVERS) && !group.contains("OSTRO_TOKENS"), "{group}");
        assert!(unasked.contains("OSTRO_TOKENS") && !unasked.contains(SERVERS), "{unasked}");
    }

    #[test]
    fn the_record_names_a_caller_as_it_is_or_not_at_all() {
        let of = |name: &str, groups: &[&str], proven| Principal {
            name: name.into(),
            groups: groups.iter().map(|&group| group.into()).collect(),
            proven,
        };
        let by = |by: &str, proven| Proven::OnBehalfOf { by: by.into(), proven: Box::new(proven) };
        let other = || Proven::Other(serde_json::json!({"mtls": {"serial": "not-for-the-record"}}));
        let actor = |name: &str, proven: &str, groups: &[&str], via: &str| Actor {
            name: name.into(),
            proven: proven.into(),
            groups: groups.iter().map(|&group| group.into()).collect(),
            via: via.into(),
        };
        for (caller, wanted) in [
            (Principal::anonymous(), actor("", "", &[], "")),
            (of("anonymous", &[], by("s2", Proven::Anonymous)), actor("", "", &[], "s2")),
            (of("anonymous", &["g"], Proven::Token), actor("anonymous", "token", &["g"], "")),
            (of("alice", &["g", "h"], other()), actor("alice", "mtls", &["g", "h"], "")),
            (of("alice", &["g"], by("s2", by("s1", other()))), actor("alice", "mtls", &["g"], "s2")),
        ] {
            assert_eq!(caller.actor().unwrap(), wanted);
        }
        let groups = ["g", "h\0"];
        for zero in [
            of("a\0", &[], Proven::Token),
            of("a", &groups, Proven::Token),
            of("a", &[], by("s\0", Proven::Token)),
            of("a", &[], Proven::Other("w\0".into())),
        ] {
            let status = zero.actor().unwrap_err();
            assert!(status.code() == Code::FailedPrecondition && status.message().contains("zero"), "{status}");
        }
        // To the byte: with what was done the row is as large as a batch keeps room for.
        let most = MOST_AUDIT_BYTES - WHAT_WAS_DONE - "token".len();
        assert!(of(&"n".repeat(most), &[], Proven::Token).actor().is_ok());
        let status = of(&"n".repeat(most + 1), &[], Proven::Token).actor().unwrap_err();
        assert!(status.message().contains("253953 bytes") && !status.message().contains("nn"), "{status}");
    }
}
