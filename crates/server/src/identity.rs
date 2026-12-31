//! Who is calling: each request to a server carries a known caller, its principal, or is refused.
//!
//! What a caller may do is not decided here. Whoever is known may call anything.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use axum::extract::{Request as HttpRequest, State};
use axum::http::HeaderMap;
use axum::http::header::AUTHORIZATION;
use axum::middleware::{self, Next};
use axum::response::Response as HttpResponse;
use ostro_blob::{is_sha256, sha256};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use tonic::metadata::{AsciiMetadataValue, MetadataValue};
use tonic::service::Routes;
use tonic::{Request, Status};
use tracing::{debug, info, warn};

/// The group of the servers themselves. A caller in it may make a request for somebody else ([`FOR`]).
pub const SERVERS: &str = "system:servers";
/// The group of the agents. Nothing asks for it yet: an agent needs a token, and any will do.
#[allow(dead_code, reason = "named here so that files of tokens can say it before anything asks for it")]
pub const AGENTS: &str = "system:agents";

/// The metadata in which a server that passes a request on says whose it is: a [`Principal`] in JSON.
pub const FOR: &str = "x-ostro-for";

/// On a refusal of the server that passed a request on, and not of the person it was from.
pub const OF_SERVER: &str = "x-ostro-refused-server";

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
    /// In a way that a newer server knows and this one does not: its word for it, alone or with more about it.
    #[serde(untagged)]
    Other(Json),
}

impl Proven {
    /// Whether nobody asked the caller itself, through however many servers it came.
    fn by_nobody(&self) -> bool {
        match self {
            Self::Anonymous => true,
            Self::OnBehalfOf { proven, .. } => proven.by_nobody(),
            Self::Token | Self::Other(_) => false,
        }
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
    fn anonymous() -> Self {
        Self { name: "anonymous".into(), groups: vec![], proven: Proven::Anonymous }
    }

    /// Whether this caller's word for who somebody else is counts. The name of the group alone gives no such right:
    /// other ways to prove a caller, and other servers, have groups of their own making.
    fn may_speak_for_others(&self) -> bool {
        self.proven == Proven::Token && self.groups.iter().any(|group| group == SERVERS)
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

/// How this server tells who calls it. By default it does not: every caller is `anonymous`.
#[derive(Clone, Default)]
pub struct Callers(Option<watch::Receiver<Known>>);

impl Callers {
    /// By the file of tokens at `path`, which a task of its own reads again while somebody asks.
    pub async fn from_file(path: PathBuf) -> anyhow::Result<Self> {
        let read = move || read(path.clone());
        let text = timeout(READ, read()).await.context(UNREAD)??;
        let (sender, known) = watch::channel(parse(&text)?);
        tokio::spawn(read_again(read, text, sender));
        Ok(Self(Some(known)))
    }

    pub fn are_asked(&self) -> bool {
        self.0.is_some()
    }

    /// Whose request this is, by its headers. No refusal repeats what was sent as a token.
    fn principal(&self, headers: &HeaderMap) -> Result<Principal, Status> {
        let caller = match &self.0 {
            None => Principal::anonymous(),
            Some(known) => of_token(&known.borrow(), headers).map_err(of_server)?,
        };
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
                "{FOR} counts only at a server that asks who calls, and the one that refuses it has no OSTRO_TOKENS"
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
                "the server {:?} passed this on and asked nobody who was calling: it has no OSTRO_TOKENS",
                caller.name
            )));
        }
        Ok(Principal { name, groups, proven: Proven::OnBehalfOf { by: caller.name, proven: proven.into() } })
    }
}

fn of_server(mut refusal: Status) -> Status {
    refusal.metadata_mut().insert(OF_SERVER, MetadataValue::from_static("1"));
    refusal
}

/// `Control`, wherever it is served, behind [`ask`].
pub fn asked(callers: Callers, service: Routes) -> Routes {
    service.into_axum_router().route_layer(middleware::from_fn_with_state(callers, ask)).into()
}

/// The layer in front of every service: a call is known to be somebody's, or refused before its body is read.
pub async fn ask(State(callers): State<Callers>, mut request: HttpRequest, next: Next) -> HttpResponse {
    let rpc = request.uri().path();
    match callers.principal(request.headers()) {
        Ok(caller) => {
            if let Proven::OnBehalfOf { by, proven } = &caller.proven {
                debug!(rpc, caller = caller.name, groups = ?caller.groups, by, ?proven, "on behalf of somebody else");
            }
            request.extensions_mut().insert(caller);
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

fn of_token(known: &Known, headers: &HeaderMap) -> Result<Principal, Status> {
    let mut sent = headers.get_all(AUTHORIZATION).iter();
    let Some(value) = sent.next() else {
        return Err(Status::unauthenticated(
            "no token: this server takes `authorization: Bearer TOKEN`, and its programs send what OSTRO_TOKEN_FILE or \
             OSTRO_TOKEN has",
        ));
    };
    let token = value.as_bytes().split_at_checked(7).filter(|_| sent.next().is_none());
    let Some((_, token)) = token.filter(|(scheme, token)| scheme.eq_ignore_ascii_case(b"bearer ") && !token.is_empty())
    else {
        return Err(Status::unauthenticated("the authorization is not one `Bearer TOKEN`"));
    };
    known.get(&sha256(token)).cloned().ok_or_else(|| Status::unauthenticated("no such token is known here"))
}

const UNREAD: &str = "the disk did not give it within 5 s";

/// The file's text. Only a regular file has one: a pipe would wait for whoever writes to it, and give each text once.
async fn read(path: PathBuf) -> anyhow::Result<Vec<u8>> {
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

/// Whether this can be a caller's name, in the file or by a server's word.
fn is_name(name: &str) -> bool {
    !name.trim().is_empty()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    sha256: String,
    name: String,
    groups: Vec<String>,
}

/// The principals of a file's text, by digest. An error names an entry by its place and repeats nothing of the text:
/// a token may have been written there by mistake.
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
        ] {
            let said = format!("{:#}", parse(text.as_bytes()).unwrap_err());
            assert!(said.contains(why), "{text}: {said}");
            assert!(!said.contains("SECRET") && !said.contains(&digest[1..]), "{said}");
        }
    }

    #[tokio::test]
    async fn a_caller_is_who_its_token_is_and_nobody_without_one() {
        let file = File::new("lookup", &[entry("right", "somebody", &["data-eng"])]);
        let callers = file.callers().await;
        for sent in ["Bearer right", "bearer right", "BEARER right"] {
            let caller = callers.principal(&headers(&[("authorization", sent)])).unwrap();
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
            let refused = callers.principal(&all).unwrap_err();
            assert_eq!(refused.code(), tonic::Code::Unauthenticated, "{sent:?}");
            assert!(!refused.message().contains("right") && !refused.message().contains("wrong"), "{refused}");
        }
        // One that asks nobody does not look at what is sent either.
        for sent in [&[][..], &[("authorization", "Bearer right")]] {
            assert_eq!(Callers::default().principal(&headers(sent)).unwrap(), Principal::anonymous());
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
            let known = ["a", "b", "c"].map(|token| callers.principal(&sent(token)).is_ok());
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
    fn refusal(callers: &Callers, headers: &HeaderMap) -> (tonic::Code, bool) {
        let refused = callers.principal(headers).unwrap_err();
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

        assert_eq!(callers.principal(&sent("server", &[])).unwrap().name, "node");
        assert_eq!(callers.principal(&sent("client", &[])).unwrap().name, "client");
        let passed = callers.principal(&sent("server", &[told])).unwrap();
        let proven = Proven::OnBehalfOf { by: "node".into(), proven: Proven::Token.into() };
        assert_eq!(passed, person(proven));
        for told in [told, "", "{}"] {
            assert_eq!(refusal(&callers, &sent("client", &[told])), (PermissionDenied, true), "{told}");
            // Where nobody is asked, nobody is a server.
            assert_eq!(refusal(&open, &sent("server", &[told])), (PermissionDenied, true), "{told}");
            // An unknown caller is told no more than that.
            assert_eq!(refusal(&callers, &sent("nobody", &[told])), (Unauthenticated, true), "{told}");
        }
        // A server that cannot be understood does not get to act as itself instead.
        let blank = r#"{"name": " ", "groups": [], "proven": "token"}"#;
        for wrong in [&[told, told][..], &[""], &["somebody"], &[blank], &[r#"{"name": "a", "groups": []}"#]] {
            assert_eq!(refusal(&callers, &sent("server", wrong)), (InvalidArgument, false), "{wrong:?}");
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
            let refused = callers.principal(&sent).unwrap_err();
            assert_eq!(refused.code(), tonic::Code::Unauthenticated);
            assert!(refused.message().contains("\"node\"") && refused.message().contains("asked nobody"), "{refused}");
            // It is what is true of the person, and not of the server's token.
            assert!(!refused.metadata().contains_key(OF_SERVER));
            assert_eq!(open.principal(&sent).unwrap(), Principal::anonymous());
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

    /// As from a newer server while the servers are replaced one by one.
    #[tokio::test]
    async fn a_proof_that_this_server_does_not_know_is_taken_with_its_word() {
        let file = File::new("other", &[entry("server", "node", &[SERVERS])]);
        let callers = file.callers().await;
        for word in [serde_json::json!("oidc"), serde_json::json!({"oidc": {"issuer": "https://sso.example.com"}})] {
            let told = serde_json::json!({"name": "a", "groups": [], "proven": word}).to_string();
            let caller = callers.principal(&sent("server", &[&told])).unwrap();
            assert_eq!(caller.proven, Proven::OnBehalfOf { by: "node".into(), proven: Proven::Other(word).into() });
            // The next server is told the same word.
            let told = caller.passed_on().unwrap();
            let next = callers.principal(&sent("server", &[told.to_str().unwrap()])).unwrap();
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
            let refused = refusal_or_caller(&callers, &told);
            assert_eq!(refused, Err(tonic::Code::InvalidArgument), "{wrong}");
        }
    }

    fn refusal_or_caller(callers: &Callers, told: &str) -> Result<Principal, tonic::Code> {
        callers.principal(&sent("server", &[told])).map_err(|refused| refused.code())
    }

    /// The operator is sent to what is missing: the file at one, the group at the other.
    #[tokio::test]
    async fn a_refusal_to_hear_of_somebody_else_names_its_reason() {
        let file = File::new("reason", &[entry("client", "client", &[])]);
        let (callers, open) = (file.callers().await, Callers::default());
        let told = person(Proven::Token).passed_on().unwrap();
        let sent = sent("client", &[told.to_str().unwrap()]);
        let of = |callers: &Callers| callers.principal(&sent).unwrap_err().message().to_owned();
        let (group, unasked) = (of(&callers), of(&open));
        assert!(group.contains("\"client\"") && group.contains(SERVERS) && !group.contains("OSTRO_TOKENS"), "{group}");
        assert!(unasked.contains("OSTRO_TOKENS") && !unasked.contains(SERVERS), "{unasked}");
    }
}
