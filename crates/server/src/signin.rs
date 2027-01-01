//! A person signs in at the console in a browser. The server learns who it is, from the sign-in provider or by a token
//! of the file, and the browser keeps a signed cookie that no script can read: no token ever reaches a page.

use std::net::IpAddr;
use std::time::{Duration, SystemTime};

use anyhow::{Context, anyhow, ensure};
use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Request as HttpRequest, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE, COOKIE, LOCATION, ORIGIN, SET_COOKIE};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::{AppendHeaders, IntoResponse, Response as HttpResponse};
use axum::routing::{any, get, post};
use base64::Engine as _;
use base64::prelude::BASE64_URL_SAFE_NO_PAD as BASE64;
use hmac::{Hmac, KeyInit as _, Mac as _};
use ostro_proto::console::WayIn;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use sha2::{Digest as _, Sha256};
use tokio::time::timeout;
use tonic::Status;
use tracing::warn;

use crate::console::REQUEST;
use crate::identity::{Callers, NoPerson, Taken, encrypted, read, taken};
use crate::oidc::{NotSignedIn, Oidc, Web, known_error};

const LOGIN: &str = "/auth/login";
const CALLBACK: &str = "/auth/callback";
const TOKEN: &str = "/auth/token";

/// Without it nobody signs in at the console.
pub const KEY_FILE: &str = "OSTRO_SESSION_KEY_FILE";
const URL: &str = "OSTRO_CONSOLE_URL";
const INSECURE: &str = "OSTRO_CONSOLE_INSECURE_HTTP";
const HOURS: &str = "OSTRO_SESSION_HOURS";

/// How long the whole way from a code to a session may take. It is less than the time after which the request is given
/// up, so that the cookie of the sign-in is taken away in any case.
const WITHIN: Duration = Duration::from_secs(25);
/// The most that is read of what the form sends, in bytes.
const MOST_SENT: usize = 8 << 10;

/// Begins the name of a cookie where the console is encrypted. A browser takes one of such a name only from this host
/// itself, encrypted and for all of it. Else a page at a neighbouring name, or over plain HTTP at this one, could put
/// a cookie with somebody else's session into a person's browser.
const PREFIX: &str = "__Host-";
/// Who is signed in.
const SESSION: &str = "ostro_session";
/// A sign-in at the provider that has begun.
const BEGUN: &str = "ostro_signin";
/// The layout of a session's payload.
const VERSION: u8 = 1;
/// How long a person has at the provider, in seconds.
const MINUTES_10: u64 = 600;
/// The longest cookie that is made, with its name and attributes: a browser drops a longer one without a word.
const LONGEST_COOKIE: usize = 4096;
/// The longest path that is gone back to after a sign-in.
const LONGEST_NEXT: usize = 2048;
/// The shortest key, in bytes.
const SHORTEST_KEY: usize = 32;

/// Seconds since 1970.
pub fn now() -> u64 {
    SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_secs()
}

/// Whom a session is of.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "proven", rename_all = "lowercase")]
pub enum Who {
    /// As the provider named them when they signed in.
    Oidc { name: String, groups: Vec<String> },
    /// Whoever has the token of this digest in the file now.
    Token { sha256: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Session {
    v: u8,
    #[serde(flatten)]
    pub who: Who,
    iat: u64,
    /// Seconds since 1970.
    pub exp: u64,
}

/// What a sign-in at the provider has to come back with, and where it then goes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Begun {
    state: String,
    verifier: String,
    nonce: String,
    next: String,
    exp: u64,
}

/// What signs the cookies. It is never printed.
struct Key(Hmac<Sha256>);

impl Key {
    fn new(bytes: &[u8]) -> anyhow::Result<Self> {
        ensure!(bytes.len() >= SHORTEST_KEY, "a key has {SHORTEST_KEY} bytes at least, and it has {}", bytes.len());
        Ok(Self(Hmac::new_from_slice(bytes)?))
    }

    /// The value of a cookie with this payload. `of` is signed in front of it and tells the kinds of cookies apart: a
    /// session has none, and no other kind begins as JSON does.
    fn seal(&self, of: &str, payload: &impl Serialize) -> Option<String> {
        let payload = serde_json::to_vec(payload).ok()?;
        let mac = self.0.clone().chain_update(of).chain_update(&payload).finalize().into_bytes();
        Some(format!("{}.{}", BASE64.encode(payload), BASE64.encode(mac)))
    }

    /// What a cookie's value says, if this key signed it. In a time that tells nothing of the right signature.
    fn open<T: DeserializeOwned>(&self, of: &str, value: &str) -> Option<T> {
        let (payload, mac) = value.split_once('.')?;
        let (payload, mac) = (BASE64.decode(payload).ok()?, BASE64.decode(mac).ok()?);
        self.0.clone().chain_update(of).chain_update(&payload).verify_slice(&mac).ok()?;
        serde_json::from_slice(&payload).ok()
    }

    /// Whether the two are alike, in a time that tells nothing of where they differ.
    fn alike(&self, one: &str, other: &str) -> bool {
        let of_other = self.0.clone().chain_update(other).finalize().into_bytes();
        self.0.clone().chain_update(one).verify_slice(&of_other).is_ok()
    }
}

/// What nobody can guess. `None`: the system has no random bytes.
fn random() -> Option<String> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).ok()?;
    Some(BASE64.encode(bytes))
}

/// The proof of a verifier that the provider is shown before it (RFC 7636, `S256`).
fn challenge(verifier: &str) -> String {
    BASE64.encode(Sha256::digest(verifier))
}

/// Where to go after a sign-in: a path on this console, and the first page in place of anything else. A browser takes
/// `//` and `/\` for the beginning of another host, and leaves out control characters before it looks.
fn next_path(asked: &str) -> &str {
    let plain = asked.bytes().all(|byte| byte.is_ascii_graphic() && !br#"\""#.contains(&byte));
    let here = asked.starts_with('/') && !asked.contains("//") && asked.len() <= LONGEST_NEXT;
    if plain && here { asked } else { "/" }
}

/// The value of the cookie `name`. An error if there are two: without [`PREFIX`] a page of a name above or beside this
/// one can set a cookie here too, and nothing tells which one is the console's.
fn cookie<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, ()> {
    let sent = headers.get_all(COOKIE).iter().filter_map(|value| value.to_str().ok());
    let pairs = sent.flat_map(|value| value.split(';')).filter_map(|pair| pair.trim().split_once('='));
    let mut named = pairs.filter(|(known, _)| *known == name).map(|(_, value)| value);
    let first = named.next();
    if named.next().is_some() { Err(()) } else { Ok(first) }
}

/// What signs people in at the console's port. Nothing of it counts on the other one.
pub struct Browsers {
    key: Key,
    /// The console's address as a browser has it, without a slash at the end.
    url: String,
    /// Whether that is `https`.
    secure: bool,
    /// How long a session lasts, in seconds.
    lasts: u64,
}

impl Browsers {
    /// Each setting of theirs.
    pub const SETTINGS: [&str; 4] = [KEY_FILE, URL, INSECURE, HOURS];

    /// By the settings `get` gives. `hosts` are those that the console answers to.
    pub async fn from(get: impl Fn(&str) -> Option<String>, hosts: &[String]) -> anyhow::Result<Self> {
        // Without the file's name, which may be the key that was put there by mistake.
        let key = async { Key::new(&read(get(KEY_FILE).unwrap_or_default().into()).await?) };
        let key = key.await.context(KEY_FILE)?;
        let given =
            get(URL).with_context(|| format!("a sign-in at the console needs {URL}, its address in a browser"))?;
        let url = given.strip_suffix('/').unwrap_or(&given).to_ascii_lowercase();
        let secure = ostro_http::is_https(&url).context(URL)?;
        // A browser leaves it out, and its `Origin` is compared with this.
        let url = url.strip_suffix(if secure { ":443" } else { ":80" }).unwrap_or(&url).to_owned();
        let host = url.split_once("://").map_or("", |(_, host)| host);
        ensure!(!host.contains(['/', '?', '#']), "{URL} has more than a host: the console is at the root of one");
        let insecure = get(INSECURE).is_some_and(|insecure| insecure == "yes");
        if !secure && !is_loopback(&url) {
            encrypted(URL, &url, insecure, INSECURE, "whoever is on its way can take a session and use it")?;
            warn!("{URL} is not encrypted: whoever is on its way can take a session and use it");
        }
        ensure!(
            hosts.iter().any(|known| known.eq_ignore_ascii_case(host)),
            "{URL}: its host is not in OSTRO_CONSOLE_HOSTS, so the console would refuse every browser that came by it; \
             the host looked for is {host}, as a browser sends it, so without a port that is the default"
        );
        let hours =
            get(HOURS).map_or(Ok(8), |hours| hours.parse::<u64>()).ok().filter(|hours| (1..=168).contains(hours));
        let hours = hours.with_context(|| format!("{HOURS} is a number of hours from 1 to 168"))?;
        Ok(Self { key, url, secure, lasts: hours * 3600 })
    }

    /// How this console's cookie of this kind is called.
    fn named(&self, kind: &str) -> String {
        format!("{}{kind}", if self.secure { PREFIX } else { "" })
    }

    /// What sets a cookie, or takes it away if it lasts for no time.
    fn set(&self, kind: &str, value: &str, lasts: u64) -> String {
        let secure = if self.secure { "; Secure" } else { "" };
        format!("{}={value}; Path=/; Max-Age={lasts}; HttpOnly; SameSite=Lax{secure}", self.named(kind))
    }

    /// Whether a page of the console itself asks. The port's own rules have compared the host alone: over the other
    /// scheme a page of the same host may be one that somebody on the way wrote.
    fn is_own_page(&self, headers: &HeaderMap) -> bool {
        headers.get(ORIGIN).is_some_and(|origin| origin == self.url.as_str())
    }

    /// What sets the cookie of a new session. `None`: it would be too long for a browser.
    fn start(&self, who: Who, now: u64) -> Option<String> {
        let session = Session { v: VERSION, who, iat: now, exp: now + self.lasts };
        let set = self.set(SESSION, &self.key.seal("", &session)?, self.lasts);
        (set.len() <= LONGEST_COOKIE).then_some(set)
    }

    fn back(&self) -> String {
        format!("{}{CALLBACK}", self.url)
    }

    /// Where the browser goes to sign in, and the cookie with which it comes back.
    async fn begin(&self, web: &Web, next: &str, now: u64) -> anyhow::Result<(String, String)> {
        let secret = || random().context("the system gives no random bytes");
        let (state, verifier, nonce) = (secret()?, secret()?, secret()?);
        let to = web.begin(&self.back(), &state, &nonce, &challenge(&verifier)).await?;
        let begun = Begun { state, verifier, nonce, next: next.into(), exp: now + MINUTES_10 };
        let begun = self.key.seal(BEGUN, &begun).context("the cookie cannot be written")?;
        Ok((to, self.set(BEGUN, &begun, MINUTES_10)))
    }

    /// The cookie of the session of whoever comes back from the provider, and where they go next.
    async fn end(
        &self,
        oidc: &Oidc,
        web: &Web,
        headers: &HeaderMap,
        uri: &Uri,
    ) -> Result<(String, String), NotSignedIn> {
        let refused = |why: &str| NotSignedIn::Refused(why.into());
        // Before anything else of the request: else a page elsewhere could sign this browser in as somebody else.
        let begun =
            cookie(headers, &self.named(BEGUN)).ok().flatten().and_then(|value| self.key.open::<Begun>(BEGUN, value));
        let state = parameter(uri, "state").unwrap_or_default();
        let begun = begun.filter(|begun| self.key.alike(&state, &begun.state)).ok_or_else(|| {
            refused("the sign-in did not begin in this browser at this address, or it is over already")
        })?;
        if now() >= begun.exp {
            return Err(refused("the sign-in took more than 10 minutes"));
        }
        if let Some(error) = parameter(uri, "error") {
            let code = known_error(&error).map(|code| format!(" ({code})")).unwrap_or_default();
            return Err(refused(&format!("the sign-in provider answered with an error{code}")));
        }
        let code = parameter(uri, "code").ok_or_else(|| refused("the sign-in provider's answer has no code"))?;
        let who = oidc.sign_in(web, &self.back(), &code, &begun.verifier, &begun.nonce).await?;
        let Taken { name, groups, left_out } = taken("oidc", who).map_err(NotSignedIn::Refused)?;
        if left_out > 0 {
            warn!(left_out, "groups of somebody who signs in at the console are not taken from oidc");
        }
        let session = self.start(Who::Oidc { name, groups }, now());
        let session = session.ok_or_else(|| refused("there are too many groups for the cookie of a session"))?;
        Ok((session, begun.next))
    }

    /// The session of these headers, if there is a cookie of one. Whose it is may no longer hold.
    pub fn session(&self, headers: &HeaderMap, now: u64) -> Result<Option<Session>, Status> {
        let none = || Status::unauthenticated("the cookie is no session of this console: sign in again");
        let Some(value) = cookie(headers, &self.named(SESSION)).map_err(|()| none())? else { return Ok(None) };
        // Browsers send a cookie with what a page of another origin asks for too.
        if !self.is_own_page(headers) {
            return Err(Status::unauthenticated(format!("a session counts only for a page of {}", self.url)));
        }
        let session: Session = self.key.open("", value).ok_or_else(none)?;
        if session.v != VERSION {
            return Err(none());
        }
        if now >= session.exp {
            return Err(Status::unauthenticated("the session has ended: sign in again"));
        }
        Ok(Some(session))
    }
}

/// How a person can sign in at this console.
pub fn ways(callers: &Callers) -> Vec<WayIn> {
    if callers.browsers().is_none() {
        return vec![];
    }
    let way = |there: bool, way: &str, path: &str| there.then(|| WayIn { way: way.into(), path: path.into() });
    let provider = way(callers.web().is_some(), "provider", LOGIN);
    provider.into_iter().chain(way(callers.have_a_file(), "token", TOKEN)).collect()
}

/// What a browser asks for to sign in and out, on the console's port. Nothing is there if nobody can.
pub fn routes(callers: Callers) -> Router {
    let nowhere = || async { StatusCode::NOT_FOUND };
    Router::new()
        .route(LOGIN, get(login))
        .route(CALLBACK, get(callback))
        .route(TOKEN, post(by_token).layer(DefaultBodyLimit::max(MOST_SENT)))
        .route("/auth/logout", post(logout))
        .route("/auth", any(nowhere))
        .route("/auth/{*rest}", any(nowhere))
        .layer(middleware::from_fn_with_state(callers.clone(), if_any))
        .with_state(callers)
}

async fn if_any(State(callers): State<Callers>, request: HttpRequest, next: Next) -> HttpResponse {
    let mut answer = match callers.browsers() {
        // A body that never ends is not waited for.
        Some(_) => {
            let answer = timeout(REQUEST, next.run(request)).await;
            answer.unwrap_or_else(|_| StatusCode::SERVICE_UNAVAILABLE.into_response())
        }
        None => StatusCode::NOT_FOUND.into_response(),
    };
    answer.headers_mut().insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    answer
}

/// The first value of this name in the query.
fn parameter(uri: &Uri, name: &str) -> Option<String> {
    let mut query = form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes());
    query.find(|(known, _)| known == name).map(|(_, value)| value.into_owned())
}

/// Sends the browser to the provider, with a cookie of what it has to come back with.
async fn login(State(callers): State<Callers>, uri: Uri) -> HttpResponse {
    let (Some(browsers), Some((_, web))) = (callers.browsers(), callers.web()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let next = parameter(&uri, "next").unwrap_or_default();
    match browsers.begin(web, next_path(&next), now()).await {
        Ok((to, begun)) => (StatusCode::FOUND, [(LOCATION, to), (SET_COOKIE, begun)]).into_response(),
        Err(why) => not_signed_in(&NotSignedIn::Silent(why)),
    }
}

/// Where the provider sends the browser back to. Whatever comes of it, the sign-in that began is over.
async fn callback(State(callers): State<Callers>, headers: HeaderMap, uri: Uri) -> HttpResponse {
    let (Some(browsers), Some((oidc, web))) = (callers.browsers(), callers.web()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let over = (SET_COOKIE, browsers.set(BEGUN, "", 0));
    let ended = timeout(WITHIN, browsers.end(oidc, web, &headers, &uri)).await;
    match ended.unwrap_or_else(|_| Err(NotSignedIn::Silent(anyhow!("it took more than {WITHIN:?}")))) {
        Ok((session, next)) => {
            let headers = AppendHeaders([over, (SET_COOKIE, session), (LOCATION, next)]);
            (StatusCode::FOUND, headers).into_response()
        }
        Err(why) => (AppendHeaders([over]), not_signed_in(&why)).into_response(),
    }
}

/// The page for whoever is not signed in, and a line in the log. Neither has anything that the browser sent, or that the
/// provider says of the person.
fn not_signed_in(why: &NotSignedIn) -> HttpResponse {
    let (status, why) = match why {
        NotSignedIn::Refused(why) => {
            warn!("a sign-in at the console failed: {why}");
            (StatusCode::FORBIDDEN, why.as_str())
        }
        NotSignedIn::Silent(why) => {
            warn!("a sign-in at the console failed, and may succeed later: {why:#}");
            (StatusCode::BAD_GATEWAY, "the sign-in provider did not answer as it should, and may do so in a moment")
        }
    };
    let why = why.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;");
    let page = format!(
        "<!doctype html>\n<html lang=\"en\">\n<meta charset=\"utf-8\">\n<title>Not signed in</title>\n\
         <p>You are not signed in: {why}.</p>\n<p><a href=\"{LOGIN}\">Sign in again</a></p>\n</html>\n"
    );
    (status, [(CONTENT_TYPE, "text/html; charset=utf-8")], page).into_response()
}

/// The refusal of what a page at another address than the console's asks for.
fn elsewhere(browsers: &Browsers) -> HttpResponse {
    (StatusCode::FORBIDDEN, format!("This console is at {}: sign in and out there.", browsers.url)).into_response()
}

/// Opens a session for whoever has a token of the file, and for nobody else: one that another service would know is not
/// sent there, as it may be a password.
async fn by_token(State(callers): State<Callers>, headers: HeaderMap, body: Bytes) -> HttpResponse {
    let Some(browsers) = callers.browsers().filter(|_| callers.have_a_file()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if !browsers.is_own_page(&headers) {
        return elsewhere(browsers);
    }
    let sent: Json = serde_json::from_slice(&body).unwrap_or_default();
    let Some(token) = sent.get("token").and_then(Json::as_str) else {
        return (StatusCode::BAD_REQUEST, "The body has to be {\"token\": \"...\"}.").into_response();
    };
    let token = token.trim();
    let sha256 = ostro_blob::sha256(token.as_bytes());
    // Nothing is nobody's token, whatever the file has.
    let who = if token.is_empty() { Err(NoPerson::Unknown) } else { callers.person(&sha256) };
    let why = match who {
        Ok(_) => match browsers.start(Who::Token { sha256 }, now()) {
            Some(session) => return (StatusCode::NO_CONTENT, [(SET_COOKIE, session)]).into_response(),
            None => "This server could not make a session.",
        },
        Err(NoPerson::Program) => {
            "This token is for a program of this system, a server or an agent, and opens no session."
        }
        Err(NoPerson::Unknown) if callers.web().is_some() => {
            "This token is not in the server's file of tokens, and this form takes no other: with an account of the \
             sign-in provider, sign in at /auth/login."
        }
        Err(NoPerson::Unknown) => {
            "This token is not in the server's file of tokens, and this form takes no other: one that another service \
             knows is for the command line."
        }
    };
    warn!("a sign-in at the console by a token failed: {why}");
    (StatusCode::UNAUTHORIZED, why).into_response()
}

/// Takes the cookie away. The session in it stays good until it ends, for whoever has a copy.
async fn logout(State(callers): State<Callers>, headers: HeaderMap) -> HttpResponse {
    let Some(browsers) = callers.browsers() else { return StatusCode::NOT_FOUND.into_response() };
    if !browsers.is_own_page(&headers) {
        return elsewhere(browsers);
    }
    (StatusCode::NO_CONTENT, [(SET_COOKIE, browsers.set(SESSION, "", 0))]).into_response()
}

/// Whether the host of this URL is this machine for whoever asks.
fn is_loopback(url: &str) -> bool {
    let url = url.parse::<Uri>().unwrap_or_default();
    let host = url.host().unwrap_or_default().trim_matches(['[', ']']);
    host == "localhost" || host.parse::<IpAddr>().is_ok_and(|address| address.is_loopback())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::tests::Secret;

    const NOW: u64 = 1_800_000_000;

    const COOKIE_NAME: &str = "__Host-ostro_session";

    fn browsers() -> Browsers {
        Browsers {
            key: Key::new(&[7; 32]).unwrap(),
            url: "https://ostro.example.com".into(),
            secure: true,
            lasts: 3600,
        }
    }

    fn alice() -> Who {
        Who::Oidc { name: "alice".into(), groups: vec!["data-eng".into()] }
    }

    fn sent(cookies: &[&str]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(ORIGIN, "https://ostro.example.com".parse().unwrap());
        for cookie in cookies {
            headers.append(COOKIE, cookie.parse().unwrap());
        }
        headers
    }

    /// The pair at the start of a `Set-Cookie`.
    fn pair(set: &str) -> &str {
        set.split(';').next().unwrap()
    }

    /// A cookie of this payload, signed as a session is.
    fn signed(of: &Browsers, payload: &Json) -> String {
        format!("{COOKIE_NAME}={}", of.key.seal("", payload).unwrap())
    }

    #[test]
    fn a_session_is_read_back_by_its_key_until_it_ends() {
        let here = browsers();
        let set = here.start(alice(), NOW).unwrap();
        assert!(set.ends_with("; Path=/; Max-Age=3600; HttpOnly; SameSite=Lax; Secure"), "{set}");
        let read = |at| here.session(&sent(&["a=b", &format!("c=d; {}; e=f", pair(&set))]), at);
        assert_eq!(read(NOW).unwrap().unwrap().who, alice());
        assert_eq!(read(NOW + 3599).unwrap().unwrap().exp, NOW + 3600);
        assert!(read(NOW + 3600).unwrap_err().message().contains("has ended"));
        assert_eq!(here.session(&sent(&["a=b"]), NOW).unwrap(), None);
        assert_eq!(here.session(&HeaderMap::new(), NOW).unwrap(), None);

        // As the form is written down: the payload, and the HMAC-SHA256 of it.
        let (payload, mac) = pair(&set).split_once('=').unwrap().1.split_once('.').unwrap();
        let payload = BASE64.decode(payload).unwrap();
        let stated: Json = serde_json::from_slice(&payload).unwrap();
        let expected =
            json!({"v": 1, "name": "alice", "groups": ["data-eng"], "proven": "oidc", "iat": NOW, "exp": NOW + 3600});
        assert_eq!(stated, expected);
        let expected = <Hmac<Sha256>>::new_from_slice(&[7; 32]).unwrap().chain_update(&payload).finalize().into_bytes();
        assert_eq!(BASE64.decode(mac).unwrap(), expected.to_vec());
    }

    /// A browser takes one that begins with `__Host-` from this host alone, and only if it is encrypted. Any other could
    /// be another's, with a session of their own in it. Without encryption nothing helps.
    #[test]
    fn a_cookie_is_named_by_whether_the_console_is_encrypted_and_no_other_name_counts() {
        let here = browsers();
        let plain = Browsers { secure: false, url: "http://ostro.example.com".into(), ..browsers() };
        for (at, other, name, end) in [
            (&here, &plain, "__Host-ostro_session=", "; Path=/; Max-Age=3600; HttpOnly; SameSite=Lax; Secure"),
            (&plain, &here, "ostro_session=", "; Path=/; Max-Age=3600; HttpOnly; SameSite=Lax"),
        ] {
            let (set, others) = (at.start(alice(), NOW).unwrap(), other.start(alice(), NOW).unwrap());
            assert!(set.starts_with(name) && set.ends_with(end), "{set}");
            let read = |cookies: &[&str]| {
                let mut headers = sent(cookies);
                headers.insert(ORIGIN, at.url.parse().unwrap());
                at.session(&headers, NOW).unwrap()
            };
            assert!(read(&[pair(&set)]).is_some());
            assert!(read(&[pair(&others)]).is_none(), "{others}");
            assert!(read(&[pair(&others), pair(&set)]).is_some());
        }
    }

    #[test]
    fn a_cookie_that_this_key_did_not_sign_is_no_session() {
        let here = browsers();
        let good = here.start(alice(), NOW).unwrap();
        let good = pair(&good);
        let (payload, mac) = good.split_once('=').unwrap().1.split_once('.').unwrap();
        let refused = |cookies: &[&str]| {
            let refused = here.session(&sent(cookies), NOW).unwrap_err();
            assert_eq!(refused.code(), tonic::Code::Unauthenticated);
            assert!(!refused.message().contains("alice") && !refused.message().contains(mac), "{refused}");
        };
        let root = json!({"v": 1, "name": "root", "groups": [], "proven": "oidc", "iat": NOW, "exp": NOW + 9});
        let other = Browsers { key: Key::new(&[8; 32]).unwrap(), ..browsers() };
        let changed = BASE64.encode(root.to_string());
        let mut bits = BASE64.decode(mac).unwrap();
        bits[31] ^= 1;
        for wrong in [
            String::new(),
            ".".into(),
            payload.into(),
            format!("{payload}."),
            format!(".{mac}"),
            format!("{changed}.{mac}"),
            format!("{payload}.{}", BASE64.encode(&bits)),
            format!("{payload}.{}", BASE64.encode(&bits[..16])),
            format!("{payload}.{mac}.{mac}"),
            format!("{payload}.{mac}="),
            signed(&other, &root).split_once('=').unwrap().1.into(),
        ] {
            refused(&[&format!("{COOKIE_NAME}={wrong}")]);
        }
        // Whoever can set a cookie for a name above this one could slip a second one in.
        refused(&[good, good]);
        refused(&[&format!("{good}; {good}")]);
    }

    #[test]
    fn a_session_of_another_layout_or_kind_does_not_count() {
        let here = browsers();
        let good = json!({"v": 1, "name": "alice", "groups": [], "proven": "oidc", "iat": NOW, "exp": NOW + 9});
        let with = |name: &str, value: Json| {
            let mut payload = good.clone();
            payload[name] = value;
            here.session(&sent(&[&signed(&here, &payload)]), NOW)
        };
        with("more", 1.into()).unwrap().unwrap();
        for (name, value) in [
            ("v", json!(0)),
            ("v", json!(2)),
            ("v", json!(null)),
            ("proven", json!("webhook")),
            ("proven", json!("anonymous")),
            ("proven", json!("token")),
            ("name", json!(null)),
            ("groups", json!("data-eng")),
            ("exp", json!(null)),
        ] {
            assert!(with(name, value.clone()).is_err(), "{name}: {value}");
        }
        // The other cookie is signed with the same key, and says what whoever asks for it chose.
        let begun =
            Begun { state: "s".into(), verifier: "v".into(), nonce: "n".into(), next: "/".into(), exp: NOW + 9 };
        let value = here.key.seal(BEGUN, &begun).unwrap();
        assert_eq!(here.key.open::<Begun>(BEGUN, &value), Some(begun));
        assert!(here.key.open::<Json>("", &value).is_none());
        assert!(here.key.open::<Json>(BEGUN, &here.key.seal("", &good).unwrap()).is_none());
    }

    /// A page of the same name over plain HTTP is one that whoever is on the way can write.
    #[test]
    fn a_session_counts_only_from_a_page_of_the_consoles_own_address() {
        let here = browsers();
        let set = here.start(alice(), NOW).unwrap();
        for origin in [None, Some("http://ostro.example.com"), Some("null"), Some("https://ostro.example.com:8443")] {
            let mut headers = sent(&[pair(&set)]);
            headers.remove(ORIGIN);
            if let Some(origin) = origin {
                headers.insert(ORIGIN, origin.parse().unwrap());
            }
            assert!(here.session(&headers, NOW).is_err(), "{origin:?}");
        }
    }

    #[test]
    fn a_cookie_that_a_browser_would_drop_is_not_made() {
        let here = browsers();
        let of = |groups: usize| {
            let groups = (0..groups).map(|number| format!("group-{number:04}")).collect();
            here.start(Who::Oidc { name: "alice".into(), groups }, NOW)
        };
        assert!(of(200).unwrap().len() <= LONGEST_COOKIE);
        assert!(of(400).is_none());
    }

    #[test]
    fn what_comes_after_a_sign_in_is_a_path_of_this_console() {
        for good in ["/", "/flows", "/runs/7?task=a&x=%C3%AB#log", "/a/../b"] {
            assert_eq!(next_path(good), good);
        }
        let long = format!("/{}", "x".repeat(LONGEST_NEXT));
        for wrong in [
            "",
            "flows",
            "//evil.example",
            "///evil.example",
            "/a//b",
            "/\\evil.example",
            "\\\\evil.example",
            "/\t/evil.example",
            "/\n/evil.example",
            "/a\r\nset-cookie: a=b",
            "/\0",
            "/\u{7f}",
            "/\u{eb}",
            "/a b",
            "/a\"", // each would be two bytes of the cookie, which has a limit
            " /a",
            "https://evil.example",
            "https:/evil.example",
            "javascript:alert(1)",
            &long,
        ] {
            assert_eq!(next_path(wrong), "/", "{wrong:?}");
        }
    }

    /// The example of RFC 7636, appendix B.
    #[test]
    fn a_challenge_is_the_sha_256_of_its_verifier() {
        let verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
        assert_eq!(challenge(verifier), "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM");
    }

    /// These settings in place of the ones that work, or none in place of `UNSET`.
    async fn settings(key: &str, changed: &[(&str, &str)]) -> Result<Browsers, String> {
        let get = |name: &str| {
            let usual = match name {
                "OSTRO_SESSION_KEY_FILE" => Some(key),
                "OSTRO_CONSOLE_URL" => Some("https://ostro.example.com"),
                _ => None,
            };
            let changed = changed.iter().find(|(known, _)| *known == name).map(|(_, value)| *value);
            changed.or(usual).filter(|value| *value != "UNSET").map(str::to_owned)
        };
        let hosts = ["ostro.example.com", "localhost:7480", "127.0.0.1:7480", "[::1]:7480"].map(str::to_owned);
        Browsers::from(get, &hosts).await.map_err(|error| format!("{error:#}"))
    }

    #[tokio::test]
    async fn a_key_is_a_file_of_32_bytes_at_least_and_nothing_of_it_is_repeated() {
        let good = Secret::new("good", &[0xff; 32]);
        let good = good.path();
        let made = settings(good, &[]).await.unwrap();
        assert_eq!((&*made.url, made.secure, made.lasts), ("https://ostro.example.com", true, 8 * 3600));
        let short = Secret::new("short", b"SECRET-SECRET-SECRET-SECRET-SEC");
        for (file, why) in [
            (short.path(), "32 bytes"),
            ("/nowhere/SECRET", "No such file"),
            ("", "No such file"),
            ("/dev/urandom", "not a regular file"),
            ("/", "not a regular file"),
        ] {
            let said = settings(file, &[]).await.err().unwrap();
            assert!(said.contains("OSTRO_SESSION_KEY_FILE") && said.contains(why), "{file}: {said}");
            assert!(!said.contains("SECRET"), "{said}");
        }
    }

    #[tokio::test]
    async fn the_consoles_address_is_encrypted_or_this_machines_and_one_that_it_answers_to() {
        let key = Secret::new("address", &[1; 64]);
        let of = async |changed: &[(&str, &str)]| settings(key.path(), changed).await;
        for (url, taken, secure) in [
            ("https://ostro.example.com/", "https://ostro.example.com", true),
            ("https://Ostro.Example.com", "https://ostro.example.com", true),
            // As a browser writes it, and compares it.
            ("https://ostro.example.com:443", "https://ostro.example.com", true),
            ("http://localhost:7480", "http://localhost:7480", false),
            ("http://127.0.0.1:7480", "http://127.0.0.1:7480", false),
            ("http://[::1]:7480/", "http://[::1]:7480", false),
        ] {
            let made = of(&[("OSTRO_CONSOLE_URL", url)]).await.unwrap();
            assert_eq!((&*made.url, made.secure), (taken, secure), "{url}");
        }
        let plain = ("OSTRO_CONSOLE_URL", "http://ostro.example.com");
        assert!(!of(&[plain, ("OSTRO_CONSOLE_INSECURE_HTTP", "yes")]).await.unwrap().secure);
        for changed in [&[plain][..], &[plain, ("OSTRO_CONSOLE_INSECURE_HTTP", "true")]] {
            assert!(of(changed).await.err().unwrap().contains("OSTRO_CONSOLE_INSECURE_HTTP"));
        }
        for wrong in [
            "UNSET",
            "",
            "ostro.example.com",
            "ftp://ostro.example.com",
            "https://ostro.example.com/console",
            "https://ostro.example.com?a=b",
            "https://ostro.example.com#a",
            "https://me@ostro.example.com",
        ] {
            let said = of(&[("OSTRO_CONSOLE_URL", wrong)]).await.err().unwrap();
            assert!(said.contains("OSTRO_CONSOLE_URL"), "{wrong}: {said}");
        }
        // Each request to it would be refused.
        let said = of(&[("OSTRO_CONSOLE_URL", "https://other.example.com")]).await.err().unwrap();
        assert!(said.contains("OSTRO_CONSOLE_HOSTS"), "{said}");
    }

    #[tokio::test]
    async fn a_session_lasts_an_hour_at_least_and_a_week_at_most() {
        let key = Secret::new("hours", &[1; 32]);
        let of = async |hours| settings(key.path(), &[("OSTRO_SESSION_HOURS", hours)]).await;
        for (hours, lasts) in [("1", 3600), ("168", 168 * 3600)] {
            assert_eq!(of(hours).await.unwrap().lasts, lasts);
        }
        for wrong in ["", "0", "169", "-1", "8h", "1.5"] {
            assert!(of(wrong).await.err().unwrap().contains("OSTRO_SESSION_HOURS"), "{wrong}");
        }
    }
}
