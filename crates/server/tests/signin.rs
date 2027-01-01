//! A person signs in at the console in a browser, asked of real servers: through a provider that the test makes, and by
//! a token of the file.
#![allow(clippy::unwrap_used, clippy::panic)]

mod cluster;

use std::collections::HashMap;
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use base64::prelude::BASE64_URL_SAFE_NO_PAD as BASE64;
use hmac::{Hmac, KeyInit as _, Mac as _};
use ostro_core::fact::Fact;
use ostro_http::{Answer, Client};
use ostro_proto::console::{CancelRequest, TriggerRequest, WayIn, WhoAmIReply, WhoAmIRequest};
use ostro_proto::v2 as proto;
use serde_json::{Value as Json, json};
use sha2::Sha256;
use tokio::time::{Duration, Instant, sleep};
use tonic::{Code, Request, Status};

use crate::cluster::{
    Cluster, PERSON, Provider, SERVER_NAME, Service, Signer, Tokens, admin_url, app, browser, client, done, flow, from,
    not_started, random, refused, seconds,
};

/// A file with a key for the cookies, or with another secret, which nobody else may read. Removed when dropped.
struct Key(PathBuf);

impl Key {
    fn new(name: &str) -> Self {
        Self::of(name, random().as_bytes())
    }

    fn of(name: &str, secret: &[u8]) -> Self {
        let file = Self(std::env::temp_dir().join(format!("ostro_session_key_{name}_{}", std::process::id())));
        let mut open = std::fs::OpenOptions::new();
        open.write(true).create(true).truncate(true).mode(0o600).open(&file.0).unwrap().write_all(secret).unwrap();
        file
    }

    fn path(&self) -> &str {
        self.0.to_str().unwrap()
    }

    /// A cookie that a server with this key would have made, of this payload. `of` is signed in front of it.
    fn sign(&self, of: &str, payload: &Json) -> String {
        let (payload, key) = (payload.to_string(), std::fs::read(&self.0).unwrap());
        let mac = <Hmac<Sha256>>::new_from_slice(&key).unwrap().chain_update(of).chain_update(&payload).finalize();
        format!("{}.{}", BASE64.encode(payload), BASE64.encode(mac.into_bytes()))
    }
}

impl Drop for Key {
    fn drop(&mut self) {
        drop(std::fs::remove_file(&self.0));
    }
}

/// A browser at one console: it keeps the cookies, and follows no redirect.
#[derive(Clone)]
struct Person {
    /// Where its requests go.
    console: String,
    /// What it has in its address bar: another scheme if something in front of the console encrypts.
    origin: String,
    http: Client,
    /// The value and the path of each.
    cookies: HashMap<String, (String, String)>,
}

fn header<'a>(answer: &'a Answer, name: &str) -> &'a str {
    answer.headers.get(name).map_or("", |value| value.to_str().unwrap())
}

fn text(answer: &Answer) -> String {
    String::from_utf8(answer.body.clone()).unwrap()
}

impl Person {
    fn at(console: &str) -> Self {
        Self {
            console: console.into(),
            origin: console.into(),
            http: Client::new(None).unwrap(),
            cookies: HashMap::new(),
        }
    }

    /// At a console that is reached over `https`, by what would stand in front of it.
    fn encrypted(console: &str) -> Self {
        Self { origin: console.replace("http://", "https://"), ..Self::at(console) }
    }

    /// The name of a cookie at this console, without what only an encrypted one may have.
    fn named(&self, name: &str) -> String {
        if self.origin.starts_with("https://") { format!("__Host-{name}") } else { name.into() }
    }

    /// The value of the cookie of this name.
    fn has(&self, name: &str) -> &str {
        &self.cookies[&self.named(name)].0
    }

    /// Has this cookie in place of its own.
    fn takes(&mut self, name: &str, value: &str) {
        self.cookies.insert(name.into(), (value.into(), "/".into()));
    }

    /// What this browser sends with a request for `path`.
    fn sends(&self, path: &str) -> String {
        let of = self.cookies.iter().filter(|(_, (_, under))| path.starts_with(under));
        of.map(|(name, (value, _))| format!("{name}={value}")).collect::<Vec<_>>().join("; ")
    }

    fn keep(&mut self, answer: &Answer) {
        for set in answer.headers.get_all("set-cookie") {
            let set = set.to_str().unwrap();
            let (name, value) = set.split(';').next().unwrap().split_once('=').unwrap();
            let attribute = |name: &str| set.split("; ").find_map(|one| one.strip_prefix(name)?.strip_prefix('='));
            assert!(set.contains("; HttpOnly") && set.contains("; SameSite=Lax") && !set.contains("Domain"), "{set}");
            // By the prefix a browser takes a cookie from this host alone, for all of it and only if it is encrypted.
            let encrypted = self.origin.starts_with("https://");
            let prefixed = (name.starts_with("__Host-"), set.ends_with("; Secure"));
            assert_eq!((prefixed, attribute("Path")), ((encrypted, encrypted), Some("/")), "{set}");
            if attribute("Max-Age") == Some("0") {
                self.cookies.remove(name);
            } else {
                self.cookies.insert(name.into(), (value.into(), attribute("Path").unwrap().into()));
            }
        }
    }

    async fn get(&mut self, path: &str) -> Answer {
        let cookie = self.sends(path);
        let answer = self.http.get(&format!("{}{path}", self.console), &[("cookie", &cookie)]).await.unwrap();
        self.keep(&answer);
        answer
    }

    async fn post(&mut self, path: &str, origin: Option<&str>, body: &Json) -> Answer {
        let cookie = self.sends(path);
        let mut headers = vec![("cookie", &*cookie)];
        headers.extend(origin.map(|origin| ("origin", origin)));
        let answer = self.http.post_json(&format!("{}{path}", self.console), &headers, body).await.unwrap();
        self.keep(&answer);
        answer
    }

    async fn sends_token(&mut self, token: &str) -> Answer {
        let origin = self.origin.clone();
        self.post("/auth/token", Some(&origin), &json!({"token": token})).await
    }

    /// As far as the provider's answer: the path of the callback that the browser is sent to.
    async fn goes_to_the_provider(&mut self, next: &str) -> String {
        let answer = self.get(&format!("/auth/login?next={next}")).await;
        assert_eq!(answer.status, 302, "{}", text(&answer));
        let at_provider = self.http.get(header(&answer, "location"), &[]).await.unwrap();
        assert_eq!(at_provider.status, 302);
        header(&at_provider, "location").strip_prefix(&self.origin).unwrap().to_owned()
    }

    /// The whole way. Where the browser ends.
    async fn signs_in(&mut self, next: &str) -> String {
        let callback = self.goes_to_the_provider(next).await;
        let answer = self.get(&callback).await;
        assert_eq!(answer.status, 302, "{}", text(&answer));
        header(&answer, "location").to_owned()
    }

    /// A call with the cookies of this browser and nothing else that says who calls.
    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.metadata_mut().insert("cookie", self.sends("/").parse().unwrap());
        request.metadata_mut().insert("origin", self.origin.parse().unwrap());
        request
    }

    async fn who(&self) -> WhoAmIReply {
        browser(&self.console, false).who_am_i(self.request(WhoAmIRequest {})).await.unwrap().into_inner()
    }

    async fn triggers(&self, key: &str) -> Result<i64, Status> {
        let request = TriggerRequest { flow: "f".into(), key: key.into(), ..Default::default() };
        browser(&self.console, false).trigger(self.request(request)).await.map(|reply| reply.into_inner().run)
    }
}

fn logs(cluster: &Cluster) -> String {
    (0..3).map(|server| format!("server {server}:\n{}", cluster.log(server))).collect()
}

/// Waits until each console answers.
async fn up(cluster: &Cluster) {
    let deadline = Instant::now() + Duration::from_secs(60);
    for console in cluster.consoles() {
        while let Err(early) = browser(&console, false).who_am_i(WhoAmIRequest {}).await {
            assert!(Instant::now() < deadline, "{console}: {early}: {}", logs(cluster));
            sleep(Duration::from_millis(50)).await;
        }
    }
}

/// Waits until each server has the provider's keys, of which one signed this token.
async fn keyed(cluster: &Cluster, token: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    for address in cluster.addresses() {
        while let Err(early) = client(&address).leader(from(token, proto::LeaderRequest {})).await {
            let connects = [Code::Unavailable, Code::Unknown].contains(&early.code());
            if !connects && !early.message().contains("keys are not available") {
                break;
            }
            assert!(Instant::now() < deadline, "{address}: {early}: {}", logs(cluster));
            sleep(Duration::from_millis(50)).await;
        }
    }
}

/// Publishes the flow `f`, and waits until each server takes calls at both ports and passes changes on: one can be up
/// well after the one that leads. Who leads.
async fn ready(cluster: &Cluster, tokens: &Tokens) -> usize {
    let file = cluster.directory.join("f.json");
    std::fs::write(&file, flow("f", &[("a", &[])], None)).unwrap();
    done(cluster, tokens.of("publisher"), &["put-flow", file.to_str().unwrap()]).await;
    cluster.up(tokens.of("publisher")).await;
    let deadline = Instant::now() + Duration::from_secs(60);
    for console in cluster.consoles() {
        // It names no flow, so nothing comes of it.
        let nothing = || from(tokens.of("publisher"), TriggerRequest::default());
        while let Err(early) = browser(&console, false).trigger(nothing()).await {
            // `Unknown` is a connection that nobody takes yet.
            if ![Code::Unavailable, Code::Unknown].contains(&early.code()) {
                break;
            }
            assert!(Instant::now() < deadline, "{console}: {early}: {}", logs(cluster));
            sleep(Duration::from_millis(50)).await;
        }
    }
    cluster.lease().await.unwrap().0
}

fn way(way: &str, path: &str) -> WayIn {
    WayIn { way: way.into(), path: path.into() }
}

async fn runs(cluster: &Cluster) -> Vec<String> {
    let created = |(_, fact)| match fact {
        Fact::RunCreated { key, .. } => Some(key),
        _ => None,
    };
    cluster.journal().await.into_iter().filter_map(created).collect()
}

/// The settings with which people of this provider sign in at each server's own console.
fn through<'a>(provider: &'a Provider, key: &'a Key, secret: &'a str, app: &'a str) -> Vec<(&'a str, &'a str)> {
    vec![
        ("OSTRO_AUTH", "oidc"),
        ("OSTRO_OIDC_ISSUER", &provider.issuer),
        ("OSTRO_OIDC_CLIENTS", "mobile"),
        ("OSTRO_OIDC_INSECURE_HTTP", "yes"),
        ("OSTRO_OIDC_CLIENT_ID", "console"),
        ("OSTRO_OIDC_CLIENT_SECRET_FILE", secret),
        ("OSTRO_SESSION_KEY_FILE", key.path()),
        ("OSTRO_CONSOLE_URL", "http://{console}"),
        ("OSTRO_CONSOLE_DIR", app),
        ("RUST_LOG", "info,ostro_server::identity=debug"),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn a_person_signs_in_through_the_provider_and_changes_things_in_their_own_name() {
    if admin_url().is_none() {
        return;
    }
    let (app, key, tokens) = (app("person"), Key::new("person"), Tokens::new("person"));
    let keys = Arc::new(Mutex::new(vec![Signer::new("k")]));
    let provider = Provider::start(&keys).await;
    let secret = Key::of("person_secret", format!("{}\n", cluster::CLIENT.1).as_bytes());
    let mut env = through(&provider, &key, secret.path(), app.to_str().unwrap());
    env.push(("OSTRO_ADMINS", "group:data-eng,user:oidc:alice"));
    let Some(cluster) = tokens.cluster("person", &env).await else { return };
    let leader = ready(&cluster, &tokens).await;
    let token = keys.lock().unwrap()[0].token(&provider.issuer, 300, &[]);
    keyed(&cluster, &token).await;
    let consoles = cluster.consoles();

    let mut person = Person::at(&consoles[leader]);
    let nobody = person.who().await;
    assert!(nobody.name.is_empty() && nobody.proven.is_empty() && nobody.permissions.is_empty(), "{nobody:?}");
    assert!(nobody.asked && nobody.expires_ms.is_none() && nobody.decided_by == "roles", "{nobody:?}");
    assert_eq!(nobody.ways, [way("provider", "/auth/login"), way("token", "/auth/token")]);
    refused(person.triggers("nobody's").await, Code::Unauthenticated);

    let before = seconds();
    assert_eq!(person.signs_in("/flows/f%3Ftab%3Druns").await, "/flows/f?tab=runs");
    assert_eq!(person.cookies.keys().collect::<Vec<_>>(), ["ostro_session"]);
    let who = person.who().await;
    assert_eq!((&*who.name, &who.groups[..], &*who.proven), (PERSON, &["data-eng".to_owned()][..], "oidc"));
    assert_eq!((&who.roles[..], who.permissions.len(), who.asked), (&["admin".to_owned()][..], 6, true));
    let lasts = u64::try_from(who.expires_ms.unwrap()).unwrap() / 1000 - before;
    assert!((8 * 3600..8 * 3600 + 60).contains(&lasts), "{lasts}");
    person.triggers("at the leader").await.unwrap();

    // The cookie of one server is good at another, which passes the change on in the person's name.
    let standby = (leader + 1) % 3;
    let there = Person { cookies: person.cookies.clone(), ..Person::at(&consoles[standby]) };
    assert_eq!(there.who().await.name, PERSON);
    there.triggers("at a standby").await.unwrap();
    let log = cluster.log(leader);
    let person_name = format!("{PERSON:?}");
    let told =
        |line: &&str| line.contains("on behalf of") && line.contains("Control/Trigger") && line.contains(&person_name);
    let told = log.lines().find(told).unwrap_or_else(|| panic!("the leader was not told: {log}"));
    for what in [&*format!("{PERSON:?}"), &format!("{SERVER_NAME:?}"), r#"["data-eng"]"#, "oidc"] {
        assert!(told.contains(what), "without {what}: {told}");
    }

    // And the whole way at a standby, by somebody who has a right by name alone.
    *provider.claims.lock().unwrap() = json!({"preferred_username": "Alice", "groups": null, "azp": null});
    let mut alice = Person::at(&consoles[standby]);
    assert_eq!(alice.signs_in("").await, "/");
    let who = alice.who().await;
    assert_eq!((&*who.name, who.groups.len(), &who.roles[..]), ("alice", 0, &["admin".to_owned()][..]));
    alice.triggers("by name").await.unwrap();
    assert_eq!(runs(&cluster).await, ["at the leader", "at a standby", "by name"]);

    // The console's own ID token is not for whoever presents one.
    let id_token = provider.gave.lock().unwrap().iter().find(|gave| gave.contains('.')).unwrap().clone();
    let request = from(&id_token, proto::LeaderRequest {});
    let status = refused(client(&cluster.addresses()[leader]).leader(request).await, Code::Unauthenticated);
    assert!(status.message().contains("OSTRO_OIDC_CLIENTS"), "{status}");

    // Not even what this key signed puts somebody in a group of the system's, as an older server may have done.
    for (group, good) in [("ops", true), ("system:servers", false)] {
        let session = json!({
            "v": 1, "proven": "oidc", "name": "eve", "groups": [group], "iat": 0, "exp": seconds() + 99,
        });
        let mut forged = Person::at(&person.console);
        forged.takes("ostro_session", &key.sign("", &session));
        assert_eq!(forged.who().await.name, if good { "eve" } else { "" });
    }

    // Nor for the form, which says where its owner signs in.
    let answer = Person::at(&person.console).sends_token(&id_token).await;
    assert!(answer.status == 401 && text(&answer).contains("sign in at /auth/login"), "{}", text(&answer));

    // Signing out takes the cookie away.
    let origin = person.console.clone();
    let session = person.cookies["ostro_session"].0.clone();
    assert_eq!(person.post("/auth/logout", None, &json!({})).await.status, 403);
    let out = person.post("/auth/logout", Some(&origin), &json!({})).await;
    assert_eq!((out.status, person.cookies.len()), (204, 0));
    assert!(person.who().await.name.is_empty());

    let log = logs(&cluster);
    tokens.unsaid(&cluster);
    let key = std::fs::read_to_string(&key.0).unwrap();
    let mut secrets = provider.gave.lock().unwrap().clone();
    secrets.extend([session, alice.cookies["ostro_session"].0.clone(), key, cluster::CLIENT.1.into()]);
    for secret in secrets {
        assert!(!log.contains(&secret), "{log}");
    }
    std::fs::remove_dir_all(&app).unwrap();
}

/// The answer is a page that says why and leads back to the start, and nobody is signed in.
fn not_signed_in(person: &Person, answer: &Answer, why: &str) {
    let page = text(answer);
    assert!((400..600).contains(&answer.status), "{}: {page}", answer.status);
    assert!(page.contains(why), "without {why:?}: {page}");
    assert!(page.contains(r#"href="/auth/login""#) && !page.contains("<script") && !page.contains("SECRET"), "{page}");
    assert!(header(answer, "content-type").starts_with("text/html"), "{answer:?}");
    assert_eq!(header(answer, "cache-control"), "no-store");
    assert!(header(answer, "content-security-policy").contains("default-src 'self'"));
    let set: Vec<_> = answer.headers.get_all("set-cookie").iter().map(|set| set.to_str().unwrap()).collect();
    assert!(
        set.len() == 1 && set[0].starts_with(&format!("{}=; Path=/; Max-Age=0;", person.named("ostro_signin"))),
        "{set:?}"
    );
    assert!(person.cookies.is_empty(), "{:?}", person.cookies);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sign_in_that_is_not_as_it_began_or_not_as_the_provider_signs_lets_nobody_in() {
    if admin_url().is_none() {
        return;
    }
    let (app, key, tokens) = (app("refusals"), Key::new("refusals"), Tokens::new("refusals"));
    let keys = Arc::new(Mutex::new(vec![Signer::new("k")]));
    let provider = Provider::start(&keys).await;
    let secret = Key::of("refusals_secret", cluster::CLIENT.1.as_bytes());
    let env = through(&provider, &key, secret.path(), app.to_str().unwrap());
    let Some(cluster) = tokens.cluster("refusals", &env).await else { return };
    up(&cluster).await;
    let token = keys.lock().unwrap()[0].token(&provider.issuer, 300, &[]);
    keyed(&cluster, &token).await;
    let console = &cluster.consoles()[0];
    let begin = async || {
        let mut person = Person::at(console);
        let callback = person.goes_to_the_provider("/").await;
        (person, callback)
    };
    const ELSEWHERE: &str = "did not begin in this browser";

    // With the state of another sign-in, or none. The code is good.
    let (mut person, callback) = begin().await;
    let (_, others) = begin().await;
    let state = |callback: &str| callback.split_once("&state=").unwrap().1.to_owned();
    let (mine, others) = (state(&callback), state(&others));
    for wrong in [&*others, "", &mine[1..]] {
        let mut person = person.clone();
        let answer = person.get(&callback.replace(&mine, wrong)).await;
        not_signed_in(&person, &answer, ELSEWHERE);
    }
    // Once more after it was done: the browser no longer has what the sign-in began with.
    assert_eq!(person.get(&callback).await.status, 302);
    person.cookies.remove("ostro_session").unwrap();
    let again = person.get(&callback).await;
    not_signed_in(&person, &again, ELSEWHERE);
    // One that has it still has a code that the provider has taken back.
    let (mut person, callback) = begin().await;
    let mut kept = person.clone();
    person.get(&callback).await;
    let again = kept.get(&callback).await;
    not_signed_in(&kept, &again, "invalid_grant");

    // Ten minutes are over.
    let (mut person, callback) = begin().await;
    let value = person.has("ostro_signin").split('.').next().unwrap().to_owned();
    let mut begun: Json = serde_json::from_slice(&BASE64.decode(value).unwrap()).unwrap();
    assert!((seconds() + 500..=seconds() + 600).contains(&begun["exp"].as_u64().unwrap()), "{begun}");
    begun["exp"] = (seconds() - 1).into();
    person.takes("ostro_signin", &key.sign("ostro_signin", &begun));
    let late = person.get(&callback).await;
    not_signed_in(&person, &late, "more than 10 minutes");

    for (error, why) in [("access_denied", "access_denied"), ("SECRET", "an error")] {
        let (mut person, callback) = begin().await;
        let path = format!("/auth/callback?error={error}&error_description=SECRET&state={}", state(&callback));
        let answer = person.get(&path).await;
        not_signed_in(&person, &answer, why);
    }
    let (mut person, callback) = begin().await;
    let answer = person.get(&format!("/auth/callback?state={}", state(&callback))).await;
    not_signed_in(&person, &answer, "no code");
    let (mut person, callback) = begin().await;
    let answer = person.get(&format!("/auth/callback?code=SECRET&state={}", state(&callback))).await;
    not_signed_in(&person, &answer, "invalid_grant");

    // What the ID token says.
    let many: Vec<_> = (0..250).map(|number| format!("SECRET-{number:020}")).collect();
    for (claims, why) in [
        (json!({"nonce": "SECRET"}), "`nonce`"),
        (json!({"nonce": null}), "`nonce`"),
        (json!({"aud": "SECRET"}), "`aud`"),
        (json!({"aud": ["SECRET", "mobile"]}), "`aud`"),
        (json!({"aud": null}), "`aud`"),
        (json!({"azp": "SECRET"}), "`azp`"),
        (json!({"azp": "mobile"}), "`azp`"),
        (json!({"iss": "https://SECRET.example.com"}), "issuer"),
        (json!({"exp": seconds() - 61}), "expired"),
        (json!({"preferred_username": null}), "OSTRO_OIDC_NAME_CLAIMS"),
        (json!({"preferred_username": "SECRET\n"}), "not taken"),
        (json!({"groups": many}), "too many groups"),
    ] {
        *provider.claims.lock().unwrap() = claims.clone();
        let (mut person, callback) = begin().await;
        let answer = person.get(&callback).await;
        not_signed_in(&person, &answer, why);
    }
    // Another's signature under the name of the provider's key.
    let real = std::mem::replace(&mut *keys.lock().unwrap(), vec![Signer::new("k")]);
    *provider.claims.lock().unwrap() = json!({});
    let (mut person, callback) = begin().await;
    let answer = person.get(&callback).await;
    not_signed_in(&person, &answer, "signature");
    *keys.lock().unwrap() = real;
    Person::at(console).signs_in("/").await;

    for elsewhere in ["//evil.example", "https://evil.example", "/%5Cevil.example", "/%0a/evil.example", "%2F%2Fa"] {
        assert_eq!(Person::at(console).signs_in(elsewhere).await, "/", "{elsewhere}");
    }

    // Without the provider nobody signs in, and the page says so.
    drop(provider.service);
    let (mut person, mut fresh) = (person, Person::at(console));
    let begun = fresh.get("/auth/login").await; // where the provider is stays known
    assert_eq!(begun.status, 302);
    let state = header(&begun, "location").split("&state=").nth(1).unwrap().split('&').next().unwrap();
    person.cookies = fresh.cookies.clone();
    let answer = person.get(&format!("/auth/callback?code=x&state={state}")).await;
    not_signed_in(&person, &answer, "did not answer");

    let log = cluster.log(0);
    let warned = log.lines().filter(|line| line.contains("WARN") && line.contains("a sign-in at the console failed"));
    assert!(warned.clone().count() > 20 && warned.clone().any(|line| line.contains("access_denied")), "{log}");
    assert!(!log.contains("SECRET") && provider.gave.lock().unwrap().iter().all(|gave| !log.contains(gave)), "{log}");
    std::fs::remove_dir_all(&app).unwrap();
}

/// A page at a neighbouring name, or over plain HTTP at this one, can set a cookie for the console's host. It cannot set
/// one that begins with `__Host-`, so no other counts where the console is encrypted.
#[tokio::test(flavor = "multi_thread")]
async fn over_https_a_cookie_that_somebody_else_could_have_set_signs_nobody_in() {
    if admin_url().is_none() {
        return;
    }
    let (app, key, tokens) = (app("https"), Key::new("https"), Tokens::new("https"));
    let keys = Arc::new(Mutex::new(vec![Signer::new("k")]));
    let provider = Provider::start(&keys).await;
    let secret = Key::of("https_secret", cluster::CLIENT.1.as_bytes());
    let mut env = through(&provider, &key, secret.path(), app.to_str().unwrap());
    env.push(("OSTRO_CONSOLE_URL", "https://{console}"));
    let Some(cluster) = tokens.cluster("https", &env).await else { return };
    let leader = ready(&cluster, &tokens).await;
    let token = keys.lock().unwrap()[0].token(&provider.issuer, 300, &[]);
    keyed(&cluster, &token).await;
    let console = cluster.consoles()[leader].clone();

    // Somebody with an account of their own signs in, and keeps a second sign-in that is not at its end.
    *provider.claims.lock().unwrap() = json!({"preferred_username": "mallory"});
    let mut mallory = Person::encrypted(&console);
    mallory.signs_in("/").await;
    assert_eq!(mallory.who().await.name, "mallory");
    let callback = mallory.goes_to_the_provider("/").await;
    let (session, begun) = (mallory.has("ostro_session").to_owned(), mallory.has("ostro_signin").to_owned());

    *provider.claims.lock().unwrap() = json!({});
    let mut person = Person::encrypted(&console);
    person.goes_to_the_provider("/").await;
    assert_eq!(person.cookies.keys().collect::<Vec<_>>(), ["__Host-ostro_signin"]);
    assert_eq!(person.signs_in("/flows").await, "/flows");
    assert_eq!(person.cookies.keys().collect::<Vec<_>>(), ["__Host-ostro_session"]);
    assert_eq!(person.who().await.name, PERSON);
    person.triggers("encrypted").await.unwrap();

    // Put into the browser of somebody who is signed in, and of one who is not.
    for mut planted in [person.clone(), Person::encrypted(&console)] {
        let before = planted.who().await.name;
        planted.takes("ostro_signin", &begun);
        planted.takes("ostro_session", &session);
        let answer = planted.get(&callback).await;
        assert!(answer.status == 403 && text(&answer).contains("did not begin in this browser"), "{}", text(&answer));
        assert_eq!(planted.who().await.name, before);
    }
    // It was good where it began.
    assert_eq!(mallory.get(&callback).await.status, 302);

    let origin = person.origin.clone();
    for origin in [&console, "https://evil.example"] {
        assert_eq!(person.post("/auth/logout", Some(origin), &json!({})).await.status, 403, "{origin}");
    }
    assert_eq!(person.post("/auth/logout", Some(&origin), &json!({})).await.status, 204);
    assert!(person.cookies.is_empty() && person.who().await.name.is_empty());
    assert_eq!(person.sends_token(tokens.of(PERSON)).await.status, 204);
    assert_eq!(person.who().await.proven, "token");
    std::fs::remove_dir_all(&app).unwrap();
}

/// A change with these headers in place of the ones that a browser sends. The status over HTTP, and the one of gRPC.
async fn changes(console: &str, headers: &[(&str, &str)]) -> (u16, String) {
    use axum::body::Body;
    use hyper_util::client::legacy::Client;
    use hyper_util::rt::TokioExecutor;
    let request = axum::http::Request::post(format!("{console}/ostro.console.v1.Console/Cancel"));
    let request = request.header("content-type", "application/grpc-web+proto");
    let request = headers.iter().fold(request, |request, (name, value)| request.header(*name, *value));
    // The message {"run": 1}.
    let request = request.body(Body::from(vec![0, 0, 0, 0, 2, 8, 1])).unwrap();
    let answer = Client::builder(TokioExecutor::new()).build_http().request(request).await.unwrap();
    let grpc = answer.headers().get("grpc-status").map_or("", |code| code.to_str().unwrap());
    (answer.status().as_u16(), grpc.to_owned())
}

/// The service beside the file is asked about no token of the form: that would be to send it somebody's password.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_of_the_file_opens_a_session_that_goes_by_the_file_and_counts_at_the_console_alone() {
    if admin_url().is_none() {
        return;
    }
    let (app, key) = (app("form"), Key::new("form"));
    let mut tokens = Tokens::with("form", &[(PERSON, &["data-eng"]), ("publisher", &["data-eng"]), ("bob", &[])]);
    let outsider = random();
    let service = Service::start(|_, _| (200, json!({"authenticated": true, "name": "eve", "groups": []}))).await;
    let url = format!("{}/whose", service.address);
    let env = [
        ("OSTRO_AUTH", "webhook"),
        ("OSTRO_AUTH_WEBHOOK", &*url),
        ("OSTRO_AUTH_WEBHOOK_INSECURE_HTTP", "yes"),
        ("OSTRO_SESSION_KEY_FILE", key.path()),
        ("OSTRO_SESSION_HOURS", "1"),
        ("OSTRO_CONSOLE_URL", "http://{console}"),
        ("OSTRO_CONSOLE_DIR", app.to_str().unwrap()),
    ];
    let Some(cluster) = tokens.cluster("form", &env).await else { return };
    let leader = ready(&cluster, &tokens).await;
    let standby = (leader + 1) % 3;
    let (console, address) = (cluster.consoles()[standby].clone(), cluster.addresses()[standby].clone());
    let mut person = Person::at(&console);
    assert_eq!(person.who().await.ways, [way("token", "/auth/token")]);
    assert_eq!(person.get("/auth/login").await.status, 404);

    for (token, why) in [
        (&*outsider, "takes no other"),
        ("", "takes no other"),
        (" \n", "takes no other"),
        (tokens.of(SERVER_NAME), "a program"),
        (tokens.of("agents"), "a program"),
    ] {
        let answer = person.sends_token(token).await;
        assert!(answer.status == 401 && text(&answer).contains(why), "{}: {}", answer.status, text(&answer));
        assert!(person.cookies.is_empty());
    }
    assert_eq!(service.times("POST"), 0);
    assert_eq!(person.sends_token(&"x".repeat(8192)).await.status, 413);
    for body in [json!({}), json!([tokens.of(PERSON)]), json!({"token": 1})] {
        assert_eq!(person.post("/auth/token", Some(&console), &body).await.status, 400, "{body}");
    }
    // The last is of the console's own host, and what is there over the other scheme may be anybody's.
    let unlike = console.replace("http:", "https:");
    for origin in [None, Some("http://evil.example"), Some("null"), Some(&*unlike)] {
        let answer = person.post("/auth/token", origin, &json!({"token": tokens.of(PERSON)})).await;
        assert_eq!((answer.status, person.cookies.len()), (403, 0), "{origin:?}");
    }

    let answer = person.sends_token(tokens.of(PERSON)).await;
    assert_eq!((answer.status, answer.body.len(), header(&answer, "cache-control")), (204, 0, "no-store"));
    let who = person.who().await;
    assert_eq!((&*who.name, &who.groups[..], &*who.proven), (PERSON, &["data-eng".to_owned()][..], "token"));
    let ends = u64::try_from(who.expires_ms.unwrap()).unwrap() / 1000;
    assert!((seconds() + 3000..=seconds() + 3600).contains(&ends), "{ends}");
    person.triggers("by the form").await.unwrap();
    assert_eq!(runs(&cluster).await, ["by the form"]);

    // At the other port it is nothing, and beside a token it is not looked at.
    let refusal =
        refused(client(&address).leader(person.request(proto::LeaderRequest {})).await, Code::Unauthenticated);
    assert!(refusal.message().contains("no token"), "{refusal}");
    let with = |token: &str| {
        let mut request = person.request(WhoAmIRequest {});
        request.metadata_mut().insert("authorization", format!("Bearer {token}").parse().unwrap());
        request
    };
    let bob = browser(&console, false).who_am_i(with(tokens.of("bob"))).await.unwrap().into_inner();
    assert_eq!((&*bob.name, bob.expires_ms), ("bob", None));
    // A wrong one is logged as at any other call. That nobody is signed in is how each page begins.
    let refusals =
        || cluster.log(standby).lines().filter(|line| line.contains("/WhoAmI") && line.contains("WARN")).count();
    assert_eq!(refusals(), 0);
    let nobody = browser(&console, false).who_am_i(with("")).await.unwrap().into_inner();
    assert_eq!((&*nobody.name, refusals()), ("", 1));
    let cookie = person.sends("/");
    let (own, other) = (("origin", &*console), ("origin", "http://evil.example"));
    let cookie = ("cookie", &*cookie);
    let unsigned = format!("Basic {}", tokens.of(PERSON));
    // Of a run that there is not: 5, NOT_FOUND, is the leader's own answer. 16 is UNAUTHENTICATED.
    assert_eq!(changes(&console, &[own, cookie]).await, (200, "5".into()));
    assert_eq!(changes(&console, &[own, cookie, ("authorization", &unsigned)]).await, (200, "16".into()));
    for origin in [&[][..], &[other], &[("origin", "null")], &[own, other]] {
        assert_eq!(changes(&console, &[origin, &[cookie]].concat()).await, (403, String::new()), "{origin:?}");
    }
    assert_eq!(changes(&console, &[("origin", &unlike), cookie]).await, (200, "16".into()));
    let mut out = person.clone();
    assert_eq!((out.post("/auth/logout", Some(&unlike), &json!({})).await.status, out.cookies.len()), (403, 1));

    // One that has ended, and one that says more than the file does.
    let digest = ostro_blob::sha256(tokens.of(PERSON).as_bytes());
    let session = |ends: u64| json!({"v": 1, "proven": "token", "sha256": digest, "iat": 0, "exp": ends});
    let provider = json!({"v": 1, "proven": "oidc", "name": "a", "groups": [], "iat": 0, "exp": seconds() + 99});
    for (payload, good) in [(session(seconds() + 99), true), (session(seconds()), false), (provider, false)] {
        let mut forged = Person::at(&console);
        forged.takes("ostro_session", &key.sign("", &payload));
        assert_eq!(!forged.who().await.name.is_empty(), good, "{payload}");
        assert_eq!(forged.triggers("by the form").await.is_ok(), good, "{payload}");
    }

    // What the file says now holds: other groups, a program's, and nothing at all.
    let until = async |what: &str, holds: &dyn Fn(&WhoAmIReply) -> bool| {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let who = person.who().await;
            if holds(&who) {
                return;
            }
            assert!(Instant::now() < deadline, "never {what}: {who:?}: {}", logs(&cluster));
            sleep(Duration::from_millis(50)).await;
        }
    };
    tokens.groups.insert(PERSON, vec!["ops"]);
    tokens.write(|_| true);
    until("in another group", &|who| who.groups == ["ops"]).await;
    refused(person.triggers("refused").await, Code::PermissionDenied);
    tokens.groups.insert(PERSON, vec!["data-eng", "system:servers"]);
    tokens.write(|_| true);
    until("a program", &|who| who.name.is_empty()).await;
    refused(person.triggers("refused").await, Code::Unauthenticated);
    tokens.groups.insert(PERSON, vec!["data-eng"]);
    tokens.write(|_| true);
    until("back", &|who| who.groups == ["data-eng"]).await;
    tokens.write(|name| name != PERSON);
    until("gone", &|who| who.name.is_empty()).await;
    refused(person.triggers("refused").await, Code::Unauthenticated);
    assert_eq!(runs(&cluster).await, ["by the form"]);

    tokens.unsaid(&cluster);
    let log = logs(&cluster);
    assert!(!log.contains(&outsider) && !log.contains(&person.cookies["ostro_session"].0), "{log}");
    std::fs::remove_dir_all(&app).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_service_that_decides_is_asked_about_a_session_as_about_any_caller() {
    if admin_url().is_none() {
        return;
    }
    let (app, key, tokens) = (app("decided"), Key::new("decided"), Tokens::new("decided"));
    let asked = Arc::new(Mutex::new(vec![]));
    let service = Service::start({
        let asked = asked.clone();
        move |_, body| {
            let question: Json = serde_json::from_str(body).unwrap();
            let allowed = question["call"] != "Cancel";
            asked.lock().unwrap().push(question);
            (200, json!({"allowed": allowed, "reason": "not this one"}))
        }
    })
    .await;
    let url = format!("{}/may", service.address);
    let env = [
        ("OSTRO_AUTHZ", "webhook"),
        ("OSTRO_ADMINS", "user:token:publisher"), // they are not asked about
        ("OSTRO_AUTHZ_WEBHOOK", &*url),
        ("OSTRO_AUTHZ_WEBHOOK_INSECURE_HTTP", "yes"),
        ("OSTRO_SESSION_KEY_FILE", key.path()),
        ("OSTRO_CONSOLE_URL", "http://{console}"),
        ("OSTRO_CONSOLE_DIR", app.to_str().unwrap()),
    ];
    let Some(cluster) = tokens.cluster("decided", &env).await else { return };
    let leader = ready(&cluster, &tokens).await;
    let mut person = Person::at(&cluster.consoles()[leader]);
    assert_eq!(person.sends_token(tokens.of(PERSON)).await.status, 204);
    asked.lock().unwrap().clear();
    let who = person.who().await;
    assert_eq!((&*who.name, &*who.decided_by, who.permissions.len()), (PERSON, "webhook", 6));
    let run = person.triggers("allowed").await.unwrap();
    let cancel = person.request(CancelRequest { run });
    let refusal = refused(browser(&person.console, false).cancel(cancel).await, Code::PermissionDenied);
    assert!(refusal.message().contains("not this one"), "{refusal}");
    let asked = asked.lock().unwrap().clone();
    let about = json!({"name": PERSON, "proven": "token", "groups": tokens.groups[PERSON]});
    for (question, call) in asked[asked.len() - 2..].iter().zip(["Trigger", "Cancel"]) {
        assert_eq!((&question["caller"], &question["call"]), (&about, &json!(call)), "{}", logs(&cluster));
    }
    std::fs::remove_dir_all(&app).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_key_there_is_no_sign_in_and_without_callers_nobody_is_asked() {
    if admin_url().is_none() {
        return;
    }
    let (app, key, tokens) = (app("keyless"), Key::new("keyless"), Tokens::new("keyless"));
    let dir = ("OSTRO_CONSOLE_DIR", app.to_str().unwrap());
    let mut env = vec![dir, ("OSTRO_CONSOLE_URL", "http://{console}")];
    let Some(cluster) = tokens.cluster("keyless", &env).await else { return };
    up(&cluster).await;
    let console = cluster.consoles()[0].clone();
    let closed = async |console: &str| {
        let mut person = Person::at(console);
        for path in ["/auth/login", "/auth/callback?code=a&state=b", "/auth/logout", "/auth/token", "/auth/other"] {
            assert_eq!(person.get(path).await.status, 404, "{path}");
            assert_eq!(person.post(path, Some(console), &json!({"token": "a"})).await.status, 404, "{path}");
        }
        assert_eq!(text(&person.get("/flows").await), "the page");
    };
    closed(&console).await;
    let mut person = Person::at(&console);
    let digest = ostro_blob::sha256(tokens.of(PERSON).as_bytes());
    let session = json!({"v": 1, "proven": "token", "sha256": digest, "iat": 0, "exp": seconds() + 99});
    person.takes("ostro_session", &key.sign("", &session));
    let who = person.who().await;
    assert!(who.asked && who.name.is_empty() && who.ways.is_empty(), "{who:?}");
    assert!(cluster.log(0).contains("not used, as OSTRO_SESSION_KEY_FILE is not set: OSTRO_CONSOLE_URL"));
    drop(cluster);

    // A key alone asks nobody who they are.
    env.push(("OSTRO_SESSION_KEY_FILE", key.path()));
    let cluster = Cluster::start("unasked", &env).await.unwrap();
    up(&cluster).await;
    let console = cluster.consoles()[0].clone();
    closed(&console).await;
    let who = Person::at(&console).who().await;
    assert!(!who.asked && who.name.is_empty() && who.proven.is_empty() && who.ways.is_empty(), "{who:?}");
    assert_eq!(who.permissions.len(), 6);
    assert!(cluster.log(0).contains("not used, as this server asks nobody who calls: "), "{}", cluster.log(0));
    std::fs::remove_dir_all(&app).unwrap();
}

#[test]
fn a_wrong_setting_of_the_sign_in_stops_the_start_with_the_reason() {
    let (app, key, tokens) = (app("start"), Key::new("start"), Tokens::new("start"));
    let short = Key::of("short", &[7; 31]);
    let console = [
        ("OSTRO_CONSOLE_DIR", app.to_str().unwrap()),
        ("OSTRO_CONSOLE_LISTEN", "127.0.0.1:0"),
        ("OSTRO_CONSOLE_HOSTS", "ostro.example.com"),
        ("OSTRO_TOKENS", tokens.file.to_str().unwrap()),
    ];
    let url = ("OSTRO_CONSOLE_URL", "https://ostro.example.com");
    let signed = ("OSTRO_SESSION_KEY_FILE", key.path());
    let oidc = [
        ("OSTRO_AUTH", "oidc"),
        ("OSTRO_OIDC_ISSUER", "https://sso.example.com/realms/main"),
        ("OSTRO_OIDC_CLIENTS", "mobile"),
        ("OSTRO_OIDC_CLIENT_ID", "console"),
    ];
    let start = |more: &[&[(&str, &str)]]| not_started(&[&console[..], &more.concat()].concat());
    // What stops this one is the database that is not there.
    let good = start(&[&oidc, &[url, signed]]);
    assert!(
        !good.contains("OSTRO_SESSION") && !good.contains("OSTRO_CONSOLE") && !good.contains("OSTRO_OIDC"),
        "{good}"
    );

    for (env, why) in [
        (&[&[signed, ("OSTRO_CONSOLE_URL", "http://ostro.example.com")][..]][..], "OSTRO_CONSOLE_INSECURE_HTTP"),
        (&[&oidc[..], &[url]], "OSTRO_OIDC_CLIENT_ID signs people in at the console and needs OSTRO_SESSION_KEY_FILE"),
        (&[&[url, ("OSTRO_SESSION_KEY_FILE", short.path())]], "32 bytes"),
        (&[&[signed]], "needs OSTRO_CONSOLE_URL"),
        (&[&oidc[..3], &[url, signed, ("OSTRO_OIDC_CLIENT_ID", "")]], "OSTRO_OIDC_CLIENT_ID"),
        (
            &[&oidc, &[url, signed, ("OSTRO_OIDC_CLIENT_SECRET_FILE", "/nowhere/HIDDEN")]],
            "OSTRO_OIDC_CLIENT_SECRET_FILE",
        ),
        (&[&oidc, &[url, signed, ("OSTRO_OIDC_TOKEN_URL", "http://sso.example.com/token")]], "OSTRO_OIDC_TOKEN_URL"),
    ] {
        let said = start(env);
        assert!(said.contains(why) && !said.contains("HIDDEN"), "{said}");
    }
    let warned = |env: &[&[(&str, &str)]], why: &str| {
        let said = start(env);
        assert!(said.lines().any(|line| line.contains("WARN") && line.contains(why)), "{said}");
    };
    let plain = ("OSTRO_CONSOLE_URL", "http://ostro.example.com");
    warned(&[&[signed, plain, ("OSTRO_CONSOLE_INSECURE_HTTP", "yes")]], "can take a session");
    warned(&[&[("OSTRO_OIDC_CLIENT_ID", "console")]], "not used, as OSTRO_AUTH is none: OSTRO_OIDC_CLIENT_ID");
    let unasked = ("OSTRO_AUTH_WEBHOOK", "https://auth.example.com/whose");
    let said = not_started(&[&console[..3], &[url, signed, ("OSTRO_AUTH", "webhook"), unasked]].concat());
    assert!(said.contains("nobody can sign in at the console without OSTRO_OIDC_CLIENT_ID or OSTRO_TOKENS"), "{said}");
    warned(
        &[&oidc[..3], &[("OSTRO_OIDC_SCOPES", "openid")]],
        "not used, as OSTRO_OIDC_CLIENT_ID is not set: OSTRO_OIDC_SCOPES",
    );
    std::fs::remove_dir_all(&app).unwrap();
}
