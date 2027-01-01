//! Who may do what by the word of a service of the deployment's own, which is asked about each call in place of the
//! roles.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use anyhow::{Context, ensure};
use axum::http::Uri;
use ostro_blob::sha256;
use ostro_http::Client;
use serde::Deserialize;
use serde_json::{Value as Json, json};
use tonic::Status;
use tracing::warn;

use crate::access::Permission;
use crate::identity::{Principal, Proven, is_plain};
use crate::outside::{About, Outside, Places};

/// The longest that a yes counts, however long it says: a right that is taken away is late by that.
const YES: Duration = Duration::from_secs(300);
/// The longest that a no counts: whoever was just given a right is not to wait long.
const NO: Duration = Duration::from_secs(30);
/// How many questions about one caller are open at once, so that no caller can take the places of all.
const MOST_BY_ONE: usize = 8;
/// The longest reason that is passed on, in bytes.
const REASON: usize = 200;

/// Yes, or no, with the reason if there is one to show.
pub type Word = Result<(), Option<String>>;

static ABOUT: About<Word> = About {
    chosen: "OSTRO_AUTHZ=webhook",
    settings: Decider::SETTINGS,
    plainly: "whoever is on its way can allow every call",
    word,
    // Whoever is asked about is known already, so nobody can make up callers to push others out.
    apart: |_| false,
};

/// What an answer says, and for how long. An error repeats nothing of it.
fn word(status: u16, body: &[u8]) -> anyhow::Result<(Word, Duration)> {
    #[derive(Deserialize)]
    struct Answer {
        allowed: bool,
        reason: Option<Json>,
        expires_s: Option<u64>,
    }
    const FORM: &str = r#"its answer is not {"allowed": true} or {"allowed": false}, with "expires_s" a whole number"#;
    ensure!(status == 200, "it answered {status}");
    // A list of the three values would be read as well.
    ensure!(body.trim_ascii_start().starts_with(b"{"), FORM);
    let Answer { allowed, reason, expires_s } = serde_json::from_slice(body).ok().context(FORM)?;
    let counts = Duration::from_secs(expires_s.unwrap_or(0));
    if allowed {
        return Ok((Ok(()), counts.min(YES)));
    }
    let reason = reason.as_ref().and_then(Json::as_str).filter(|reason| reason.len() <= REASON && is_plain(reason));
    Ok((Err(reason.map(str::to_owned)), counts.min(NO)))
}

/// Asks the service what a caller may do.
pub struct Decider {
    service: Outside<Word>,
    host: String,
    /// The places of each caller, by its name and the word for its proof, for as long as it has a call that asks.
    asking: Mutex<HashMap<(String, String), Weak<Places>>>,
}

impl Decider {
    /// Each setting of this way to decide.
    pub const SETTINGS: [&str; 3] =
        ["OSTRO_AUTHZ_WEBHOOK", "OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE", "OSTRO_AUTHZ_WEBHOOK_INSECURE_HTTP"];

    /// By the settings `get` gives.
    pub async fn from(get: impl Fn(&str) -> Option<String>, http: Client) -> anyhow::Result<Self> {
        let service = Outside::from(&ABOUT, &get, http).await?;
        let url = get(Self::SETTINGS[0]).and_then(|url| url.parse::<Uri>().ok());
        let host = url.as_ref().and_then(Uri::host).unwrap_or_default().to_owned();
        Ok(Self { service, host, asking: Mutex::default() })
    }

    /// Where the service is. The rest of its address may hold a secret.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Where the questions about this caller have their places.
    fn places(&self, caller: &Principal) -> Arc<Places> {
        let who = (caller.name.clone(), caller.proven.word().to_owned());
        let mut asking = self.asking.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(places) = asking.get(&who).and_then(Weak::upgrade) {
            return places;
        }
        asking.retain(|_, places| places.strong_count() > 0);
        let places = Arc::new(Places::new(MOST_BY_ONE, format!(" about {:?}, proven by {},", who.0, who.1)));
        asking.insert(who, Arc::downgrade(&places));
        places
    }

    /// Whether the caller may make this call of this service of ours, which needs the permission. With neither named:
    /// whether it has the permission at all, which is for showing it and lets no call through. An error is no answer,
    /// and so never a yes.
    pub async fn may(
        &self,
        caller: &Principal,
        (service, call): (&str, &str),
        permission: Permission,
    ) -> Result<Word, Status> {
        let proven = match caller.proven.own() {
            // One that comes with more about it, as from a newer server, is not the word alone: it may be the same name
            // at another provider.
            Proven::Other(proof @ Json::Object(_)) => proof.to_string(),
            _ => caller.proven.word().to_owned(),
        };
        let mut who = json!({"name": caller.name, "proven": proven, "groups": caller.groups});
        if let Proven::OnBehalfOf { by, .. } = &caller.proven {
            who["passed_on_by"] = by.as_str().into();
        }
        let question = json!({"caller": who, "service": service, "call": call, "permission": permission.word()});
        // Everything that the answer can depend on is in the question. Its digest, as the groups can be long.
        let key = sha256(question.to_string().as_bytes());
        let own = self.places(caller);
        self.service.ask(key, &question, Some(&own)).await.map_err(|no| {
            let (until, told) = if no.busy {
                (
                    "calls beyond them are refused",
                    "there was no place in time to ask the service that decides who may do what",
                )
            } else {
                (
                    "what it is to decide is refused until it answers",
                    "the service that decides who may do what did not answer",
                )
            };
            if no.first {
                warn!("OSTRO_AUTHZ_WEBHOOK: {:#}; {until}", no.why);
            }
            Status::unavailable(told)
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    use tokio::time::{Instant, sleep};
    use tonic::Code;

    use super::*;
    use crate::access::Access;
    use crate::outside::{MOST_OPEN, WITHIN};

    const TRIGGER: &str = "/ostro.v2.Control/Trigger";
    const UNANSWERED: &str = "the service that decides who may do what did not answer";
    const NO_PLACE: &str = "there was no place in time to ask the service that decides who may do what";

    async fn decider(url: &str) -> Decider {
        let get = |name: &str| match name {
            "OSTRO_AUTHZ_WEBHOOK" => Some(url.to_owned()),
            "OSTRO_AUTHZ_WEBHOOK_INSECURE_HTTP" => Some("yes".into()),
            _ => None,
        };
        Decider::from(get, Client::new(None).unwrap()).await.unwrap()
    }

    /// Who may do what by the service at `url`, with one administrator of the settings.
    async fn access(url: &str) -> Access {
        let admins = |name: &str| (name == "OSTRO_ADMINS").then(|| "user:token:root".to_owned());
        Access::from(admins).unwrap().or_by(decider(url).await)
    }

    /// The whole of each request that a service was sent.
    #[derive(Clone, Default)]
    struct Asked(Arc<Mutex<Vec<String>>>);

    impl Asked {
        fn times(&self) -> usize {
            self.0.lock().unwrap().len()
        }

        /// The questions since the last time.
        fn questions(&self) -> Vec<Json> {
            let requests = std::mem::take(&mut *self.0.lock().unwrap());
            requests.iter().map(|one| serde_json::from_str(one.split_once("\r\n\r\n").unwrap().1).unwrap()).collect()
        }
    }

    /// A service that answers every question so, and what it is asked.
    async fn says(status: u16, body: impl ToString) -> (Access, Asked) {
        let (asked, body) = (Asked::default(), body.to_string());
        let url = crate::tests::service({
            let asked = asked.clone();
            move |request| {
                asked.0.lock().unwrap().push(request);
                let body = body.clone();
                async move { (status, body) }
            }
        })
        .await;
        (access(&format!("{url}/may?key=1")).await, asked)
    }

    fn caller(name: &str, groups: &[&str], proven: Proven) -> Principal {
        Principal { name: name.into(), groups: groups.iter().map(|group| (*group).into()).collect(), proven }
    }

    fn oidc() -> Proven {
        Proven::Other("oidc".into())
    }

    fn passed_on(by: &str, proven: Proven) -> Proven {
        Proven::OnBehalfOf { by: by.into(), proven: proven.into() }
    }

    fn alice() -> Principal {
        caller("alice", &["data-eng"], oidc())
    }

    #[tokio::test]
    async fn the_service_is_told_who_calls_what_and_which_permission_that_needs() {
        let (access, asked) = says(200, r#"{"allowed": true}"#).await;
        access.allow(TRIGGER, &alice()).await.unwrap();
        let request = asked.0.lock().unwrap()[0].clone();
        assert!(request.starts_with("POST /may?key=1 HTTP/1.1\r\n"), "{request}");
        assert!(
            request.contains("content-type: application/json\r\n") && !request.contains("authorization"),
            "{request}"
        );
        let plain = json!({
            "caller": {"name": "alice", "proven": "oidc", "groups": ["data-eng"]},
            "service": "Control", "call": "Trigger", "permission": "run",
        });
        assert_eq!(asked.questions(), [plain]);

        let of = async |path: &str, caller: Principal| {
            access.allow(path, &caller).await.unwrap();
            asked.questions().remove(0)
        };
        let told = of("/ostro.console.v1.Console/GetSource", caller("zo\u{eb}", &[], passed_on("node", Proven::Token)));
        let passed = json!({
            "caller": {"name": "zo\u{eb}", "proven": "token", "groups": [], "passed_on_by": "node"},
            "service": "Console", "call": "GetSource", "permission": "read-data",
        });
        assert_eq!(told.await, passed);
        // Of several servers it is the one that presented its own token here.
        let twice = of(TRIGGER, caller("alice", &[], passed_on("last", passed_on("first", oidc())))).await;
        assert_eq!(twice["caller"], json!({"name": "alice", "proven": "oidc", "groups": [], "passed_on_by": "last"}));
        // A proof with more about it does not pass for the word alone.
        let more = Proven::Other(json!({"oidc": {"issuer": "https://sso.example.com"}}));
        let odd = of(TRIGGER, caller("alice", &[], passed_on("node", more))).await;
        assert_eq!(odd["caller"]["proven"], r#"{"oidc":{"issuer":"https://sso.example.com"}}"#);
        // A token of the servers' has the right to one call and is a caller like others in the rest.
        let own = of("/ostro.v2.Control/GetRun", caller("node", &["system:servers"], Proven::Token)).await;
        assert_eq!(own["caller"]["groups"], json!(["system:servers"]));
    }

    #[tokio::test]
    async fn a_no_is_told_with_its_reason_if_a_reader_can_see_that_whole() {
        let said = async |reason: Json| {
            let (access, _) = says(200, json!({"allowed": false, "reason": reason})).await;
            let refused = access.allow(TRIGGER, &alice()).await.unwrap_err();
            assert_eq!(refused.code(), Code::PermissionDenied);
            refused.message().to_owned()
        };
        let plain = "\"alice\", proven by oidc, may not call Trigger: it needs the permission `run`, and the service that \
                     decides who may do what said no";
        assert_eq!(said(json!(null)).await, plain);
        for reason in ["only the owners of a flow may cancel its runs", "f\u{fc}r alle", &"x".repeat(200)] {
            assert_eq!(said(json!(reason)).await, format!("{plain}: {reason}"));
        }
        for left_out in ["", " ", "a\nb", "a\u{1b}[31mb", "a\u{202e}b", "a\u{200b}b", &"x".repeat(201), "\u{fc}\u{0}"] {
            assert_eq!(said(json!(left_out)).await, plain, "{left_out:?}");
        }
        for left_out in [json!(1), json!(["a"]), json!({"a": 1})] {
            assert_eq!(said(left_out).await, plain);
        }
    }

    #[tokio::test]
    async fn what_is_no_answer_is_never_a_yes_and_is_not_remembered() {
        let yes = r#"{"allowed": true, "expires_s": 60}"#;
        let too_long = format!(r#"{{"allowed": true, "expires_s": 60, "more": "{}"}}"#, "x".repeat(1024 * 1024));
        let wrong = [
            "",
            "SECRET",
            "true",
            "null",
            "{}",
            "[]",
            "[true, null, 60]",
            r#"{"allowed": null, "expires_s": 60}"#,
            r#"{"allowed": "true", "expires_s": 60}"#,
            r#"{"allowed": "SECRET"}"#,
            r#"{"allowed": 1, "expires_s": 60}"#,
            r#"{"Allowed": true, "expires_s": 60}"#,
            r#"{"allowed": false, "allowed": true}"#,
            r#"{"result": {"allowed": true}}"#,
            r#"{"allowed": true, "expires_s": -1}"#,
            r#"{"allowed": true, "expires_s": 1.5}"#,
            r#"{"allowed": true, "expires_s": "60"}"#,
            r#"{"allowed": true"#,
            &too_long,
        ];
        let statuses = [201, 204, 302, 401, 403, 500, 503];
        for (status, body) in wrong.map(|body| (200, body)).into_iter().chain(statuses.map(|status| (status, yes))) {
            let (access, asked) = says(status, body).await;
            for _ in 0..2 {
                let refused = access.allow(TRIGGER, &alice()).await.unwrap_err();
                assert_eq!((refused.code(), refused.message()), (Code::Unavailable, UNANSWERED), "{status} {body:.60}");
            }
            assert_eq!(asked.times(), 2, "{status} {body:.60}");
            if let Err(error) = word(status, body.as_bytes()) {
                assert!(!format!("{error:#}").contains("SECRET"), "{error:#}");
            }
        }
        let gone = access("http://127.0.0.1:1/may").await;
        assert_eq!(gone.allow(TRIGGER, &alice()).await.unwrap_err().message(), UNANSWERED);
    }

    #[test]
    fn a_yes_counts_for_five_minutes_at_most_and_a_no_for_half_a_minute() {
        for (says, yes, no) in [
            (json!(null), 0, 0),
            (json!(0), 0, 0),
            (json!(1), 1, 1),
            (json!(30), 30, 30),
            (json!(31), 31, 30),
            (json!(300), 300, 30),
            (json!(301), 300, 30),
            (json!(u64::MAX), 300, 30),
        ] {
            for (allowed, counts) in [(true, yes), (false, no)] {
                let body = json!({"allowed": allowed, "expires_s": says}).to_string();
                let (word, counted) = word(200, body.as_bytes()).unwrap();
                assert_eq!((word.is_ok(), counted), (allowed, Duration::from_secs(counts)), "{body}");
            }
        }
        for (body, allowed) in [(r#"{"allowed": true}"#, true), (" \n{\"allowed\": false, \"more\": [1]}", false)] {
            let (word, counted) = word(200, body.as_bytes()).unwrap();
            assert_eq!((word.is_ok(), counted), (allowed, Duration::ZERO), "{body}");
        }
    }

    #[tokio::test]
    async fn an_answer_is_remembered_if_it_says_so_for_that_caller_and_that_call() {
        for body in [json!({"allowed": true}), json!({"allowed": false})] {
            let (access, asked) = says(200, &body).await;
            for _ in 0..3 {
                drop(access.allow(TRIGGER, &alice()).await);
            }
            assert_eq!(asked.times(), 3, "{body}");
        }
        for body in [json!({"allowed": true, "expires_s": 300}), json!({"allowed": false, "expires_s": 30})] {
            let (access, asked) = says(200, &body).await;
            let cancel = "/ostro.v2.Control/Cancel";
            let same_call = "/ostro.console.v1.Console/Trigger";
            for (place, (path, caller)) in (1..).zip([
                (TRIGGER, alice()),
                // Of the same permission.
                (cancel, alice()),
                (same_call, alice()),
                (TRIGGER, caller("Alice", &["data-eng"], oidc())),
                (TRIGGER, caller("alice", &["data-eng"], Proven::Token)),
                (TRIGGER, caller("alice", &["data-eng"], passed_on("node", oidc()))),
                (TRIGGER, caller("alice", &["data-eng"], passed_on("another", oidc()))),
                // The groups are others, whatever they spell together.
                (TRIGGER, caller("alice", &[], oidc())),
                (TRIGGER, caller("alice", &["data-eng", "ops"], oidc())),
                (TRIGGER, caller("alice", &["ops", "data-eng"], oidc())),
                (TRIGGER, caller("alice", &["data-eng\",\"ops"], oidc())),
            ]) {
                for _ in 0..2 {
                    let outcome = access.allow(path, &caller).await;
                    assert_eq!(outcome.is_ok(), body["allowed"] == true, "{path} by {caller:?}: {outcome:?}");
                }
                assert_eq!(asked.times(), place, "{path} by {caller:?}");
            }
        }
    }

    /// What so many calls that come at once are told, by callers of their own or all by one.
    async fn told(access: &Access, calls: usize, by_one: bool) -> Vec<Result<(), Status>> {
        let calls: Vec<_> = (0..calls)
            .map(|number| {
                let access = access.clone();
                let name = if by_one { "alice".to_owned() } else { number.to_string() };
                tokio::spawn(async move { access.allow(TRIGGER, &caller(&name, &[], oidc())).await })
            })
            .collect();
        let mut told = vec![];
        for call in calls {
            told.push(call.await.unwrap());
        }
        told
    }

    #[tokio::test]
    async fn no_more_than_so_many_questions_are_open_at_the_service_at_once() {
        let (open, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let url = crate::tests::service({
            let most = most.clone();
            move |_| {
                let (open, most) = (open.clone(), most.clone());
                async move {
                    most.fetch_max(open.fetch_add(1, SeqCst) + 1, SeqCst);
                    // The first wait for as many as may come, and then there is time for one too many.
                    while most.load(SeqCst) < MOST_OPEN {
                        sleep(Duration::from_millis(5)).await;
                    }
                    sleep(Duration::from_millis(100)).await;
                    open.fetch_sub(1, SeqCst);
                    (200, r#"{"allowed": true}"#.into())
                }
            }
        })
        .await;
        let told = told(&access(&url).await, 3 * MOST_OPEN, false).await;
        assert!(told.iter().all(Result::is_ok), "{told:?}");
        assert_eq!(most.load(SeqCst), MOST_OPEN);
    }

    #[tokio::test]
    async fn calls_that_waited_for_a_place_take_the_answer_that_came_meanwhile() {
        let asked = Arc::new(AtomicUsize::new(0));
        let url = crate::tests::service({
            let asked = asked.clone();
            move |_| {
                asked.fetch_add(1, SeqCst);
                async {
                    sleep(Duration::from_secs(1)).await;
                    (200, r#"{"allowed": true, "expires_s": 60}"#.into())
                }
            }
        })
        .await;
        let told = told(&access(&url).await, 4 * MOST_OPEN, true).await;
        assert!(told.iter().all(Result::is_ok), "{told:?}");
        assert!(asked.load(SeqCst) <= MOST_BY_ONE, "{asked:?}");
    }

    /// Else whoever is known, with no right at all, could have everybody refused.
    #[tokio::test]
    async fn one_caller_uses_up_its_own_places_and_nobody_elses() {
        let asked = Asked::default();
        let url = crate::tests::service({
            let asked = asked.clone();
            move |request: String| {
                let floods = request.contains(r#""name":"alice","passed_on_by":"node","proven":"oidc""#);
                asked.0.lock().unwrap().push(request);
                async move {
                    if floods {
                        std::future::pending::<()>().await;
                    }
                    (200, r#"{"allowed": true}"#.into())
                }
            }
        })
        .await;
        let decider = Arc::new(decider(&url).await);
        let by = |caller: Principal| {
            let decider = decider.clone();
            tokio::spawn(async move { decider.may(&caller, ("Control", "Trigger"), Permission::Run).await })
        };
        // Whatever groups it has, and whichever server passes the call on, it is the same caller.
        let groups: Vec<_> = (0..3 * MOST_OPEN).map(|number| number.to_string()).collect();
        let flood: Vec<_> =
            groups.iter().map(|group| by(caller("alice", &[group], passed_on("node", oidc())))).collect();
        let deadline = Instant::now() + WITHIN;
        while asked.times() < MOST_BY_ONE {
            assert!(Instant::now() < deadline, "{} questions came", asked.times());
            sleep(Duration::from_millis(5)).await;
        }
        // The same name with another proof is another caller.
        for other in [caller("zoe", &[], oidc()), caller("alice", &[], passed_on("node", Proven::Token))] {
            by(other).await.unwrap().unwrap().unwrap();
        }
        assert_eq!(asked.times(), MOST_BY_ONE + 2);
        let mut unanswered = 0;
        for call in flood {
            let refused = call.await.unwrap().unwrap_err();
            assert_eq!(refused.code(), Code::Unavailable);
            assert!([UNANSWERED, NO_PLACE].contains(&refused.message()), "{refused}");
            unanswered += usize::from(refused.message() == UNANSWERED);
        }
        assert_eq!(unanswered, MOST_BY_ONE);
        // Nothing is kept for callers that have no question open.
        by(caller("zoe", &[], oidc())).await.unwrap().unwrap().unwrap();
        assert_eq!(decider.asking.lock().unwrap().len(), 1);
    }

    /// The service decided when it was asked, or later, and its answer may have been long under way.
    #[tokio::test]
    async fn the_time_an_answer_counts_runs_from_when_its_question_was_sent() {
        let asked = Arc::new(AtomicUsize::new(0));
        let url = crate::tests::service({
            let asked = asked.clone();
            move |_| {
                asked.fetch_add(1, SeqCst);
                async {
                    sleep(Duration::from_secs(1)).await;
                    (200, r#"{"allowed": true, "expires_s": 1}"#.into())
                }
            }
        })
        .await;
        let access = access(&url).await;
        for _ in 0..2 {
            access.allow(TRIGGER, &alice()).await.unwrap();
        }
        assert_eq!(asked.load(SeqCst), 2);
    }

    /// Those that wait for a place have no longer than those that have one.
    #[tokio::test]
    async fn a_service_that_does_not_answer_is_given_up_after_three_seconds() {
        let url = crate::tests::service(|_| std::future::pending()).await;
        let access = access(&url).await;
        let started = Instant::now();
        let told = told(&access, 2 * MOST_OPEN, false).await;
        let took = started.elapsed();
        let with = |message: &str| told.iter().filter(|one| matches!(one, Err(no) if no.message() == message)).count();
        assert_eq!((with(UNANSWERED), with(NO_PLACE)), (MOST_OPEN, MOST_OPEN), "{told:?}");
        assert!(took >= WITHIN && took < 2 * WITHIN, "{took:?}");
    }

    #[tokio::test]
    async fn what_is_decided_without_the_service_is_not_asked_and_does_not_need_it() {
        // One that would say yes to everybody, and one that says nothing.
        for (status, body) in [(200, r#"{"allowed": true}"#), (500, "")] {
            let (access, asked) = says(status, body).await;
            let root = caller("root", &["data-eng"], Proven::Token);
            for path in crate::access::tests::calls().iter().filter(|path| !path.ends_with("/Attach")) {
                access.allow(path, &root).await.unwrap();
                access
                    .allow(path, &Principal { proven: passed_on("node", Proven::Token), ..root.clone() })
                    .await
                    .unwrap();
            }
            for call in ["v2.Control/Leader", "v2.Control/GetMyAccess", "console.v1.Console/WhoAmI"] {
                access.allow(&format!("/ostro.{call}"), &alice()).await.unwrap();
            }
            let (attach, agents) = ("/ostro.v2.Control/Attach", "/ostro.v2.Control/GetAgents");
            let worker = caller("a", &["system:agents"], Proven::Token);
            access.allow(attach, &worker).await.unwrap();
            access.allow(agents, &caller("node", &["system:servers"], Proven::Token)).await.unwrap();
            for refused in [root.clone(), alice(), Principal { proven: oidc(), ..worker.clone() }] {
                let refused = access.allow(attach, &refused).await.unwrap_err();
                assert_eq!(refused.code(), Code::PermissionDenied);
                assert!(refused.message().contains("system:agents"), "{refused}");
            }
            for unknown in ["/ostro.v2.Control/DropEverything", "", "/ostro.v2.Console/Leader"] {
                assert_eq!(access.allow(unknown, &alice()).await.unwrap_err().code(), Code::Unimplemented);
            }
            assert_eq!(asked.times(), 0, "{:?}", asked.questions());
            // The same name with another proof is somebody else, and one of the system's groups from elsewhere is none.
            for asks in [caller("root", &[], oidc()), caller("node", &["system:servers"], oidc())] {
                assert_eq!(access.allow(agents, &asks).await.is_ok(), status == 200);
                assert_eq!(asked.questions().len(), 1);
            }
        }
    }

    #[tokio::test]
    async fn what_a_caller_may_do_is_found_by_one_question_for_each_permission() {
        let asked = Asked::default();
        let url = crate::tests::service({
            let asked = asked.clone();
            move |request: String| {
                let allowed = request.contains(r#""permission":"run""#) || request.contains(r#""permission":"read""#);
                asked.0.lock().unwrap().push(request);
                async move { (200, json!({"allowed": allowed, "expires_s": 30}).to_string()) }
            }
        })
        .await;
        let access = access(&url).await;
        for _ in 0..2 {
            let mine = access.shown(&alice()).await.unwrap();
            assert_eq!((&*mine.name, &*mine.proven, &*mine.groups), ("alice", "oidc", &["data-eng".to_owned()][..]));
            assert_eq!((mine.roles.len(), &*mine.decided_by), (0, "webhook"));
            assert_eq!(mine.permissions, ["read", "run"]);
        }
        let of = |permission: &str| {
            let caller = json!({"name": "alice", "proven": "oidc", "groups": ["data-eng"]});
            json!({"caller": caller, "service": "", "call": "", "permission": permission})
        };
        assert_eq!(asked.questions(), Permission::ALL.map(|permission| of(permission.word())));
        // What is remembered of that lets no call through.
        access.allow(TRIGGER, &alice()).await.unwrap();
        assert_eq!(asked.questions().len(), 1);

        let root = access.shown(&caller("root", &[], Proven::Token)).await.unwrap();
        assert_eq!((&*root.roles, &*root.decided_by), (&["admin".to_owned()][..], "webhook"));
        assert_eq!((root.permissions, asked.times()), (Permission::ALL.map(|one| one.word().to_owned()).to_vec(), 0));

        let (silent, _) = says(500, "").await;
        let refused = silent.shown(&alice()).await.unwrap_err();
        assert_eq!((refused.code(), refused.message()), (Code::Unavailable, UNANSWERED));
        assert_eq!(silent.shown(&caller("root", &[], Proven::Token)).await.unwrap().permissions.len(), 6);
    }

    #[tokio::test]
    async fn settings_that_are_wrong_stop_the_start() {
        let from = async |set: &[(&str, &str)]| {
            let get = |name: &str| set.iter().find(|(known, _)| *known == name).map(|(_, value)| (*value).to_owned());
            let made = Decider::from(get, Client::new(None).unwrap()).await;
            made.map(|decider| decider.host().to_owned()).map_err(|error| format!("{error:#}"))
        };
        let url = ("OSTRO_AUTHZ_WEBHOOK", "https://policy.example.com:8443/may?key=SECRET");
        let plain = ("OSTRO_AUTHZ_WEBHOOK", "http://127.0.0.1:1/may");
        assert_eq!(from(&[url]).await.unwrap(), "policy.example.com");
        assert_eq!(from(&[plain, ("OSTRO_AUTHZ_WEBHOOK_INSECURE_HTTP", "yes")]).await.unwrap(), "127.0.0.1");
        for wrong in [
            &[][..],
            &[("OSTRO_AUTHZ_WEBHOOK", "")],
            &[("OSTRO_AUTHZ_WEBHOOK", "policy.example.com")],
            &[plain],
            &[plain, ("OSTRO_AUTHZ_WEBHOOK_INSECURE_HTTP", "true")],
            // The setting of the sign-in service is not this one's.
            &[plain, ("OSTRO_AUTH_WEBHOOK_INSECURE_HTTP", "yes")],
        ] {
            assert!(from(wrong).await.unwrap_err().contains("OSTRO_AUTHZ_WEBHOOK"), "{wrong:?}");
        }
        for (file, why) in [("SECRET", ""), ("/dev/null", "not a regular file")] {
            let said = from(&[url, ("OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE", file)]).await.unwrap_err();
            let named = said.contains("OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE") && said.contains(why);
            assert!(named && !said.contains("SECRET"), "{said}");
        }
    }
}
