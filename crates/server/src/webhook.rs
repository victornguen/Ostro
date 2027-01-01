//! Sign-in by the word of another service, which is asked whose a token is.

use std::time::Duration;

use anyhow::{bail, ensure};
use ostro_blob::sha256;
use ostro_http::Client;
use serde::Deserialize;
use serde_json::json;
use tonic::Status;
use tracing::warn;

use crate::identity::{Taken, taken};
use crate::outside::{About, Outside};

/// The longest that its word for a token counts, however long it says.
const LONGEST: Duration = Duration::from_secs(300);
/// How long it counts that a token is nobody's.
const REFUSED: Duration = Duration::from_secs(5);

/// What the service said of a token: whose it is, or why that is nobody who is let in.
type Word = Result<Taken, String>;

const NOBODY: &str = "no such token is known here, nor to the sign-in service";

static ABOUT: About<Word> = About {
    chosen: "OSTRO_AUTH=webhook",
    settings: Webhook::SETTINGS,
    plainly: "whoever is on its way reads every token, and can say whose it is",
    word,
    // As anybody can make up tokens: they push out nobody who is known.
    apart: Result::is_err,
};

/// What an answer says, and for how long. An error repeats nothing of it.
fn word(status: u16, body: &[u8]) -> anyhow::Result<(Word, Duration)> {
    #[derive(Deserialize)]
    struct Answer {
        authenticated: bool,
        name: Option<String>,
        groups: Option<Vec<String>>,
        expires_s: Option<u64>,
    }
    const FORM: &str = r#"{"authenticated": false} or {"authenticated": true, "name": "...", "groups": ["..."]}"#;
    ensure!(status == 200, "it answered {status}");
    // A list of the values would be read as well.
    let object = body.trim_ascii_start().starts_with(b"{");
    let answer: Option<Answer> = serde_json::from_slice(body).ok().filter(|_| object);
    match answer {
        Some(Answer { authenticated: false, .. }) => Ok((Err(NOBODY.into()), REFUSED)),
        Some(Answer { name: Some(name), groups: Some(groups), expires_s, .. }) => {
            let counts = Duration::from_secs(expires_s.unwrap_or(0)).min(LONGEST);
            // One that is not taken is a refusal like another, and is not kept for longer.
            Ok(match taken("webhook", (name, groups)) {
                Ok(taken) => (Ok(taken), counts),
                Err(why) => (Err(why), REFUSED),
            })
        }
        _ => bail!("its answer is not {FORM}"),
    }
}

/// Asks the service whose a token is. Its words are remembered by the SHA-256 of the token: no token itself is kept.
pub struct Webhook(Box<Outside<Word>>);

impl Webhook {
    /// Each setting of this way to sign in.
    pub const SETTINGS: [&str; 3] =
        ["OSTRO_AUTH_WEBHOOK", "OSTRO_AUTH_WEBHOOK_TOKEN_FILE", "OSTRO_AUTH_WEBHOOK_INSECURE_HTTP"];

    /// By the settings `get` gives.
    pub async fn from(get: impl Fn(&str) -> Option<String>, http: Client) -> anyhow::Result<Self> {
        Ok(Self(Outside::from(&ABOUT, get, http).await?.into()))
    }

    pub async fn caller(&self, token: &[u8]) -> Result<Taken, Status> {
        // JSON cannot carry another one.
        let text = std::str::from_utf8(token).map_err(|_| Status::unauthenticated(NOBODY))?;
        let word = self.0.ask(sha256(token), &json!({"token": text}), None).await.map_err(|no| {
            warn!("OSTRO_AUTH_WEBHOOK: {:#}", no.why);
            Status::unavailable("the sign-in service did not answer")
        })?;
        word.map_err(Status::unauthenticated)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    use tokio::time::Instant;
    use tonic::Code;

    use super::*;
    use crate::outside::{MOST_OPEN, WITHIN};

    fn somebody(name: &str) -> Word {
        Ok(Taken { name: name.into(), groups: vec!["data-eng".into()], left_out: 0 })
    }

    fn nobody() -> Word {
        Err(NOBODY.into())
    }

    #[test]
    fn an_answer_is_a_name_with_groups_or_that_there_is_none() {
        let word = |body: serde_json::Value| super::word(200, body.to_string().as_bytes());
        let named = |expires: serde_json::Value| {
            let mut body = json!({"authenticated": true, "name": "Zoe", "groups": ["data-eng"]});
            body["expires_s"] = expires;
            word(body)
        };
        let seconds = Duration::from_secs;
        for (said, counts) in
            [(json!(60), 60), (json!(300), 300), (json!(86_400), 300), (json!(0), 0), (json!(null), 0)]
        {
            assert_eq!(named(said.clone()).unwrap(), (somebody("Zoe"), seconds(counts)), "{said}");
        }
        let short = json!({"authenticated": true, "name": "Zoe", "groups": ["data-eng"], "more": 1});
        assert_eq!(word(short).unwrap(), (somebody("Zoe"), seconds(0)));
        for none in [json!({"authenticated": false}), json!({"authenticated": false, "name": "Zoe", "expires_s": 60})] {
            assert_eq!(word(none).unwrap(), (nobody(), seconds(5)));
        }
        // One that is not taken is not kept, however long it says that it counts: it may be as long as an answer may.
        for (name, groups) in [("x".repeat(257), vec![]), ("Zoe".into(), vec!["data-eng"; 257]), (" ".into(), vec![])] {
            let body = json!({"authenticated": true, "name": name, "groups": groups, "expires_s": 300});
            let (refused, counts) = word(body).unwrap();
            assert_eq!(counts, seconds(5));
            assert!(refused.unwrap_err().len() < 256);
        }
        let groups = ["data-eng".to_owned(), "x".repeat(100_000), "system:servers".into()];
        let (kept, _) = word(json!({"authenticated": true, "name": "Zoe", "groups": groups})).unwrap();
        assert_eq!(kept, somebody("Zoe").map(|taken| Taken { left_out: 2, ..taken }));

        for wrong in [
            json!({}),
            json!([]),
            json!([false, null, null, null]),
            json!([true, "SECRET", [], 60]),
            json!("SECRET"),
            json!({"authenticated": "true", "name": "SECRET", "groups": []}),
            json!({"authenticated": true}),
            json!({"authenticated": true, "name": "SECRET"}),
            json!({"authenticated": true, "name": "SECRET", "groups": "SECRET"}),
            json!({"authenticated": true, "name": "SECRET", "groups": [], "expires_s": -1}),
            json!({"authenticated": true, "name": "SECRET", "groups": [], "expires_s": "SECRET"}),
        ] {
            let said = format!("{:#}", word(wrong.clone()).unwrap_err());
            assert!(!said.contains("SECRET"), "{wrong}: {said}");
        }
        let good = br#"{"authenticated": true, "name": "a", "groups": []}"#;
        super::word(200, good).unwrap().0.unwrap();
        for status in [201, 204, 302, 401, 500] {
            assert!(super::word(status, good).unwrap_err().to_string().contains(&status.to_string()));
        }
        assert!(super::word(200, &good[1..]).is_err());
    }

    /// Anybody can make up tokens, and would else push whoever is known out of the memory.
    #[test]
    fn those_who_are_nobody_are_remembered_apart() {
        assert!((ABOUT.apart)(&nobody()) && !(ABOUT.apart)(&somebody("a")));
    }

    async fn webhook(url: String) -> Arc<Webhook> {
        let get = |name: &str| match name {
            "OSTRO_AUTH_WEBHOOK" => Some(url.clone()),
            "OSTRO_AUTH_WEBHOOK_INSECURE_HTTP" => Some("yes".into()),
            _ => None,
        };
        Webhook::from(get, Client::new(None).unwrap()).await.unwrap().into()
    }

    /// What so many are told who come at once, each with a token of its own.
    async fn told(webhook: &Arc<Webhook>, callers: usize) -> Vec<Status> {
        let callers: Vec<_> = (0..callers)
            .map(|number| {
                let webhook = webhook.clone();
                tokio::spawn(async move { webhook.caller(number.to_string().as_bytes()).await.unwrap_err() })
            })
            .collect();
        let mut told = vec![];
        for caller in callers {
            told.push(caller.await.unwrap());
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
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    open.fetch_sub(1, SeqCst);
                    (200, r#"{"authenticated": false}"#.into())
                }
            }
        })
        .await;
        let told = told(&webhook(url).await, 3 * MOST_OPEN).await;
        assert!(told.iter().all(|status| status.code() == Code::Unauthenticated), "{told:?}");
        assert_eq!(most.load(SeqCst), MOST_OPEN);
    }

    /// The answer to those before them is there when they get their place.
    #[tokio::test]
    async fn calls_that_waited_with_a_token_that_was_asked_for_do_not_ask_again() {
        let asked = Arc::new(AtomicUsize::new(0));
        let url = crate::tests::service({
            let asked = asked.clone();
            move |_| {
                asked.fetch_add(1, SeqCst);
                async {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    (200, r#"{"authenticated": true, "name": "a", "groups": ["data-eng"], "expires_s": 60}"#.into())
                }
            }
        })
        .await;
        let webhook = webhook(url).await;
        let calls: Vec<_> = (0..4 * MOST_OPEN)
            .map(|_| {
                let webhook = webhook.clone();
                tokio::spawn(async move { webhook.caller(b"one").await.map_err(|status| status.to_string()) })
            })
            .collect();
        for call in calls {
            assert_eq!(call.await.unwrap(), somebody("a"));
        }
        // Those that came first found nothing yet, and there are no more of them than places.
        assert!(asked.load(SeqCst) <= MOST_OPEN, "{asked:?}");
    }

    /// Those that wait for a place have no longer than those that have one.
    #[tokio::test]
    async fn a_service_that_does_not_answer_is_given_up_after_three_seconds() {
        let url = crate::tests::service(|_| std::future::pending()).await;
        let webhook = webhook(url).await;
        let started = Instant::now();
        let told = told(&webhook, 2 * MOST_OPEN).await;
        let took = started.elapsed();
        assert!(told.iter().all(|status| status.code() == Code::Unavailable), "{told:?}");
        assert!(took >= WITHIN && took < 2 * WITHIN, "{took:?}");
    }

    #[tokio::test]
    async fn settings_that_are_wrong_stop_the_start() {
        let from = async |set: &[(&str, &str)]| {
            let get = |name: &str| set.iter().find(|(known, _)| *known == name).map(|(_, value)| (*value).to_owned());
            Webhook::from(get, Client::new(None).unwrap()).await.map(drop).map_err(|error| format!("{error:#}"))
        };
        let url = ("OSTRO_AUTH_WEBHOOK", "https://sign-in.example.com/token");
        let plain = ("OSTRO_AUTH_WEBHOOK", "http://127.0.0.1:1/token");
        from(&[url]).await.unwrap();
        from(&[plain, ("OSTRO_AUTH_WEBHOOK_INSECURE_HTTP", "yes")]).await.unwrap();
        for wrong in
            [&[][..], &[("OSTRO_AUTH_WEBHOOK", "")], &[("OSTRO_AUTH_WEBHOOK", "sign-in.example.com")], &[plain]]
        {
            assert!(from(wrong).await.unwrap_err().contains("OSTRO_AUTH_WEBHOOK"), "{wrong:?}");
        }
        // The token where the file's name belongs.
        let said = from(&[url, ("OSTRO_AUTH_WEBHOOK_TOKEN_FILE", "SECRET")]).await.unwrap_err();
        assert!(said.contains("OSTRO_AUTH_WEBHOOK_TOKEN_FILE") && !said.contains("SECRET"), "{said}");
        // What is no file would leave a thread waiting at each question.
        let said = from(&[url, ("OSTRO_AUTH_WEBHOOK_TOKEN_FILE", "/dev/null")]).await.unwrap_err();
        assert!(said.contains("OSTRO_AUTH_WEBHOOK_TOKEN_FILE") && said.contains("not a regular file"), "{said}");
    }
}
