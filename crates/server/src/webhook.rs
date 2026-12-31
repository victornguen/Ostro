//! Sign-in by the word of another service, which is asked whose a token is.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use ostro_blob::sha256;
use ostro_http::Client;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout};
use tonic::Status;
use tracing::warn;

use crate::identity::{Taken, encrypted, read, taken};

/// How long the service has to answer.
const WITHIN: Duration = Duration::from_secs(3);
/// The longest that its word for a token counts, however long it says.
const LONGEST: Duration = Duration::from_secs(300);
/// How long it counts that a token is nobody's.
const REFUSED: Duration = Duration::from_secs(5);
/// How many questions are open at the service at once. Anybody can make up tokens, and each question has a connection.
const MOST_OPEN: usize = 64;
/// How many tokens of somebody are remembered, and how many of nobody.
const MOST: usize = 10_000;

/// What the service said of a token: whose it is, or why that is nobody who is let in.
type Word = Result<Taken, String>;

const NOBODY: &str = "no such token is known here, nor to the sign-in service";

/// The service's words that still count, by the SHA-256 of the token: no token itself is kept.
#[derive(Default)]
struct Memory {
    somebody: Share,
    /// Apart, as anybody can make up tokens: they push out nobody who is known.
    nobody: Share,
}

/// At most [`MOST`] words. The one that came first goes for a new one.
#[derive(Default)]
struct Share {
    words: HashMap<String, Remembered>,
    /// The digests in the order in which their words came.
    order: BTreeMap<u64, String>,
    came: u64,
}

struct Remembered {
    word: Word,
    came: u64,
    until: Instant,
}

impl Memory {
    fn recall(&self, digest: &str, now: Instant) -> Option<Word> {
        let mut remembered = [&self.somebody, &self.nobody].into_iter().filter_map(|share| share.words.get(digest));
        remembered.find(|one| now < one.until).map(|one| one.word.clone())
    }

    /// In place of what was said of this token before, whichever of the two that was.
    fn keep(&mut self, digest: String, word: Word, counts: Duration, now: Instant) {
        self.somebody.forget(&digest);
        self.nobody.forget(&digest);
        if counts.is_zero() {
            return;
        }
        let share = if word.is_ok() { &mut self.somebody } else { &mut self.nobody };
        share.came += 1;
        share.order.insert(share.came, digest.clone());
        share.words.insert(digest, Remembered { word, came: share.came, until: now + counts });
        if share.order.len() > MOST
            && let Some((_, oldest)) = share.order.pop_first()
        {
            share.words.remove(&oldest);
        }
    }
}

impl Share {
    fn forget(&mut self, digest: &str) {
        if let Some(before) = self.words.remove(digest) {
            self.order.remove(&before.came);
        }
    }
}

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
    let answer: Option<Answer> = serde_json::from_slice(body).ok();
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

/// Asks the service whose a token is.
pub struct Webhook {
    url: String,
    /// The file of the token that this server presents to the service.
    own_token: Option<PathBuf>,
    http: Client,
    /// Of the questions that may be open at once.
    places: Semaphore,
    memory: Mutex<Memory>,
}

impl Webhook {
    /// Each setting of this way to sign in.
    pub const SETTINGS: [&str; 3] =
        ["OSTRO_AUTH_WEBHOOK", "OSTRO_AUTH_WEBHOOK_TOKEN_FILE", "OSTRO_AUTH_WEBHOOK_INSECURE_HTTP"];

    /// By the settings `get` gives.
    pub async fn from(get: impl Fn(&str) -> Option<String>, http: Client) -> anyhow::Result<Self> {
        const PLAIN: &str = "OSTRO_AUTH_WEBHOOK_INSECURE_HTTP";
        let url = get("OSTRO_AUTH_WEBHOOK").context("OSTRO_AUTH=webhook needs OSTRO_AUTH_WEBHOOK")?;
        let plain = get(PLAIN).is_some_and(|plain| plain == "yes");
        let why = "whoever is on its way reads every token, and can say whose it is";
        encrypted("OSTRO_AUTH_WEBHOOK", &url, plain, PLAIN, why)?;
        let own_token = get("OSTRO_AUTH_WEBHOOK_TOKEN_FILE").map(PathBuf::from);
        let places = Semaphore::new(MOST_OPEN);
        let webhook = Self { url, own_token, http, places, memory: Mutex::default() };
        // It is read again for every question. This is for whoever starts the server.
        webhook.authorization().await?;
        Ok(webhook)
    }

    /// What this server presents, if anything. An error does not repeat the file's name: that may be the token.
    async fn authorization(&self) -> anyhow::Result<Option<String>> {
        const NAME: &str = "OSTRO_AUTH_WEBHOOK_TOKEN_FILE";
        let Some(file) = &self.own_token else { return Ok(None) };
        let text = timeout(WITHIN, read(file.clone())).await.context(NAME)?.context(NAME)?;
        let token = str::from_utf8(&text).unwrap_or_default().trim();
        let whole = !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_graphic());
        ensure!(whole, "{NAME}: a token is one word of printable ASCII");
        Ok(Some(format!("Bearer {token}")))
    }

    fn recall(&self, digest: &str) -> Option<Word> {
        self.memory.lock().unwrap_or_else(PoisonError::into_inner).recall(digest, Instant::now())
    }

    async fn ask(&self, token: &str, digest: String) -> anyhow::Result<Word> {
        let _place = self.places.acquire().await?;
        // Another call with the same token may have been answered while this one waited.
        if let Some(word) = self.recall(&digest) {
            return Ok(word);
        }
        let authorization = self.authorization().await?;
        let headers: Vec<_> = authorization.iter().map(|own| ("authorization", own.as_str())).collect();
        let answer = self.http.post_json(&self.url, &headers, &json!({"token": token})).await?;
        let (word, counts) = word(answer.status, &answer.body)?;
        // Before the place is given back, for whoever gets it.
        let mut memory = self.memory.lock().unwrap_or_else(PoisonError::into_inner);
        memory.keep(digest, word.clone(), counts, Instant::now());
        Ok(word)
    }

    pub async fn caller(&self, token: &[u8]) -> Result<Taken, Status> {
        let digest = sha256(token);
        let word = match (self.recall(&digest), std::str::from_utf8(token)) {
            (Some(word), _) => word,
            // JSON cannot carry it.
            (None, Err(_)) => Err(NOBODY.into()),
            (None, Ok(token)) => {
                let answered = timeout(WITHIN, self.ask(token, digest)).await.context("no answer within 3 s").flatten();
                answered.map_err(|error| {
                    warn!("OSTRO_AUTH_WEBHOOK: {error:#}");
                    Status::unavailable("the sign-in service did not answer")
                })?
            }
        };
        word.map_err(Status::unauthenticated)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    use tonic::Code;

    use super::*;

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

    #[test]
    fn a_word_counts_for_its_time_and_the_oldest_is_dropped_for_a_new_one() {
        let (mut memory, start) = (Memory::default(), Instant::now());
        let at = |seconds: u64| start + Duration::from_secs(seconds);
        memory.keep("a".into(), somebody("a"), Duration::from_secs(60), start);
        memory.keep("b".into(), nobody(), REFUSED, start);
        memory.keep("c".into(), somebody("c"), Duration::ZERO, start);
        assert_eq!(memory.recall("a", at(59)), Some(somebody("a")));
        assert_eq!((memory.recall("a", at(60)), memory.recall("c", start)), (None, None));
        assert_eq!((memory.recall("b", at(4)), memory.recall("b", at(5))), (Some(nobody()), None));

        for number in 0..MOST as u64 {
            let came = at(100) + Duration::from_millis(number);
            memory.keep(number.to_string(), somebody("a"), LONGEST, came);
            assert!(memory.somebody.words.len() <= MOST);
        }
        assert!(memory.recall("0", at(200)).is_some());
        memory.keep("new".into(), somebody("a"), LONGEST, at(200));
        assert_eq!((memory.recall("0", at(200)), memory.somebody.words.len()), (None, MOST));
        assert!(["1", "9999", "new"].iter().all(|kept| memory.recall(kept, at(200)).is_some()));
        // One that is kept again is as new as that, and in nobody's place.
        memory.keep("1".into(), somebody("b"), LONGEST, at(201));
        memory.keep("newer".into(), somebody("a"), LONGEST, at(202));
        assert_eq!((memory.recall("1", at(202)), memory.recall("2", at(202))), (Some(somebody("b")), None));
        assert!(memory.recall("3", at(202)).is_some());
    }

    /// Anybody can make up tokens, and would else make the service be asked again for everybody.
    #[test]
    fn tokens_of_nobody_push_nobody_out_of_the_memory() {
        let (mut memory, now) = (Memory::default(), Instant::now());
        memory.keep("a".into(), somebody("a"), LONGEST, now);
        for number in 0..=MOST {
            memory.keep(number.to_string(), nobody(), REFUSED, now);
        }
        assert_eq!(memory.recall("a", now), Some(somebody("a")));
        assert_eq!((memory.recall("0", now), memory.recall("1", now)), (None, Some(nobody())));
    }

    /// As of two questions for one token that were open at once.
    #[test]
    fn the_word_that_came_last_counts_whatever_the_one_before_said() {
        let now = Instant::now();
        let short = Duration::from_secs(1);
        for (first, last) in [(somebody("a"), nobody()), (nobody(), somebody("a")), (somebody("a"), somebody("b"))] {
            let mut memory = Memory::default();
            memory.keep("t".into(), first.clone(), LONGEST, now);
            memory.keep("t".into(), last.clone(), short, now);
            assert_eq!(memory.recall("t", now), Some(last));
            // Nor does the one before come back.
            assert_eq!(memory.recall("t", now + short), None);
            // One that counts for no time takes it away as well.
            memory.keep("t".into(), first, LONGEST, now);
            memory.keep("t".into(), somebody("c"), Duration::ZERO, now);
            assert_eq!(memory.recall("t", now), None);
        }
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
