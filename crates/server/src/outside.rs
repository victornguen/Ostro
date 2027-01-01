//! Questions to a service of the deployment's own, asked over HTTP: the settings that say where it is, how many
//! questions may be open there, how long one may take, and what is remembered of the answers.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context, anyhow, ensure};
use ostro_http::Client;
use serde_json::Value as Json;
use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout, timeout_at};

use crate::identity::{encrypted, read};

/// How long a service has to answer.
pub const WITHIN: Duration = Duration::from_secs(3);
/// How many questions are open at a service at once: each has a connection, and callers can come in any number.
pub const MOST_OPEN: usize = 64;
/// How many words are remembered of each of the two kinds.
const MOST: usize = 10_000;

/// A word, and for how long it counts.
pub type Said<W> = (W, Duration);

/// What is particular to one service. `W` is its word on what it is asked.
pub struct About<W> {
    /// The setting that chooses it, with its value.
    pub chosen: &'static str,
    /// The names of the settings for its URL, for the file of the token to present there, and for allowing plain HTTP.
    pub settings: [&'static str; 3],
    /// What comes of plain HTTP.
    pub plainly: &'static str,
    /// What an answer of this status and body says, and for how long. An error repeats nothing of it.
    pub word: fn(u16, &[u8]) -> anyhow::Result<Said<W>>,
    /// Whether this word is remembered apart from the others, so that those of one kind push out none of the other.
    pub apart: fn(&W) -> bool,
}

/// The words that still count, by what was asked.
struct Memory<W>([Share<W>; 2]);

/// At most [`MOST`] words. The one that came first goes for a new one.
struct Share<W> {
    words: HashMap<String, Remembered<W>>,
    /// The keys in the order in which their words came.
    order: BTreeMap<u64, String>,
    came: u64,
}

struct Remembered<W> {
    word: W,
    came: u64,
    until: Instant,
}

impl<W> Default for Memory<W> {
    fn default() -> Self {
        Self([(); 2].map(|()| Share { words: HashMap::new(), order: BTreeMap::new(), came: 0 }))
    }
}

impl<W: Clone> Memory<W> {
    fn recall(&self, key: &str, now: Instant) -> Option<W> {
        let mut remembered = self.0.iter().filter_map(|share| share.words.get(key));
        remembered.find(|one| now < one.until).map(|one| one.word.clone())
    }

    /// In place of what was said to the same question before, in whichever of the two shares that was.
    fn keep(&mut self, apart: bool, key: String, word: W, counts: Duration, now: Instant) {
        for share in &mut self.0 {
            share.forget(&key);
        }
        if counts.is_zero() {
            return;
        }
        let [together, separate] = &mut self.0;
        let share = if apart { separate } else { together };
        share.came += 1;
        share.order.insert(share.came, key.clone());
        share.words.insert(key, Remembered { word, came: share.came, until: now + counts });
        if share.order.len() > MOST
            && let Some((_, oldest)) = share.order.pop_first()
        {
            share.words.remove(&oldest);
        }
    }
}

impl<W> Share<W> {
    fn forget(&mut self, key: &str) {
        if let Some(before) = self.words.remove(key) {
            self.order.remove(&before.came);
        }
    }
}

/// The questions that may be open at once.
pub struct Places {
    free: Semaphore,
    most: usize,
    /// Which questions these are, for the log.
    of: String,
    /// Whether a call was told that there is no place, and none has found one free since.
    full: AtomicBool,
}

impl Places {
    pub fn new(most: usize, of: String) -> Self {
        Self { free: Semaphore::new(most), most, of, full: false.into() }
    }

    fn none(&self) -> NoWord {
        let Self { most, of, .. } = self;
        let why = anyhow!("no place within 3 s that left time for an answer: {most} questions{of} are open");
        NoWord { why, busy: true, first: !self.full.swap(true, Relaxed) }
    }
}

/// That there was no answer in time, or none that can be read.
#[derive(Debug)]
pub struct NoWord {
    pub why: anyhow::Error,
    /// Whether it is for want of a place. That says nothing of the service.
    pub busy: bool,
    /// Whether it is the first such since the last answer, or since a call last found a place free. A word that was
    /// remembered is no answer.
    pub first: bool,
}

/// The one word in `file`, which the setting `name` names. An error repeats neither: a secret may have been put in the
/// place of its file's name.
pub async fn word_of(name: &'static str, file: &Path) -> anyhow::Result<String> {
    let text = timeout(WITHIN, read(file.to_owned())).await.context(name)?.context(name)?;
    let word = str::from_utf8(&text).unwrap_or_default().trim();
    let whole = !word.is_empty() && word.bytes().all(|byte| byte.is_ascii_graphic());
    ensure!(whole, "{name}: a token is one word of printable ASCII");
    Ok(word.to_owned())
}

/// A service that is asked.
pub struct Outside<W: 'static> {
    about: &'static About<W>,
    url: String,
    /// The file of the token that this server presents to the service.
    own_token: Option<PathBuf>,
    http: Client,
    /// Of all questions together.
    places: Places,
    memory: Mutex<Memory<W>>,
    /// Whether somebody was told that it does not answer, and no answer came since.
    silent: AtomicBool,
}

impl<W: Clone> Outside<W> {
    /// By the settings `get` gives.
    pub async fn from(
        about: &'static About<W>,
        get: impl Fn(&str) -> Option<String>,
        http: Client,
    ) -> anyhow::Result<Self> {
        let [address, token_file, plain] = about.settings;
        let url = get(address).with_context(|| format!("{} needs {address}", about.chosen))?;
        let allowed = get(plain).is_some_and(|plain| plain == "yes");
        encrypted(address, &url, allowed, plain, about.plainly)?;
        let own_token = get(token_file).map(PathBuf::from);
        let places = Places::new(MOST_OPEN, String::new());
        let service = Self { about, url, own_token, http, places, memory: Mutex::default(), silent: false.into() };
        // It is read again for every question. This is for whoever starts the server.
        service.authorization().await?;
        Ok(service)
    }

    /// What this server presents, if anything. An error does not repeat the file's name: that may be the token.
    async fn authorization(&self) -> anyhow::Result<Option<String>> {
        let [_, name, _] = self.about.settings;
        let Some(file) = &self.own_token else { return Ok(None) };
        Ok(Some(format!("Bearer {}", word_of(name, file).await?)))
    }

    fn recall(&self, key: &str) -> Option<W> {
        self.memory.lock().unwrap_or_else(PoisonError::into_inner).recall(key, Instant::now())
    }

    /// The service's word on this question, which `key` stands for. What is remembered counts without asking. The
    /// question needs one of the `own` places too, if there are such: those of the caller that it is about.
    pub async fn ask(&self, key: String, question: &Json, own: Option<&Places>) -> Result<W, NoWord> {
        if let Some(word) = self.recall(&key) {
            return Ok(word);
        }
        let until = Instant::now() + WITHIN;
        let (mut held, mut waited) = (vec![], None);
        // Its own first: a call that waits for one of these is to take none from other callers.
        for places in own.into_iter().chain([&self.places]) {
            // Nobody finds one so while others wait for one, so a flood is not logged again for each that gets through.
            if let Ok(place) = places.free.try_acquire() {
                places.full.store(false, Relaxed);
                held.push(place);
            } else {
                waited.get_or_insert(places);
                match timeout_at(until, places.free.acquire()).await {
                    Ok(Ok(place)) => held.push(place),
                    _ => return Err(places.none()),
                }
            }
            // Another call with the same question may have been answered while this one waited.
            if let Some(word) = self.recall(&key) {
                return Ok(word);
            }
        }
        let why = match (timeout_at(until, self.ask_now(key, question)).await, waited) {
            (Ok(Ok(word)), _) => return Ok(word),
            (Ok(Err(why)), _) => why,
            // The service did not have its 3 s.
            (Err(_), Some(places)) => return Err(places.none()),
            (Err(_), None) => anyhow!("no answer within 3 s"),
        };
        Err(NoWord { why, busy: false, first: !self.silent.swap(true, Relaxed) })
    }

    async fn ask_now(&self, key: String, question: &Json) -> anyhow::Result<W> {
        let authorization = self.authorization().await?;
        let headers: Vec<_> = authorization.iter().map(|own| ("authorization", own.as_str())).collect();
        let sent = Instant::now();
        let answer = self.http.post_json(&self.url, &headers, question).await?;
        let (word, counts) = (self.about.word)(answer.status, &answer.body)?;
        self.silent.store(false, Relaxed);
        // The service may have decided at any time since the question was sent.
        let left = counts.saturating_sub(sent.elapsed());
        // Before the places are given back, for whoever gets them.
        let mut memory = self.memory.lock().unwrap_or_else(PoisonError::into_inner);
        memory.keep((self.about.apart)(&word), key, word.clone(), left, Instant::now());
        Ok(word)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LONGEST: Duration = Duration::from_secs(300);
    const SHORT: Duration = Duration::from_secs(5);

    /// Those that begin with `no` are kept apart.
    fn keep(memory: &mut Memory<&'static str>, key: impl ToString, word: &'static str, counts: Duration, now: Instant) {
        memory.keep(word.starts_with("no"), key.to_string(), word, counts, now);
    }

    #[test]
    fn a_word_counts_for_its_time_and_the_oldest_is_dropped_for_a_new_one() {
        let (mut memory, start) = (Memory::default(), Instant::now());
        let at = |seconds: u64| start + Duration::from_secs(seconds);
        keep(&mut memory, "a", "a", Duration::from_secs(60), start);
        keep(&mut memory, "b", "nobody", SHORT, start);
        keep(&mut memory, "c", "c", Duration::ZERO, start);
        assert_eq!(memory.recall("a", at(59)), Some("a"));
        assert_eq!((memory.recall("a", at(60)), memory.recall("c", start)), (None, None));
        assert_eq!((memory.recall("b", at(4)), memory.recall("b", at(5))), (Some("nobody"), None));

        for number in 0..MOST as u64 {
            keep(&mut memory, number, "a", LONGEST, at(100) + Duration::from_millis(number));
            assert!(memory.0[0].words.len() <= MOST);
        }
        assert!(memory.recall("0", at(200)).is_some());
        keep(&mut memory, "new", "a", LONGEST, at(200));
        assert_eq!((memory.recall("0", at(200)), memory.0[0].words.len()), (None, MOST));
        assert!(["1", "9999", "new"].iter().all(|kept| memory.recall(kept, at(200)).is_some()));
        // One that is kept again is as new as that, and in nobody's place.
        keep(&mut memory, "1", "b", LONGEST, at(201));
        keep(&mut memory, "newer", "a", LONGEST, at(202));
        assert_eq!((memory.recall("1", at(202)), memory.recall("2", at(202))), (Some("b"), None));
        assert!(memory.recall("3", at(202)).is_some());
    }

    /// Anybody can make up tokens, and would else make the service be asked again for everybody.
    #[test]
    fn words_that_are_kept_apart_push_no_others_out_of_the_memory() {
        let (mut memory, now) = (Memory::default(), Instant::now());
        keep(&mut memory, "a", "a", LONGEST, now);
        for number in 0..=MOST {
            keep(&mut memory, number, "nobody", SHORT, now);
        }
        assert_eq!(memory.recall("a", now), Some("a"));
        assert_eq!((memory.recall("0", now), memory.recall("1", now)), (None, Some("nobody")));
    }

    /// As of two equal questions that were open at once.
    #[test]
    fn the_word_that_came_last_counts_whatever_the_one_before_said() {
        let now = Instant::now();
        let short = Duration::from_secs(1);
        for (first, last) in [("a", "nobody"), ("nobody", "a"), ("a", "b")] {
            let mut memory = Memory::default();
            keep(&mut memory, "t", first, LONGEST, now);
            keep(&mut memory, "t", last, short, now);
            assert_eq!(memory.recall("t", now), Some(last));
            // Nor does the one before come back.
            assert_eq!(memory.recall("t", now + short), None);
            // One that counts for no time takes it away as well.
            keep(&mut memory, "t", first, LONGEST, now);
            keep(&mut memory, "t", "c", Duration::ZERO, now);
            assert_eq!(memory.recall("t", now), None);
        }
    }

    static ABOUT: About<&str> = About {
        chosen: "",
        settings: ["URL", "TOKEN_FILE", "PLAIN"],
        plainly: "",
        word: |status, _| {
            ensure!(status == 200, "it answered {status}");
            Ok(("yes", Duration::ZERO))
        },
        apart: |_| false,
    };

    /// A flood that finds no place, or finds it too late, would else have the log say that a service that answers does
    /// not.
    #[tokio::test]
    async fn want_of_a_place_is_not_the_silence_of_the_service_and_each_is_told_once() {
        let url = crate::tests::service(|request: String| async move {
            if request.contains("never") {
                std::future::pending::<()>().await;
            }
            (if request.contains("good") { 200 } else { 500 }, String::new())
        })
        .await;
        let get = |name: &str| match name {
            "URL" => Some(url.clone()),
            "PLAIN" => Some("yes".into()),
            _ => None,
        };
        let service = Outside::from(&ABOUT, get, Client::new(None).unwrap()).await.unwrap();
        let own = Places::new(1, " about \"zoe\"".into());
        let ask_of = async |question: &str, own: Option<&Places>| {
            let said = service.ask(question.into(), &question.into(), own).await;
            said.map_err(|no| (no.busy, no.first, no.why.to_string()))
        };
        let ask = async |question: &str| ask_of(question, None).await;
        let silent = |first: bool, why: &str| Err((false, first, why.to_owned()));
        let busy = |first: bool, open: &str| {
            Err((true, first, format!("no place within 3 s that left time for an answer: {open} are open")))
        };
        let (all_open, one_open) = ("64 questions", "1 questions about \"zoe\"");

        // Nobody waits for real where the service is not to answer.
        tokio::time::pause();
        let all = service.places.free.acquire_many(MOST_OPEN as u32).await.unwrap();
        for first in [true, false] {
            assert_eq!(ask("good").await, busy(first, all_open));
        }
        // One that gets its place late has no answer to show for it, and that is still no silence.
        let late = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            drop(all);
        };
        assert_eq!(tokio::join!(ask("never"), late).0, busy(false, all_open));
        // The service's silence is told although the other was, and once until there is an answer.
        assert_eq!(ask("never").await, silent(true, "no answer within 3 s"));
        tokio::time::resume();
        assert_eq!(ask("bad").await, silent(false, "it answered 500"));
        assert_eq!(ask("good").await, Ok("yes"));
        assert_eq!(ask("bad").await, silent(true, "it answered 500"));
        // Places were free since.
        tokio::time::pause();
        let all = service.places.free.acquire_many(MOST_OPEN as u32).await.unwrap();
        assert_eq!(ask("good").await, busy(true, all_open));
        drop(all);

        // That others find a place changes nothing for one that has used up its own.
        let its_own = own.free.acquire().await.unwrap();
        for first in [true, false] {
            assert_eq!(ask_of("good", Some(&own)).await, busy(first, one_open));
            tokio::time::resume();
            assert_eq!(ask("good").await, Ok("yes"));
            tokio::time::pause();
        }
        // The answer to the same question, which came meanwhile, is taken without one of the 64.
        let _all = service.places.free.acquire_many(MOST_OPEN as u32).await.unwrap();
        let answered = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            keep(&mut service.memory.lock().unwrap(), "good", "yes", LONGEST, Instant::now());
            drop(its_own);
        };
        assert_eq!(tokio::join!(ask_of("good", Some(&own)), answered).0, Ok("yes"));
    }
}
