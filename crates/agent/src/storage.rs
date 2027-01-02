//! What the agent asks of object storage, over the client in `ostro-blob`. The agent hands a task process presigned
//! URLs for what its attempt declared, and builds the reference it reports from what the store itself answers, never
//! from what the task says it wrote.
//!
//! An agent for a run on one machine can keep the objects as files instead (`OSTRO_LOCAL_STORAGE`): it hands out
//! `file:` URLs and asks the file system. What that does not give is in 0013.
//!
//! The secret is not spooled, and not passed to a task process (the runner host is started without the storage
//! settings). It stays in the agent's own environment, which the agent hides from other processes of its user on Linux;
//! another process that was given the same variables, such as an init, does not (see 0010).

use std::fs::{self, DirBuilder};
use std::io;
use std::os::unix::fs::DirBuilderExt as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use ostro_blob::{Answer, Fault, MOST_ANSWER, attempt_key, log_key, segment, sha256};
pub use ostro_blob::{Storage, VARIABLES};
use serde::{Deserialize, Serialize};
use tokio::time::sleep;

/// A request the store did not answer, or answered with 5xx, is tried again this many times in all, the pause
/// doubling from `FIRST_PAUSE`, each try bounded by the client's 5 s: at most about 29 s. A storage call has bounds
/// of its own, not the agent's preparing or start deadlines: it runs while the attempt is running and its lease is
/// renewed.
const TRIES: u32 = 5;
const FIRST_PAUSE: Duration = Duration::from_millis(250);

/// What the store says of an object.
#[derive(Debug, PartialEq)]
pub struct Stored {
    pub version_id: String,
    /// Without its quotes.
    pub etag: String,
    pub size: u64,
}

/// Why the store said nothing usable of an object.
#[derive(Debug, PartialEq)]
pub enum Unstored {
    /// Nothing is there: the task did not write it.
    Missing,
    /// Any other answer: the request holds nothing of the task's, so a 403 from a rotated key or a skewed clock, a 5xx
    /// after every try, no answer, or one without what a deployment must provide is the platform's.
    Unavailable(String),
}

/// Where an attempt's outputs and its log go: every segment of their keys but the last.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct Place {
    pub namespace: String,
    pub flow: String,
    pub run: i64,
    pub task: String,
    pub attempt: u32,
    /// The token's nonce: an attempt number repeats if the journal ever loses an acknowledged write, the nonce does
    /// not, and the reference is built from the newest version under the key, sound only if no other attempt can
    /// ever hold it.
    pub nonce: u64,
}

impl Place {
    /// `artifacts/{namespace}/{flow}/{run}/{task}/{attempt}-{nonce}/{output}`, each name percent-encoded so that it
    /// is one segment: none can add a segment or leave the prefix. A name that cannot be one is refused, never cleaned.
    pub fn key(&self, output: &str) -> Result<String, String> {
        let (attempt, output) = (format!("{}-{}", self.attempt, self.nonce), segment("output", output)?);
        attempt_key("artifacts", &self.namespace, &self.flow, self.run, &self.task, &attempt, &output)
    }

    /// `logs/{namespace}/{flow}/{run}/{task}/{attempt}/{name}`, encoded as `key`. Without the nonce, so that a reader
    /// finds it from what the journal and history say: a committed assignment always has a new attempt number.
    pub fn log(&self, name: &str) -> Result<String, String> {
        log_key(&self.namespace, &self.flow, self.run, &self.task, self.attempt, name)
    }
}

/// The store's answer, tried again while it does not answer or answers 5xx; the last error after every try.
/// Signed at `at`, the time of the agent's own clock, as its URLs are: every try within the bound is close to it.
async fn ask(
    storage: &Storage,
    method: &str,
    key: Option<&str>,
    query: &str,
    at: SystemTime,
) -> Result<Answer, String> {
    let mut pause = FIRST_PAUSE;
    let mut last = String::new();
    for tried in 1..=TRIES {
        match storage.request(method, key, query, Vec::new(), MOST_ANSWER, at).await {
            Ok(answer) if answer.status < 500 => return Ok(answer),
            Ok(answer) => last = format!("it answered {}", answer.status),
            Err(Fault::Refused(why) | Fault::Silent(why)) => last = why,
        }
        if tried < TRIES {
            sleep(pause).await;
            pause *= 2;
        }
    }
    Err(format!("{last} ({TRIES} tries)"))
}

/// What the agent alone asks of the store.
pub trait AgentStorage {
    /// The agent starts only on a store that keeps what it relies on. Without versions, an accepted reference could
    /// come to read other bytes. And only a 404 to `probe`, a key no one wrote, shows that the agent's keys tell a
    /// missing object from a forbidden one: without that (S3 answers 403 to a caller that may not list the bucket), an
    /// output a task never wrote would count as the platform's failure.
    async fn check(&self, probe: &str, at: SystemTime) -> Result<(), String>;

    /// An agent that runs published code starts only if it can read it. `probe` is a key under `code/` that no one
    /// wrote.
    async fn check_code(&self, probe: &str, at: SystemTime) -> Result<(), String>;

    /// The newest version of the object. Only the attempt that owns the key ever got a URL to write it.
    async fn stat(&self, key: &str, at: SystemTime) -> Result<Stored, Unstored>;
}

impl AgentStorage for Storage {
    async fn check(&self, probe: &str, at: SystemTime) -> Result<(), String> {
        let answer = ask(self, "GET", None, "versioning=", at).await.map_err(|error| {
            format!("cannot ask the store at OSTRO_S3_ENDPOINT about the bucket in OSTRO_S3_BUCKET: {error}")
        })?;
        if answer.status != 200 {
            return Err(format!("the store answered {} about the bucket in OSTRO_S3_BUCKET", answer.status));
        }
        if !String::from_utf8_lossy(&answer.body).contains("<Status>Enabled</Status>") {
            return Err("the bucket in OSTRO_S3_BUCKET does not have versioning enabled".into());
        }
        let answer = ask(self, "HEAD", Some(probe), "", at).await;
        match answer.map(|answer| answer.status) {
            Ok(404) => Ok(()),
            Ok(200..=299) => Err(format!("the key {probe} that no one wrote exists in the bucket in OSTRO_S3_BUCKET")),
            Ok(status) => Err(format!(
                "the store must answer 404 for a missing key, so that the keys in OSTRO_S3_KEY can tell a missing \
                 object from a forbidden one (allow them to list the bucket): for {probe}, it answered {status}"
            )),
            // An outage, not a permission: the versioning was just read.
            Err(error) => Err(format!("cannot ask the store about the key {probe}: {error}")),
        }
    }

    async fn check_code(&self, probe: &str, at: SystemTime) -> Result<(), String> {
        // Asked as code is.
        let answer = ask(self, "GET", Some(probe), "", at).await;
        match answer.map(|answer| answer.status) {
            Ok(404) => Ok(()),
            Ok(status) => Err(format!(
                "OSTRO_CODE: the store must answer 404 for code that nobody stored, so that the agent can fetch what is \
                 published: for {probe}, it answered {status} to the keys in OSTRO_S3_KEY (allow them to read code/ \
                 and to list the bucket)"
            )),
            Err(error) => Err(format!("OSTRO_CODE: cannot ask the store about the key {probe}: {error}")),
        }
    }

    async fn stat(&self, key: &str, at: SystemTime) -> Result<Stored, Unstored> {
        let answer = ask(self, "HEAD", Some(key), "", at).await.map_err(Unstored::Unavailable)?;
        // A 4xx is not tried again: what causes it (keys, clock, policy) does not change within seconds.
        match answer.status {
            200 => {}
            404 => return Err(Unstored::Missing),
            status => return Err(Unstored::Unavailable(format!("it answered {status}"))),
        }
        let header = |name: &str| answer.header(name);
        let lacks = |what: &str| Unstored::Unavailable(format!("the store answered without {what}"));
        // "null" is the version of an object written while versioning was off.
        let version_id =
            header("x-amz-version-id").filter(|v| !v.is_empty() && *v != "null").ok_or(lacks("a version"))?;
        let etag = header("etag").map(|etag| etag.trim_matches('"')).filter(|etag| !etag.is_empty());
        let etag = etag.ok_or(lacks("an ETag"))?;
        let size = header("content-length").and_then(|size| size.parse().ok()).ok_or(lacks("a size"))?;
        Ok(Stored { version_id: version_id.to_owned(), etag: etag.to_owned(), size })
    }
}

/// Where values by reference are.
#[derive(Debug)]
pub enum Objects {
    Bucket(Storage),
    /// For one agent on one machine: nothing of it is there for another.
    Directory(Directory),
}

impl Objects {
    /// A URL to write the object at `key` with.
    pub fn write_url(&self, key: &str, at: SystemTime) -> String {
        match self {
            Self::Bucket(storage) => storage.presign("PUT", key, None, at),
            Self::Directory(directory) => directory.write_url(key),
        }
    }

    /// A URL to read exactly `version` of the object at `key` with. `None` if `version` names none.
    pub fn read_url(&self, key: &str, version: &str, at: SystemTime) -> Option<String> {
        match self {
            Self::Bucket(storage) => (!version.is_empty()).then(|| storage.presign("GET", key, Some(version), at)),
            Self::Directory(directory) => directory.read_url(key, version),
        }
    }

    pub fn uri(&self, key: &str) -> String {
        match self {
            Self::Bucket(storage) => storage.uri(key),
            Self::Directory(_) => format!("{LOCAL}{key}"),
        }
    }

    /// The key of a URI that is of here, or what to say of one that is not.
    pub fn key_in<'a>(&self, uri: &'a str) -> Result<&'a str, &'static str> {
        match self {
            Self::Bucket(storage) => storage.key_in(uri).ok_or("is not in this agent's bucket"),
            Self::Directory(_) => {
                uri.strip_prefix(LOCAL).filter(|key| !key.is_empty()).ok_or("is not in this agent's local storage")
            }
        }
    }

    /// What is at `key`, which only the attempt that owns it ever got a URL to write.
    pub async fn stat(&self, key: &str, at: SystemTime) -> Result<Stored, Unstored> {
        match self {
            Self::Bucket(storage) => storage.stat(key, at).await,
            Self::Directory(directory) => directory.stat(key).await,
        }
    }
}

/// Begins the URI of an object in a [`Directory`].
const LOCAL: &str = "local://";

/// Objects as files, for an agent that runs without object storage. Written at `{hash}`, the SHA-256 of the key: a key
/// may be longer than a file's name. Once accepted, an object is `{hash}.{version}`, so that what the write URL still
/// writes afterwards is another file.
#[derive(Debug)]
pub struct Directory {
    path: PathBuf,
    /// Of `path`, with no slash at its end.
    url: String,
}

impl Directory {
    /// In `agent`, the agent's own directory.
    pub fn open(agent: &Path) -> Result<Self, String> {
        let path = agent.join("objects");
        // The one of an earlier agent serves too.
        let made = DirBuilder::new().recursive(true).mode(0o700).create(&path).and_then(|()| path.canonicalize());
        let path = made.map_err(|error| format!("cannot make the directory for values by reference: {error}"))?;
        let url = file_url(&path)?;
        Ok(Self { path, url })
    }

    fn write_url(&self, key: &str) -> String {
        format!("{}/{}", self.url, sha256(key.as_bytes()))
    }

    /// A version is part of a file's name, and the one in a reference is not this agent's word: only digits are taken.
    fn read_url(&self, key: &str, version: &str) -> Option<String> {
        let ours = !version.is_empty() && version.bytes().all(|byte| byte.is_ascii_digit());
        ours.then(|| format!("{}.{version}", self.write_url(key)))
    }

    /// Not on the agent's own threads, so that a disk that hangs holds up neither its loop nor the bound on this. The
    /// end of the agent does wait for such a call: whoever started it for one run ends it.
    async fn stat(&self, key: &str) -> Result<Stored, Unstored> {
        let written = self.path.join(sha256(key.as_bytes()));
        let accepted = tokio::task::spawn_blocking(move || accept(&written)).await;
        match accepted.unwrap_or_else(|error| Err(io::Error::other(error))) {
            Ok(Some(stored)) => Ok(stored),
            Ok(None) => Err(Unstored::Missing),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Err(Unstored::Missing),
            // By its kind alone: a path would show where the values are kept.
            Err(error) => Err(Unstored::Unavailable(error.kind().to_string())),
        }
    }
}

/// Gives the file at `written` the name of its version. `None` if something else than a file is there.
fn accept(written: &Path) -> io::Result<Option<Stored>> {
    let found = written.symlink_metadata()?;
    if !found.is_file() {
        return Ok(None);
    }
    // One from before the epoch, which only a task can have set, still gets a version.
    let modified = found.modified()?.duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default();
    let (version_id, size) = (modified.as_nanos().to_string(), found.len());
    fs::rename(written, written.with_extension(&version_id))?;
    Ok(Some(Stored { etag: format!("{version_id}-{size}"), version_id, size }))
}

/// `file://` and `path`, which is absolute, each of its parts encoded so that nothing in it ends the URL's path.
fn file_url(path: &Path) -> Result<String, String> {
    let path = path.to_str().ok_or("OSTRO_LOCAL_STORAGE: the path of OSTRO_AGENT_DIR is not UTF-8")?;
    let parts = path.split('/').filter(|part| !part.is_empty()).map(|part| segment("directory", part));
    Ok(format!("file:///{}", parts.collect::<Result<Vec<_>, _>>()?.join("/")))
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::os::unix::ffi::{OsStrExt as _, OsStringExt as _};
    use std::os::unix::fs::PermissionsExt as _;

    use ostro_blob::testing::{bucket, fetch, real, storage, store, with_secret};
    use ostro_blob::{LONGEST_KEY, URL_SECONDS};

    use super::*;

    fn place() -> Place {
        Place { namespace: "n".into(), flow: "f".into(), run: 4_294_967_297, task: "t".into(), attempt: 2, nonce: 77 }
    }

    /// The IR allows any text in these names. Each stays one segment of the key under `artifacts/`, encoded, or the
    /// key is refused: it is never cleaned into another name.
    #[test]
    fn a_key_keeps_every_name_in_its_own_segment_or_is_refused() {
        let key = |output: &str| place().key(output);
        assert_eq!(key("return").unwrap(), "artifacts/n/f/4294967297/t/2-77/return");
        assert_eq!(key("a/b").unwrap(), "artifacts/n/f/4294967297/t/2-77/a%2Fb");
        assert_eq!(key("../../x").unwrap(), "artifacts/n/f/4294967297/t/2-77/..%2F..%2Fx");
        assert_eq!(key("%2F").unwrap(), "artifacts/n/f/4294967297/t/2-77/%252F");
        assert_eq!(key("é ?#").unwrap(), "artifacts/n/f/4294967297/t/2-77/%C3%A9%20%3F%23");
        for bad in ["", ".", ".."] {
            assert!(key(bad).is_err(), "{bad:?} was taken");
            let mut place = place();
            place.task = bad.into();
            assert!(place.key("return").is_err(), "task {bad:?} was taken");
        }
        assert!(key(&"x".repeat(LONGEST_KEY)).is_err(), "a key the store refuses was made");
        // A log has the same encoding, and no nonce.
        assert_eq!(place().log("000000").unwrap(), "logs/n/f/4294967297/t/2/000000");
        let odd = Place { flow: "a/b".into(), task: "é %".into(), ..place() };
        assert_eq!(odd.log("end").unwrap(), "logs/n/a%2Fb/4294967297/%C3%A9%20%25/2/end");
        assert!(Place { task: "..".into(), ..place() }.log("end").is_err());
        // On the wire the path encodes the key once more: a `%` of the key is sent as `%25`.
        let url = storage("http://s").presign("GET", &key("a/b").unwrap(), None, SystemTime::now());
        let sent = "http://s/ostro-bucket/artifacts/n/f/4294967297/t/2-77/a%252Fb?";
        assert!(url.starts_with(sent), "{}", url.split('?').next().unwrap_or_default());
    }

    /// An agent's directory of the test's own, removed when it ends.
    struct Agents(PathBuf);

    impl Agents {
        fn new(name: &str) -> Self {
            let path = std::env::temp_dir().join(format!("ostro-objects-{name}-{}", std::process::id()));
            drop(std::fs::remove_dir_all(&path));
            std::fs::create_dir_all(&path).unwrap();
            Self(path.canonicalize().unwrap())
        }

        fn open(&self) -> Objects {
            Objects::Directory(Directory::open(&self.0).unwrap())
        }

        fn names(&self) -> Vec<String> {
            let entries = std::fs::read_dir(self.0.join("objects")).unwrap();
            let mut names: Vec<_> = entries.map(|entry| entry.unwrap().file_name().into_string().unwrap()).collect();
            names.sort();
            names
        }
    }

    impl Drop for Agents {
        fn drop(&mut self) {
            drop(std::fs::set_permissions(self.0.join("objects"), std::fs::Permissions::from_mode(0o700)));
            drop(std::fs::remove_dir_all(&self.0));
        }
    }

    /// The path a `file:` URL names, as whoever opens it reads it.
    fn opened(url: &str) -> PathBuf {
        let mut path = Vec::new();
        let mut bytes = url.strip_prefix("file://").unwrap().bytes();
        while let Some(byte) = bytes.next() {
            assert!(!matches!(byte, b'?' | b'#' | b' '), "it ends the path early: {url}");
            path.push(if byte == b'%' {
                let digits = [bytes.next().unwrap(), bytes.next().unwrap()];
                u8::from_str_radix(std::str::from_utf8(&digits).unwrap(), 16).unwrap()
            } else {
                byte
            });
        }
        PathBuf::from(OsString::from_vec(path))
    }

    /// Accepted, an object has a name of its own: what is written with the same URL afterwards is another object.
    #[tokio::test]
    async fn a_local_object_is_what_its_file_is() {
        let agents = Agents::new("what");
        let objects = agents.open();
        let mode = std::fs::metadata(agents.0.join("objects")).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700, "not its user's alone");
        let (key, now) = (place().key("a/b é%").unwrap(), SystemTime::now());
        let name = ostro_blob::sha256(key.as_bytes());
        let written = opened(&objects.write_url(&key, now));
        assert_eq!(written, agents.0.join("objects").join(&name));

        assert_eq!(objects.stat(&key, now).await, Err(Unstored::Missing), "never written");
        std::fs::create_dir(&written).unwrap();
        assert_eq!(objects.stat(&key, now).await, Err(Unstored::Missing), "a directory");
        std::fs::remove_dir(&written).unwrap();
        std::fs::write(agents.0.join("elsewhere"), "of another").unwrap();
        std::os::unix::fs::symlink(agents.0.join("elsewhere"), &written).unwrap();
        assert_eq!(objects.stat(&key, now).await, Err(Unstored::Missing), "a link");
        std::fs::remove_file(&written).unwrap();

        std::fs::write(&written, "first").unwrap();
        let modified = std::fs::metadata(&written).unwrap().modified().unwrap();
        let version = modified.duration_since(SystemTime::UNIX_EPOCH).unwrap().as_nanos().to_string();
        let stored = objects.stat(&key, now).await.unwrap();
        assert_eq!(stored, Stored { version_id: version.clone(), etag: format!("{version}-5"), size: 5 });
        assert_eq!(agents.names(), [format!("{name}.{version}")]);
        let accepted = opened(&objects.read_url(&key, &stored.version_id, now).unwrap());
        std::fs::write(&written, "second").unwrap();
        assert_eq!(std::fs::read(&accepted).unwrap(), b"first", "a later write changed what was accepted");
        // The next agent on the directory finds it.
        let accepted = opened(&agents.open().read_url(&key, &stored.version_id, now).unwrap());
        assert_eq!(std::fs::read(&accepted).unwrap(), b"first");
    }

    /// The platform's, told by its kind: a path would show where the agent keeps the values.
    #[tokio::test]
    async fn a_local_directory_that_cannot_be_used_is_the_platforms_and_tells_no_path() {
        let agents = Agents::new("shut");
        let objects = agents.open();
        let key = place().key("return").unwrap();
        std::fs::write(opened(&objects.write_url(&key, SystemTime::now())), "written").unwrap();
        // It cannot be looked at; then it can, but not renamed.
        for mode in [0o000, 0o500] {
            std::fs::set_permissions(agents.0.join("objects"), std::fs::Permissions::from_mode(mode)).unwrap();
            if mode == 0 && std::fs::read_dir(agents.0.join("objects")).is_ok() {
                eprintln!("SKIPPED: a directory without any permission can still be read here (root?)");
                return;
            }
            let refused = objects.stat(&key, SystemTime::now()).await;
            assert_eq!(refused, Err(Unstored::Unavailable("permission denied".into())), "{mode:o}");
        }
    }

    #[test]
    fn a_local_reference_leads_back_to_its_object_and_one_of_a_bucket_does_not() {
        let agents = Agents::new("uri");
        let (local, bucket) = (agents.open(), Objects::Bucket(storage("http://s")));
        let key = place().key("a/b").unwrap();
        assert_eq!(local.uri(&key), "local://artifacts/n/f/4294967297/t/2-77/a%2Fb");
        assert_eq!(local.key_in(&local.uri(&key)), Ok(key.as_str()));
        assert_eq!(bucket.uri(&key), "s3://ostro-bucket/artifacts/n/f/4294967297/t/2-77/a%2Fb");
        assert_eq!(bucket.key_in(&bucket.uri(&key)), Ok(key.as_str()));
        for uri in [bucket.uri(&key).as_str(), "local://", "local:/x", "file:///etc/hosts", "", key.as_str()] {
            assert_eq!(local.key_in(uri), Err("is not in this agent's local storage"), "{uri}");
        }
        for uri in [local.uri(&key).as_str(), "s3://another-bucket/k", "s3://ostro-bucket/"] {
            assert_eq!(bucket.key_in(uri), Err("is not in this agent's bucket"), "{uri}");
        }
    }

    /// A version becomes part of a file's name, so only what this agent can have given is one.
    #[test]
    fn a_local_version_is_digits_and_nothing_else() {
        let agents = Agents::new("version");
        let (local, bucket) = (agents.open(), Objects::Bucket(storage("http://s")));
        let read = |version: &str| local.read_url("k", version, SystemTime::now());
        let expected = agents.0.join("objects").join(format!("{}.17", ostro_blob::sha256(b"k")));
        assert_eq!(opened(&read("17").unwrap()), expected);
        for version in ["", "v7", "-7", "part", "7/../../lock", "7%2F", "\u{0667}"] {
            assert_eq!(read(version), None, "{version:?}");
        }
        assert!(bucket.read_url("k", "v7", SystemTime::now()).is_some(), "a store's version is any text");
        assert!(bucket.read_url("k", "", SystemTime::now()).is_none());
    }

    #[test]
    fn a_file_url_survives_a_directory_with_a_space_a_percent_a_question_mark_and_a_hash() {
        let agents = Agents::new("a %41?b#c é");
        let url = agents.open().write_url("k", SystemTime::now());
        assert!(url.starts_with("file:///") && url.contains("a%20%2541%3Fb%23c%20%C3%A9"), "{url}");
        assert_eq!(opened(&url), agents.0.join("objects").join(ostro_blob::sha256(b"k")));
        let refused = file_url(Path::new(std::ffi::OsStr::from_bytes(b"/a/\xff"))).unwrap_err();
        assert!(refused.contains("not UTF-8"), "{refused}");
    }

    /// No answer, or a 5xx after every try, is the platform's.
    #[tokio::test]
    async fn a_store_that_does_not_answer_or_answers_5xx_is_the_platforms() {
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", closed.local_addr().unwrap());
        drop(closed);
        let started = std::time::Instant::now();
        let unreachable = storage(&endpoint).stat("k", SystemTime::now()).await;
        assert!(
            matches!(unreachable, Err(Unstored::Unavailable(ref why)) if why.contains("5 tries")),
            "{unreachable:?}"
        );
        assert!(started.elapsed() >= Duration::from_millis(3750), "not tried again: {:?}", started.elapsed());

        let failing = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", failing.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = failing.accept().await.unwrap();
                let mut buffer = [0u8; 4096];
                drop(tokio::io::AsyncReadExt::read(&mut stream, &mut buffer).await);
                let answer = b"HTTP/1.1 503 Slow Down\r\ncontent-length: 0\r\n\r\n";
                drop(tokio::io::AsyncWriteExt::write_all(&mut stream, answer).await);
            }
        });
        let unavailable = storage(&endpoint).stat("k", SystemTime::now()).await;
        assert_eq!(unavailable, Err(Unstored::Unavailable("it answered 503 (5 tries)".into())));
    }

    const PROBE: &str = "artifacts/probe-6f1d0c";

    /// A store that answers, to `GET`, `get` and, to anything else, `other`.
    async fn answering(get: &'static str, other: &'static str) -> Storage {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage = storage(&format!("http://{}", listener.local_addr().unwrap()));
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buffer = [0u8; 4096];
                let read = tokio::io::AsyncReadExt::read(&mut stream, &mut buffer).await.unwrap_or(0);
                let answer = if buffer[..read].starts_with(b"GET ") { get } else { other };
                drop(tokio::io::AsyncWriteExt::write_all(&mut stream, answer.as_bytes()).await);
            }
        });
        storage
    }

    /// On S3 a key that may not list the bucket gets 403, not 404, for a missing object: an output never written would
    /// then be the platform's failure, so the agent does not start. The local store cannot be made to answer so with
    /// its own keys, so a fake one answers here.
    #[tokio::test]
    async fn the_agent_starts_only_where_a_missing_key_answers_404() {
        let versioned = "HTTP/1.1 200 OK\r\ncontent-length: 24\r\n\r\n<Status>Enabled</Status>";
        let forbidden = "HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\n\r\n";
        let error = answering(versioned, forbidden).await.check(PROBE, SystemTime::now()).await.unwrap_err();
        assert!(error.contains("must answer 404 for a missing key") && error.contains("it answered 403"), "{error}");
        let missing = "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n";
        answering(versioned, missing).await.check(PROBE, SystemTime::now()).await.unwrap();
        // A key no one wrote that is there: the bucket is not what the agent takes it for.
        let found = "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
        let error = answering(versioned, found).await.check(PROBE, SystemTime::now()).await.unwrap_err();
        assert!(error.contains("that no one wrote exists"), "{error}");
        // An outage after the versioning was read is no permission to grant.
        let down = "HTTP/1.1 503 Slow Down\r\ncontent-length: 0\r\n\r\n";
        let error = answering(versioned, down).await.check(PROBE, SystemTime::now()).await.unwrap_err();
        assert!(error.contains("cannot ask the store") && !error.contains("list the bucket"), "{error}");
    }

    /// A 403 there would look like an outage for as long as it lasts. The one that is no permission is told apart.
    #[tokio::test]
    async fn published_code_runs_only_where_a_missing_key_of_it_answers_404() {
        const PROBE: &str = "code/probe-6f1d0c";
        let unasked = "HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\n\r\n";
        for (answer, words) in [
            ("HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\n\r\n", Some("allow them to read code/")),
            ("HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n", Some("it answered 200")),
            ("HTTP/1.1 503 Slow Down\r\ncontent-length: 0\r\n\r\n", Some("cannot ask the store")),
            ("HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n", None),
        ] {
            let checked = answering(answer, unasked).await.check_code(PROBE, SystemTime::now()).await;
            match words {
                None => assert_eq!(checked, Ok(())),
                Some(words) => assert!(checked.as_ref().is_err_and(|why| why.contains(words)), "{checked:?}"),
            }
        }
        let Some(store) = store() else { return };
        real(&store, &bucket(&store, "codeprobe", true)).check_code(PROBE, SystemTime::now()).await.unwrap();
    }

    #[tokio::test]
    async fn the_agent_starts_only_on_a_versioned_bucket() {
        let Some(store) = store() else { return };
        let plain = bucket(&store, "plain", false);
        let error = real(&store, &plain).check(PROBE, SystemTime::now()).await.unwrap_err();
        assert!(error.contains("versioning"), "{error}");
        let versioned = bucket(&store, "versioned", true);
        // A fresh bucket answers 404 for a key no one wrote, which the agent needs.
        assert_eq!(real(&store, &versioned).stat(PROBE, SystemTime::now()).await, Err(Unstored::Missing));
        real(&store, &versioned).check(PROBE, SystemTime::now()).await.unwrap();
        let wrong = with_secret(&store, &versioned, "not-the-secret");
        let error = wrong.check(PROBE, SystemTime::now()).await.unwrap_err();
        assert!(error.contains("403"), "a wrong secret was taken: {error}");
    }

    /// A write URL is for one method on one key, for fifteen minutes; a read URL for one version. The store, not
    /// this test, is the judge of every signature here; the key holds a name that needs both encodings.
    #[tokio::test]
    async fn a_url_does_only_what_it_was_signed_for() {
        let Some(store) = store() else { return };
        let bucket = bucket(&store, "urls", true);
        let storage = real(&store, &bucket);
        let key = place().key("a/b é%").unwrap();
        let now = SystemTime::now();
        let put = storage.presign("PUT", &key, None, now);
        assert_eq!(fetch(&["-X", "PUT", "--data-binary", "first", &put]).0, 200, "the write URL does not work");
        let stored = storage.stat(&key, SystemTime::now()).await.unwrap();
        assert_eq!((stored.size, stored.etag.len()), (5, 32));
        assert_eq!(fetch(&["-X", "PUT", "--data-binary", "second", &put]).0, 200, "cannot overwrite");
        let newer = storage.stat(&key, SystemTime::now()).await.unwrap();
        assert_ne!(newer.version_id, stored.version_id);

        let other = put.replace("/t/2-77/", "/t/2-78/");
        assert_ne!(other, put);
        assert_eq!(fetch(&["-X", "PUT", "--data-binary", "x", &other]).0, 403, "a write URL wrote another key");
        assert_eq!(fetch(&[&put]).0, 403, "a write URL read");
        assert_eq!(fetch(&["-X", "DELETE", &put]).0, 403, "a write URL deleted");
        let old = storage.presign("PUT", &key, None, now - Duration::from_secs(URL_SECONDS + 60));
        assert_eq!(fetch(&["-X", "PUT", "--data-binary", "x", &old]).0, 403, "an expired write URL wrote");

        let read = storage.presign("GET", &key, Some(&stored.version_id), now);
        assert_eq!(fetch(&[&read]), (200, b"first".to_vec()), "the read URL does not read its version");
        let tampered = read.replace(&stored.version_id, &newer.version_id);
        assert_eq!(fetch(&[&tampered]).0, 403, "a read URL read a version it was not signed for");
        assert_eq!(fetch(&["-X", "PUT", "--data-binary", "x", &read]).0, 403, "a read URL wrote");
    }

    #[tokio::test]
    async fn an_output_never_written_is_missing() {
        let Some(store) = store() else { return };
        let bucket = bucket(&store, "missing", true);
        assert_eq!(
            real(&store, &bucket).stat(&place().key("return").unwrap(), SystemTime::now()).await,
            Err(Unstored::Missing)
        );
    }

    /// A store that refuses the agent's own keys, as after a rotation, answers 403: the platform's, never the task's.
    #[tokio::test]
    async fn a_store_that_refuses_the_agents_keys_is_the_platforms() {
        let Some(store) = store() else { return };
        let bucket = bucket(&store, "refusing", true);
        let key = place().key("return").unwrap();
        let url = real(&store, &bucket).presign("PUT", &key, None, SystemTime::now());
        assert_eq!(fetch(&["-X", "PUT", "--data-binary", "written", &url]).0, 200);
        let refused = with_secret(&store, &bucket, "not-the-secret").stat(&key, SystemTime::now()).await;
        assert_eq!(refused, Err(Unstored::Unavailable("it answered 403".into())));
        // Signed at the time it is given, the agent's clock: one an hour off is refused as a skewed clock would be.
        let skewed = real(&store, &bucket).stat(&key, SystemTime::now() - Duration::from_secs(3600)).await;
        assert_eq!(skewed, Err(Unstored::Unavailable("it answered 403".into())));
    }
}
