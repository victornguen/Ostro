//! Object storage, spoken by hand: AWS Signature Version 4 over plain HTTP, path-style (`{endpoint}/{bucket}/{key}`).
//! The agent hands a task process presigned URLs for what its attempt declared, and builds the reference it reports
//! from what the store itself answers, never from what the task says it wrote.
//!
//! The secret leaves this module only as signatures: it is not logged, not printed by `Debug`, not spooled, and not
//! passed to a task process (the runner host is started without the storage settings). It stays in the agent's own
//! environment, though, which a task of the agent's user can read on Linux (see 0013).

use std::fmt;
use std::time::{Duration, SystemTime};

use hmac::{Hmac, KeyInit, Mac};
use http_body_util::{BodyExt, Empty, Limited};
use hyper::body::Bytes;
use hyper::{Method, Request};
use hyper_util::rt::TokioIo;
use sha2::{Digest, Sha256};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};

/// Every storage setting: all of them or none.
pub const VARIABLES: [&str; 5] =
    ["OSTRO_S3_ENDPOINT", "OSTRO_S3_BUCKET", "OSTRO_S3_REGION", "OSTRO_S3_KEY", "OSTRO_S3_SECRET"];
/// How long a handed-out URL works: one is asked for when it is used.
pub const URL_SECONDS: u64 = 15 * 60;
/// The longest object key a store takes.
const LONGEST_KEY: usize = 1024;
/// A request the store did not answer, or answered with 5xx, is tried again this many times in all, the pause
/// doubling from `FIRST_PAUSE`, each try bounded by `REQUEST_TIMEOUT`: at most about 29 s. A storage call has
/// bounds of its own, not the agent's preparing or start deadlines: it runs while the attempt is running and its
/// lease is renewed.
const TRIES: u32 = 5;
const FIRST_PAUSE: Duration = Duration::from_millis(250);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// The store's answers the agent reads are a few headers or a short XML document.
const MOST_BODY: usize = 64 * 1024;

/// Prints nothing of what it holds.
struct Hidden(String);

impl fmt::Debug for Hidden {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("<hidden>")
    }
}

#[derive(Debug)]
pub struct Storage {
    /// `host` or `host:port`, as the `Host` header carries it and the signature covers it.
    host: String,
    /// What to connect to: the host with its port.
    address: String,
    bucket: String,
    region: String,
    key: Hidden,
    secret: Hidden,
}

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

/// Where an attempt's outputs go: every segment of their keys but the output's name.
#[derive(Debug, Default, Clone)]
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
        let segments = [
            segment("namespace", &self.namespace)?,
            segment("flow", &self.flow)?,
            self.run.to_string(),
            segment("task", &self.task)?,
            format!("{}-{}", self.attempt, self.nonce),
            segment("output", output)?,
        ];
        let key = format!("artifacts/{}", segments.join("/"));
        if key.len() > LONGEST_KEY {
            return Err(format!("its storage key would be longer than {LONGEST_KEY} bytes"));
        }
        Ok(key)
    }
}

/// Empty, `.` and `..` mean something else in a path, encoded or not.
fn segment(what: &str, name: &str) -> Result<String, String> {
    if name.is_empty() || name == "." || name == ".." {
        return Err(format!("the {what} name {name:?} cannot be a segment of a storage key"));
    }
    Ok(encode(name, false))
}

/// Percent-encodes every byte but the unreserved ones (and `/` if `slash`), as Signature Version 4 encodes.
fn encode(text: &str, slash: bool) -> String {
    let mut encoded = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') || (slash && byte == b'/') {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn sha256(data: &[u8]) -> String {
    hex(&Sha256::digest(data))
}

fn hmac(key: &[u8], data: &str) -> Vec<u8> {
    // HMAC takes a key of any length, so this never fails; if it did, the signature would be wrong and the store
    // would refuse it.
    let Ok(mut mac) = <Hmac<Sha256> as KeyInit>::new_from_slice(key) else { return Vec::new() };
    mac.update(data.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

/// The day and the time of `at`, in UTC, as the signature names them.
fn times(at: SystemTime) -> (String, String) {
    let seconds = at.duration_since(SystemTime::UNIX_EPOCH).map_or(0, |since| since.as_secs());
    let at = jiff::Timestamp::from_second(i64::try_from(seconds).unwrap_or(0)).unwrap_or(jiff::Timestamp::UNIX_EPOCH);
    (at.strftime("%Y%m%d").to_string(), at.strftime("%Y%m%dT%H%M%SZ").to_string())
}

/// Sorted by name, names and values encoded.
fn canonical_query(mut pairs: Vec<(&str, String)>) -> String {
    pairs.sort();
    let pairs = pairs.into_iter().map(|(name, value)| format!("{}={}", encode(name, false), encode(&value, false)));
    pairs.collect::<Vec<_>>().join("&")
}

impl Storage {
    /// From the settings `get` gives, all five or none. An error names a setting, never its value.
    pub fn from(get: impl Fn(&str) -> Option<String>) -> Result<Option<Self>, String> {
        let values: Vec<Option<String>> = VARIABLES.iter().map(|name| get(name).filter(|v| !v.is_empty())).collect();
        if values.iter().all(Option::is_none) {
            return Ok(None);
        }
        let missing: Vec<&str> = VARIABLES.iter().zip(&values).filter(|(_, v)| v.is_none()).map(|(n, _)| *n).collect();
        let [Some(endpoint), Some(bucket), Some(region), Some(key), Some(secret)] =
            <[_; 5]>::try_from(values).map_err(|_| "five storage settings".to_owned())?
        else {
            return Err(format!("set every storage setting or none: {} missing", missing.join(", ")));
        };
        // ponytail: plain HTTP only, as the prototype runs next to its store; TLS to a real service is left to the
        // deployment (a proxy), or a TLS connector here.
        let host = endpoint.strip_prefix("http://").map(|rest| rest.strip_suffix('/').unwrap_or(rest));
        let host = host.filter(|host| !host.is_empty() && !host.contains(['/', '?', '#', '@', ' ']));
        let host = host.ok_or("OSTRO_S3_ENDPOINT must be http://HOST or http://HOST:PORT (TLS is not built)")?;
        let bucket_ok = (3..=63).contains(&bucket.len())
            && bucket.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"-.".contains(&byte));
        if !bucket_ok {
            return Err("OSTRO_S3_BUCKET must be a bucket name: 3 to 63 lowercase letters, digits, `-` or `.`".into());
        }
        let port = host.rsplit_once(':').map(|(_, port)| port).filter(|port| !port.contains(']'));
        // The signature covers the `Host` header as written here, and the client of the tasks writes the port as a
        // number and leaves out the default one: any other spelling of the port fails every URL it is given.
        if port.is_some_and(|port| port.parse::<u16>().ok().filter(|n| *n != 80 && n.to_string() == port).is_none()) {
            return Err("OSTRO_S3_ENDPOINT must leave out the default port 80 (http://HOST) and write any other as a \
                        plain number: tasks' requests write the port that way, so a signature over another spelling \
                        never matches"
                .into());
        }
        let address = if port.is_some() { host.to_owned() } else { format!("{host}:80") };
        Ok(Some(Self { host: host.to_owned(), address, bucket, region, key: Hidden(key), secret: Hidden(secret) }))
    }

    /// `s3://{bucket}/{key}`.
    pub fn uri(&self, key: &str) -> String {
        format!("s3://{}/{key}", self.bucket)
    }

    /// The key of a URI in this agent's bucket.
    pub fn key_in<'a>(&self, uri: &'a str) -> Option<&'a str> {
        uri.strip_prefix("s3://")?.strip_prefix(self.bucket.as_str())?.strip_prefix('/').filter(|key| !key.is_empty())
    }

    /// The path of the object (or of the bucket, for no key), encoded once.
    fn path(&self, key: Option<&str>) -> String {
        match key {
            Some(key) => format!("/{}/{}", encode(&self.bucket, false), encode(key, true)),
            None => format!("/{}", encode(&self.bucket, false)),
        }
    }

    fn signature(&self, day: &str, time: &str, scope: &str, canonical: &str) -> String {
        let to_sign = format!("AWS4-HMAC-SHA256\n{time}\n{scope}\n{}", sha256(canonical.as_bytes()));
        let mut key = hmac(format!("AWS4{}", self.secret.0).as_bytes(), day);
        for part in [self.region.as_str(), "s3", "aws4_request"] {
            key = hmac(&key, part);
        }
        hex(&hmac(&key, &to_sign))
    }

    /// A URL that lets whoever holds it make one kind of request (`PUT` or `GET`) of one object, for
    /// `URL_SECONDS` from `at`; of the version `version` only, when one is given.
    pub fn presign(&self, method: &str, key: &str, version: Option<&str>, at: SystemTime) -> String {
        self.presigned(method, &self.path(Some(key)), version, at, URL_SECONDS)
    }

    fn presigned(&self, method: &str, path: &str, version: Option<&str>, at: SystemTime, seconds: u64) -> String {
        let (day, time) = times(at);
        let scope = format!("{day}/{}/s3/aws4_request", self.region);
        let mut pairs = vec![
            ("X-Amz-Algorithm", "AWS4-HMAC-SHA256".to_owned()),
            ("X-Amz-Credential", format!("{}/{scope}", self.key.0)),
            ("X-Amz-Date", time.clone()),
            ("X-Amz-Expires", seconds.to_string()),
            ("X-Amz-SignedHeaders", "host".to_owned()),
        ];
        pairs.extend(version.map(|version| ("versionId", version.to_owned())));
        let query = canonical_query(pairs);
        let canonical = format!("{method}\n{path}\n{query}\nhost:{}\n\nhost\nUNSIGNED-PAYLOAD", self.host);
        let signature = self.signature(&day, &time, &scope, &canonical);
        format!("http://{}{path}?{query}&X-Amz-Signature={signature}", self.host)
    }

    /// The headers that sign a request without a body, the agent's own.
    fn signed(&self, method: &Method, path: &str, query: &str, at: SystemTime) -> [(&'static str, String); 3] {
        let (day, time) = times(at);
        let scope = format!("{day}/{}/s3/aws4_request", self.region);
        let empty = sha256(b"");
        let names = "host;x-amz-content-sha256;x-amz-date";
        let headers = format!("host:{}\nx-amz-content-sha256:{empty}\nx-amz-date:{time}\n", self.host);
        let canonical = format!("{method}\n{path}\n{query}\n{headers}\n{names}\n{empty}");
        let signature = self.signature(&day, &time, &scope, &canonical);
        let credential = format!("{}/{scope}", self.key.0);
        let authorization =
            format!("AWS4-HMAC-SHA256 Credential={credential}, SignedHeaders={names}, Signature={signature}");
        [("x-amz-content-sha256", empty), ("x-amz-date", time), ("authorization", authorization)]
    }

    /// One request, signed at `at`, with no body. An error is the transport's: nothing was answered.
    async fn send(&self, method: Method, path: &str, query: &str, at: SystemTime) -> Result<Answer, String> {
        let headers = self.signed(&method, path, query, at);
        let target = if query.is_empty() { path.to_owned() } else { format!("{path}?{query}") };
        let exchange = async {
            let stream = TcpStream::connect(self.address.as_str()).await.map_err(|error| error.to_string())?;
            let (mut sender, connection) =
                hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.map_err(|error| error.to_string())?;
            let driving = tokio::spawn(connection);
            let mut request = Request::builder().method(method).uri(target).header("host", &self.host);
            for (name, value) in headers {
                request = request.header(name, value);
            }
            let request = request.body(Empty::<Bytes>::new()).map_err(|error| error.to_string())?;
            let response = sender.send_request(request).await.map_err(|error| error.to_string())?;
            let (parts, body) = response.into_parts();
            let body = Limited::new(body, MOST_BODY).collect().await.map_err(|error| error.to_string())?.to_bytes();
            driving.abort();
            Ok(Answer { status: parts.status.as_u16(), headers: parts.headers, body: body.to_vec() })
        };
        timeout(REQUEST_TIMEOUT, exchange).await.unwrap_or_else(|_| Err("no answer in time".into()))
    }

    /// The store's answer, tried again while it does not answer or answers 5xx; the last error after every try.
    /// Signed at `at`, the time of the agent's own clock, as its URLs are: every try within the bound is close to it.
    async fn ask(&self, method: Method, path: &str, query: &str, at: SystemTime) -> Result<Answer, String> {
        let mut pause = FIRST_PAUSE;
        let mut last = String::new();
        for tried in 1..=TRIES {
            match self.send(method.clone(), path, query, at).await {
                Ok(answer) if answer.status < 500 => return Ok(answer),
                Ok(answer) => last = format!("it answered {}", answer.status),
                Err(error) => last = error,
            }
            if tried < TRIES {
                sleep(pause).await;
                pause *= 2;
            }
        }
        Err(format!("{last} ({TRIES} tries)"))
    }

    /// The agent starts only on a store that keeps what it relies on. Without versions, an accepted reference could
    /// come to read other bytes. And only a 404 to `probe`, a key no one wrote, shows that the agent's keys tell a
    /// missing object from a forbidden one: without that (S3 answers 403 to a caller that may not list the bucket), an
    /// output a task never wrote would count as the platform's failure.
    pub async fn check(&self, probe: &str, at: SystemTime) -> Result<(), String> {
        let answer = self.ask(Method::GET, &self.path(None), "versioning=", at).await.map_err(|error| {
            format!("cannot ask the store at OSTRO_S3_ENDPOINT about the bucket in OSTRO_S3_BUCKET: {error}")
        })?;
        if answer.status != 200 {
            return Err(format!("the store answered {} about the bucket in OSTRO_S3_BUCKET", answer.status));
        }
        if !String::from_utf8_lossy(&answer.body).contains("<Status>Enabled</Status>") {
            return Err("the bucket in OSTRO_S3_BUCKET does not have versioning enabled".into());
        }
        let answer = self.ask(Method::HEAD, &self.path(Some(probe)), "", at).await;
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

    /// The newest version of the object. Only the attempt that owns the key ever got a URL to write it.
    pub async fn stat(&self, key: &str, at: SystemTime) -> Result<Stored, Unstored> {
        let answer = self.ask(Method::HEAD, &self.path(Some(key)), "", at).await.map_err(Unstored::Unavailable)?;
        // A 4xx is not tried again: what causes it (keys, clock, policy) does not change within seconds.
        match answer.status {
            200 => {}
            404 => return Err(Unstored::Missing),
            status => return Err(Unstored::Unavailable(format!("it answered {status}"))),
        }
        let header = |name: &str| answer.headers.get(name).and_then(|value| value.to_str().ok());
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

struct Answer {
    status: u16,
    headers: hyper::HeaderMap,
    body: Vec<u8>,
}

#[cfg(test)]
pub mod tests {
    use super::*;

    fn settings(endpoint: &str, key: &str, secret: &str) -> impl Fn(&str) -> Option<String> {
        let values = [endpoint, "ostro-bucket", "us-east-1", key, secret].map(str::to_owned);
        move |name| VARIABLES.iter().position(|known| *known == name).map(|n| values[n].clone())
    }

    fn storage(endpoint: &str) -> Storage {
        Storage::from(settings(endpoint, "test-key", "test-secret-value")).unwrap().unwrap()
    }

    /// The local store of the test kit, or `None` after saying why. Fails when `CI` is set: a skipped suite would
    /// show as a pass there.
    pub fn store() -> Option<(String, String, String)> {
        let found = ["OSTRO_TEST_S3", "OSTRO_TEST_S3_KEY", "OSTRO_TEST_S3_SECRET"].map(|name| std::env::var(name).ok());
        if let [Some(endpoint), Some(key), Some(secret)] = found {
            return Some((endpoint, key, secret));
        }
        eprintln!("SKIPPED: OSTRO_TEST_S3, OSTRO_TEST_S3_KEY and OSTRO_TEST_S3_SECRET are not set");
        assert!(std::env::var_os("CI").is_none(), "SKIPPED: the store is not set (and CI is set, so the suite fails)");
        None
    }

    /// `curl` with its own Signature Version 4, so that the store is set up by a client that is not under test.
    fn curl(store: &(String, String, String), args: &[&str]) -> (u16, Vec<u8>) {
        let user = format!("{}:{}", store.1, store.2);
        let mut command = std::process::Command::new("curl");
        command.args(["-s", "--path-as-is", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user", &user]);
        // Some curl versions do not send it and the store refuses the request: seen to work with curl 8.7.1 and 7.88.1.
        command.args(["-H", "x-amz-content-sha256: UNSIGNED-PAYLOAD"]);
        let output = command.args(["-w", "\n%{http_code}"]).args(args).output().unwrap();
        plain_answer(output)
    }

    /// `curl` as a task would use a handed-out URL: nothing but the URL.
    pub fn fetch(args: &[&str]) -> (u16, Vec<u8>) {
        let output =
            std::process::Command::new("curl").args(["-s", "--path-as-is", "-w", "\n%{http_code}"]).args(args).output();
        plain_answer(output.unwrap())
    }

    fn plain_answer(output: std::process::Output) -> (u16, Vec<u8>) {
        assert!(output.status.success(), "curl failed: {}", String::from_utf8_lossy(&output.stderr));
        let mut body = output.stdout;
        let at = body.iter().rposition(|byte| *byte == b'\n').unwrap();
        let status = String::from_utf8(body.split_off(at)).unwrap().trim().parse().unwrap();
        (status, body)
    }

    /// A bucket of the test's own, with versioning when asked.
    pub fn bucket(store: &(String, String, String), name: &str, versioned: bool) -> String {
        let nanos = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_nanos() % 1_000_000_000;
        let bucket = format!("ostro-{name}-{}-{nanos}", std::process::id());
        let (status, _) = curl(store, &["-X", "PUT", &format!("{}/{bucket}", store.0)]);
        assert_eq!(status, 200, "cannot create the bucket {bucket}");
        if versioned {
            let body = r#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>"#;
            // `versioning=`: curl 7.88.1 signs a query key that has no `=` differently from the store.
            let (status, _) =
                curl(store, &["-X", "PUT", "--data-binary", body, &format!("{}/{bucket}?versioning=", store.0)]);
            assert_eq!(status, 200, "cannot enable versioning");
        }
        bucket
    }

    pub fn real(store: &(String, String, String), bucket: &str) -> Storage {
        with_secret(store, bucket, &store.2)
    }

    fn with_secret(store: &(String, String, String), bucket: &str, secret: &str) -> Storage {
        let values = [store.0.as_str(), bucket, "us-east-1", &store.1, secret].map(str::to_owned);
        Storage::from(move |name| VARIABLES.iter().position(|known| *known == name).map(|n| values[n].clone()))
            .unwrap()
            .unwrap()
    }

    fn place() -> Place {
        Place { namespace: "n".into(), flow: "f".into(), run: 4_294_967_297, task: "t".into(), attempt: 2, nonce: 77 }
    }

    #[test]
    fn settings_come_all_or_none_and_an_error_names_no_value() {
        assert!(Storage::from(|_| None).unwrap().is_none());
        let secret = "s3cr3t-of-the-test";
        let partial = Storage::from(|name| (name == "OSTRO_S3_SECRET").then(|| secret.to_owned())).unwrap_err();
        assert!(partial.contains("OSTRO_S3_ENDPOINT") && !partial.contains(secret), "{partial}");
        for endpoint in ["https://store:9000", "store:9000", "http://", "http://a/b", "http://u@a"] {
            let error = Storage::from(settings(endpoint, "k", secret)).unwrap_err();
            assert_eq!(error, "OSTRO_S3_ENDPOINT must be http://HOST or http://HOST:PORT (TLS is not built)");
        }
        let store = storage("http://127.0.0.1:9100/");
        assert_eq!((store.host.as_str(), store.address.as_str()), ("127.0.0.1:9100", "127.0.0.1:9100"));
        assert_eq!(storage("http://store").address, "store:80");
        assert_eq!(storage("http://[::1]:9000").host, "[::1]:9000");
        assert_eq!(storage("http://[::1]").address, "[::1]:80");
    }

    /// Python's `http.client`, which tasks use, sends `Host: store` for `http://store:80`, `:080` and `:`, and
    /// `Host: store:9000` for `:09000` (checked on Python 3.12): the agent would sign another `Host`.
    #[test]
    fn an_endpoint_whose_port_tasks_would_write_otherwise_is_refused() {
        for endpoint in
            ["http://store:80", "http://store:080", "http://store:", "http://store:09000", "http://[::1]:80"]
        {
            let error = Storage::from(settings(endpoint, "k", "s")).unwrap_err();
            assert!(error.starts_with("OSTRO_S3_ENDPOINT must leave out the default port 80"), "{endpoint}: {error}");
        }
    }

    #[test]
    fn the_settings_print_no_key_and_no_secret() {
        let store = storage("http://127.0.0.1:9100");
        let printed = format!("{store:?} {store:#?}");
        assert!(printed.contains("ostro-bucket"), "{printed}");
        assert!(!printed.contains("test-secret-value") && !printed.contains("test-key"), "{printed}");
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
        // On the wire the path encodes the key once more: a `%` of the key is sent as `%25`.
        let path = storage("http://s").path(Some(&key("a/b").unwrap()));
        assert_eq!(path, "/ostro-bucket/artifacts/n/f/4294967297/t/2-77/a%252Fb");
    }

    #[test]
    fn dates_are_written_in_utc() {
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_369_353_600);
        assert_eq!(times(at), ("20130524".to_owned(), "20130524T000000Z".to_owned()));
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
