//! Object storage, spoken by hand: AWS Signature Version 4 over plain HTTP, path-style (`{endpoint}/{bucket}/{key}`).
//!
//! The secret leaves this crate only as signatures: it is not logged and not printed by `Debug`. Nothing here logs a
//! presigned URL, and no error holds a key, a secret or a URL.

use std::fmt;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

use hmac::{Hmac, KeyInit, Mac};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::Bytes;
use hyper::client::conn::http1::{SendRequest, handshake};
use hyper::{Method, Request};
use hyper_util::rt::TokioIo;
use sha2::{Digest, Sha256};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};

#[cfg(any(test, feature = "testing"))]
pub mod testing;

/// Every storage setting: all of them or none.
pub const VARIABLES: [&str; 5] =
    ["OSTRO_S3_ENDPOINT", "OSTRO_S3_BUCKET", "OSTRO_S3_REGION", "OSTRO_S3_KEY", "OSTRO_S3_SECRET"];
/// How long a handed-out URL works: one is asked for when it is used.
pub const URL_SECONDS: u64 = 15 * 60;
/// What an answer that is no object may hold: a few headers or a short XML document.
pub const MOST_ANSWER: usize = 64 * 1024;
/// One request is bounded by this, the connect and a second try on another connection included.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// At most this many connections that no request uses are kept.
pub const MOST_IDLE: usize = 8;
/// Nor is one used that no request has used for this long: the store, or what is between, may have dropped it.
const LONGEST_IDLE: Duration = Duration::from_secs(10);
/// Once an answer is read, how long its connection has to be ready for the next request. It takes a moment, but for an
/// answer that came before the store had read all of the request.
const READY: Duration = Duration::from_millis(50);
/// The longest object key a store takes.
pub const LONGEST_KEY: usize = 1024;
/// The name of the object that says how an attempt's log ended.
pub const LOG_END: &str = "end";
/// The most bytes of one chunk of a log. The agent ends one at a line's end if there is one in it.
pub const LOG_CHUNK: u64 = 256 * 1024;
/// The most bytes kept of one attempt's log, before the line that says that there was more. `console.proto`, the
/// console's words for a log that was cut and ADR 0019 name the size by hand.
pub const MOST_LOG_BYTES: u64 = 16 * 1024 * 1024;

/// The most bytes of a flow's packed code: it has to cross in one request, which is bounded by `REQUEST_TIMEOUT`.
pub const MOST_CODE_BYTES: usize = 8 * 1024 * 1024;

/// Why a request gave nothing usable. Neither holds a key, a secret or a URL.
#[derive(Debug, PartialEq, thiserror::Error)]
pub enum Fault {
    /// The store answered, with an error or with more than was asked for.
    #[error("the store refused: {0}")]
    Refused(String),
    /// No whole answer came within the client's limit.
    #[error("the store did not answer: {0}")]
    Silent(String),
}

/// The fault of an answer over `limit`, for a caller that must tell it from the store's own refusals.
pub fn longer_than(limit: usize) -> Fault {
    Fault::Refused(format!("the answer is longer than {limit} bytes"))
}

fn silent(error: impl fmt::Display) -> Fault {
    Fault::Silent(error.to_string())
}

/// The status alone: the document that comes with it can repeat the access key.
fn refused(status: u16) -> Fault {
    Fault::Refused(format!("it answered {status}"))
}

/// What the store answered.
pub struct Answer {
    pub status: u16,
    pub body: Vec<u8>,
    headers: hyper::HeaderMap,
}

/// The status and sizes alone: an error's document, and a header, can repeat the access key.
impl fmt::Debug for Answer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut printed = formatter.debug_struct("Answer");
        printed.field("status", &self.status).field("body_bytes", &self.body.len());
        printed.field("headers", &self.headers.len()).finish()
    }
}

impl Answer {
    /// The header `name`, if it is there and is text.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|value| value.to_str().ok())
    }
}

/// Prints nothing of what it holds.
#[derive(Clone)]
struct Hidden(String);

impl fmt::Debug for Hidden {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("<hidden>")
    }
}

/// One to the store, used by one request at a time.
#[derive(Debug)]
struct Connection {
    sender: SendRequest<Full<Bytes>>,
    driving: JoinHandle<hyper::Result<()>>,
}

/// It closes with this, whatever it is in the middle of.
impl Drop for Connection {
    fn drop(&mut self) {
        self.driving.abort();
    }
}

/// The client. Requests use each other's connections one after another, so that many requests do not use up the
/// machine's local ports, of which each closed connection holds one for a while.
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
    /// The connections that wait for a request, with when the latest one of each ended, in that order.
    idle: Mutex<Vec<(Connection, Instant)>>,
}

/// `name` as one segment of a key, percent-encoded. Empty, `.` and `..` mean something else in a path, encoded or
/// not: they are refused, named as a `kind`, never cleaned.
pub fn segment(kind: &str, name: &str) -> Result<String, String> {
    if name.is_empty() || name == "." || name == ".." {
        return Err(format!("the {kind} name {name:?} cannot be a segment of a storage key"));
    }
    Ok(encode(name, false))
}

/// `{root}/{namespace}/{flow}/{run}/{task}/{attempt}/{last}`, where an object of an attempt is. Each of the three names
/// is one [`segment`]; `root`, `attempt` and `last` are taken as they are. A name that cannot be a segment is refused,
/// never cleaned, as is a key that the store would not take.
pub fn attempt_key(
    root: &str,
    namespace: &str,
    flow: &str,
    run: i64,
    task: &str,
    attempt: &str,
    last: &str,
) -> Result<String, String> {
    let namespace = segment("namespace", namespace)?;
    let (flow, task) = (segment("flow", flow)?, segment("task", task)?);
    let key = format!("{root}/{namespace}/{flow}/{run}/{task}/{attempt}/{last}");
    if key.len() > LONGEST_KEY {
        return Err(format!("its storage key would be longer than {LONGEST_KEY} bytes"));
    }
    Ok(key)
}

/// `logs/{namespace}/{flow}/{run}/{task}/{attempt}/{name}`, where an attempt's log is: the agent that writes it and the
/// server that reads it build it here, so that they cannot disagree. An empty `name` gives the prefix of all the log's
/// objects.
pub fn log_key(namespace: &str, flow: &str, run: i64, task: &str, attempt: u32, name: &str) -> Result<String, String> {
    attempt_key("logs", namespace, flow, run, task, &attempt.to_string(), name)
}

/// The name of chunk `number` of a log, under [`log_key`]'s prefix.
pub fn log_chunk(number: u32) -> String {
    format!("{number:06}")
}

/// The digest in the image of a flow whose code is packed, `code:sha256:{64 lower-case hex}`. Nothing else is one.
pub fn code_digest(image: &str) -> Option<&str> {
    image.strip_prefix("code:sha256:").filter(|digest| is_sha256(digest))
}

/// `code/{digest}`, where the packed code of that SHA-256 is.
pub fn code_key(digest: &str) -> String {
    format!("code/{digest}")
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

/// In lower-case hex, as signatures and the names of stored source write it.
pub fn sha256(data: &[u8]) -> String {
    hex(&Sha256::digest(data))
}

/// Whether it is a SHA-256 as [`sha256`] writes one, and so safe as a part of a key or a path.
pub fn is_sha256(text: &str) -> bool {
    text.len() == 64 && text.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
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
        let (key, secret, idle) = (Hidden(key), Hidden(secret), Mutex::default());
        Ok(Some(Self { host: host.to_owned(), address, bucket, region, key, secret, idle }))
    }

    /// The same store with connections of its own, for use on another runtime: a connection stands still while the
    /// runtime that made it does.
    pub fn apart(&self) -> Self {
        Self {
            host: self.host.clone(),
            address: self.address.clone(),
            bucket: self.bucket.clone(),
            region: self.region.clone(),
            key: self.key.clone(),
            secret: self.secret.clone(),
            idle: Mutex::default(),
        }
    }

    fn idle(&self) -> MutexGuard<'_, Vec<(Connection, Instant)>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The connection used last, if it can still be used. Those before it are older, so they go if it is too old.
    fn kept(&self) -> Option<Connection> {
        let mut idle = self.idle();
        while let Some((connection, since)) = idle.pop() {
            if since.elapsed() < LONGEST_IDLE && connection.sender.is_ready() {
                return Some(connection);
            }
        }
        None
    }

    async fn connect(&self) -> Result<Connection, Fault> {
        let stream = TcpStream::connect(self.address.as_str()).await.map_err(silent)?;
        // Otherwise the end of a request may wait for the store to acknowledge its beginning.
        stream.set_nodelay(true).map_err(silent)?;
        let (sender, connection) = handshake(TokioIo::new(stream)).await.map_err(silent)?;
        Ok(Connection { sender, driving: tokio::spawn(connection) })
    }

    /// One request over `connection`, which is kept if it can carry another.
    async fn exchange(
        &self,
        mut connection: Connection,
        request: Request<Full<Bytes>>,
        most: usize,
    ) -> Result<Answer, Fault> {
        let response = connection.sender.send_request(request).await.map_err(silent)?;
        let (parts, body) = response.into_parts();
        let limit = if parts.status.is_success() { most } else { MOST_ANSWER };
        let body = Limited::new(body, limit)
            .collect()
            .await
            .map_err(|error| if error.is::<LengthLimitError>() { longer_than(limit) } else { silent(error) })?;
        if matches!(timeout(READY, connection.sender.ready()).await, Ok(Ok(()))) {
            let mut idle = self.idle();
            if idle.len() < MOST_IDLE {
                idle.push((connection, Instant::now()));
            }
        }
        Ok(Answer { status: parts.status.as_u16(), headers: parts.headers, body: body.to_bytes().to_vec() })
    }

    /// `s3://{bucket}/{key}`.
    pub fn uri(&self, key: &str) -> String {
        format!("s3://{}/{key}", self.bucket)
    }

    /// The key of a URI in this bucket.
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

    /// The headers that sign a request and its body: the signature covers the body's SHA-256.
    fn signed(
        &self,
        method: &Method,
        path: &str,
        query: &str,
        body: &[u8],
        at: SystemTime,
    ) -> [(&'static str, String); 3] {
        let (day, time) = times(at);
        let scope = format!("{day}/{}/s3/aws4_request", self.region);
        let payload = sha256(body);
        let names = "host;x-amz-content-sha256;x-amz-date";
        let headers = format!("host:{}\nx-amz-content-sha256:{payload}\nx-amz-date:{time}\n", self.host);
        let canonical = format!("{method}\n{path}\n{query}\n{headers}\n{names}\n{payload}");
        let signature = self.signature(&day, &time, &scope, &canonical);
        let credential = format!("{}/{scope}", self.key.0);
        let authorization =
            format!("AWS4-HMAC-SHA256 Credential={credential}, SignedHeaders={names}, Signature={signature}");
        [("x-amz-content-sha256", payload), ("x-amz-date", time), ("authorization", authorization)]
    }

    /// One request, tried once, signed at `at`: of the object at `key`, or of the bucket for none. It is for what
    /// [`Storage::put`], [`Storage::get`] and [`Storage::exists`] do not ask: every answer comes back, whatever its
    /// status. A successful answer longer than `most` is refused, not cut; so is any other longer than
    /// [`MOST_ANSWER`].
    ///
    /// `query` is signed and sent as given, so the caller writes it as Signature Version 4 does: sorted by name,
    /// percent-encoded, and every name with its `=`.
    ///
    /// A GET, HEAD or PUT may go out on a connection that an earlier request left, and once more on a new one if that
    /// one fails: the store may have closed it. That is one try to the caller. A PUT that the store got twice so has
    /// stored the same bytes twice.
    pub async fn request(
        &self,
        method: &str,
        key: Option<&str>,
        query: &str,
        body: Vec<u8>,
        most: usize,
        at: SystemTime,
    ) -> Result<Answer, Fault> {
        // A header cannot carry one: nothing would be sent, which must not read as a store that is away.
        for (setting, value) in [("OSTRO_S3_KEY", &self.key.0), ("OSTRO_S3_REGION", &self.region)] {
            if value.chars().any(char::is_control) {
                return Err(Fault::Refused(format!("{setting} holds a control character")));
            }
        }
        let method = Method::from_bytes(method.as_bytes()).map_err(silent)?;
        let path = self.path(key);
        let headers = self.signed(&method, &path, query, &body, at);
        let target = if query.is_empty() { path } else { format!("{path}?{query}") };
        let mut request = Request::builder().method(&method).uri(target).header("host", &self.host);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        // hyper writes no length for an empty body, and S3 documents that a PUT must carry one.
        if method == Method::PUT {
            request = request.header("content-length", body.len());
        }
        let request = request.body(Full::new(Bytes::from(body))).map_err(silent)?;
        let exchange = async {
            let repeatable = [Method::GET, Method::HEAD, Method::PUT].contains(&method);
            if let Some(kept) = repeatable.then(|| self.kept()).flatten() {
                match self.exchange(kept, request.clone(), most).await {
                    Err(Fault::Silent(_)) => {}
                    answered => return answered,
                }
            }
            self.exchange(self.connect().await?, request, most).await
        };
        timeout(REQUEST_TIMEOUT, exchange).await.unwrap_or_else(|_| Err(silent("no answer in time")))
    }

    /// Stores `body` at `key`; what was there is kept by a versioned bucket, and no longer read. One try, as
    /// [`Storage::get`] and [`Storage::exists`]: how often and how long to try again is the caller's.
    pub async fn put(&self, key: &str, body: Vec<u8>, at: SystemTime) -> Result<(), Fault> {
        let answer = self.request("PUT", Some(key), "", body, MOST_ANSWER, at).await?;
        match answer.status {
            200 => Ok(()),
            status => Err(refused(status)),
        }
    }

    /// The object at `key`, `None` if nothing is there. An object longer than `most` is a fault, never cut to it.
    pub async fn get(&self, key: &str, most: usize, at: SystemTime) -> Result<Option<Vec<u8>>, Fault> {
        let answer = self.request("GET", Some(key), "", Vec::new(), most, at).await?;
        match answer.status {
            200 => Ok(Some(answer.body)),
            404 => Ok(None),
            status => Err(refused(status)),
        }
    }

    /// Whether an object is at `key`.
    pub async fn exists(&self, key: &str, at: SystemTime) -> Result<bool, Fault> {
        let answer = self.request("HEAD", Some(key), "", Vec::new(), MOST_ANSWER, at).await?;
        match answer.status {
            200 => Ok(true),
            404 => Ok(false),
            status => Err(refused(status)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::testing::{Front, bucket, real, settings, storage, store, with_secret};
    use super::*;

    const SOURCE: &[u8] = b"def double(n):\n    return n * 2\n";

    /// A `put` of [`SOURCE`] under `source/a b` that the test store answered 200, its key id and signature replaced
    /// by those of a made-up key and secret, computed by a separate implementation of Signature Version 4 that had
    /// first reproduced the signature the store accepted.
    const RECORDED_PUT: &str = include_str!("../tests/fixtures/put-request.http");
    const RECORDED_ANSWER: &str = include_str!("../tests/fixtures/put-response.http");

    #[test]
    fn a_request_with_a_body_is_signed_as_the_recorded_one() {
        let (head, body) = RECORDED_PUT.split_once("\n\n").unwrap();
        assert_eq!(body.as_bytes(), SOURCE);
        let (request, headers) = head.split_once('\n').unwrap();
        let recorded = |name: &str| headers.lines().find_map(|line| line.strip_prefix(name)?.strip_prefix(": "));
        let endpoint = format!("http://{}", recorded("host").unwrap());
        let bucket = request.split('/').nth(1).unwrap();
        let values = [&endpoint, bucket, "us-east-1", "made-up-key", "made-up-secret"];
        let get = |name: &str| VARIABLES.iter().position(|known| *known == name).map(|n| values[n].to_owned());
        let storage = Storage::from(get).unwrap().unwrap();
        let path = storage.path(Some("source/a b"));
        assert_eq!(request, format!("PUT {path} HTTP/1.1"));
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_798_348_384);
        for (name, value) in storage.signed(&Method::PUT, &path, "", SOURCE, at) {
            assert_eq!(Some(value.as_str()), recorded(name), "{name}");
        }
    }

    /// What `put` writes on the wire has the headers of the recorded request, in its order, and takes the recorded
    /// answer as stored. A body of nothing still says its length: hyper leaves it out, and S3 documents that a PUT
    /// must carry one (the test store takes it without).
    #[tokio::test]
    async fn a_put_is_sent_and_answered_as_the_recorded_one() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage = storage(&format!("http://{}", listener.local_addr().unwrap()));
        let heard = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0u8; 4096];
            while !request.ends_with(b"\r\n\r\n") {
                let read = tokio::io::AsyncReadExt::read(&mut stream, &mut buffer).await.unwrap();
                assert!(read > 0, "the request ended early");
                request.extend_from_slice(&buffer[..read]);
            }
            let answer = RECORDED_ANSWER.replace('\n', "\r\n");
            tokio::io::AsyncWriteExt::write_all(&mut stream, answer.as_bytes()).await.unwrap();
            String::from_utf8(request).unwrap()
        });
        storage.put("k", Vec::new(), SystemTime::now()).await.unwrap();
        let request = heard.await.unwrap();
        let names = |head: &str| {
            let lines = head.lines().skip(1).take_while(|line| !line.is_empty());
            lines.filter_map(|line| line.split_once(':')).map(|(name, _)| name.to_owned()).collect::<Vec<_>>()
        };
        assert_eq!(names(&request), names(RECORDED_PUT));
        assert!(request.contains("\r\ncontent-length: 0\r\n"), "{:?}", names(&request));
    }

    #[tokio::test]
    async fn an_object_is_absent_until_it_is_put() {
        let Some(store) = store() else { return };
        let storage = real(&store, &bucket(&store, "absent", true));
        let now = SystemTime::now();
        assert_eq!(storage.exists("source/a b", now).await, Ok(false));
        // The store's 404 carries a document longer than nothing: it is no object, so `most` says nothing of it.
        assert_eq!(storage.get("source/a b", 0, now).await, Ok(None));
        storage.put("source/a b", SOURCE.to_vec(), now).await.unwrap();
        assert_eq!(storage.exists("source/a b", now).await, Ok(true));
        assert_eq!(storage.get("source/a b", SOURCE.len(), now).await, Ok(Some(SOURCE.to_vec())));
    }

    /// Every byte value, more than one read of a socket holds, under a name that needs both encodings, and nothing
    /// at all.
    #[tokio::test]
    async fn what_is_put_is_got_back_and_the_latest_put_is_read() {
        let Some(store) = store() else { return };
        let storage = real(&store, &bucket(&store, "latest", true));
        let now = SystemTime::now();
        let bytes: Vec<u8> = (0..=u8::MAX).cycle().take(300_000).collect();
        let key = "logs/a b%2F \u{e9}/000000";
        storage.put(key, bytes.clone(), now).await.unwrap();
        assert_eq!(storage.get(key, bytes.len(), now).await, Ok(Some(bytes)));
        storage.put(key, b"second".to_vec(), now).await.unwrap();
        assert_eq!(storage.get(key, 6, now).await, Ok(Some(b"second".to_vec())));
        storage.put("empty", Vec::new(), now).await.unwrap();
        assert_eq!(storage.get("empty", 0, now).await, Ok(Some(Vec::new())));
    }

    #[tokio::test]
    async fn an_object_longer_than_asked_for_is_a_fault_never_a_part_of_it() {
        let Some(store) = store() else { return };
        let storage = real(&store, &bucket(&store, "longer", true));
        let now = SystemTime::now();
        storage.put("k", b"0123456789".to_vec(), now).await.unwrap();
        let refused = Fault::Refused("the answer is longer than 9 bytes".into());
        assert_eq!(storage.get("k", 9, now).await, Err(refused));
    }

    #[tokio::test]
    async fn a_wrong_secret_is_refused() {
        let Some(store) = store() else { return };
        let bucket = bucket(&store, "secret", true);
        let now = SystemTime::now();
        real(&store, &bucket).put("k", b"kept".to_vec(), now).await.unwrap();
        let wrong = with_secret(&store, &bucket, "not-the-secret");
        let refused = Fault::Refused("it answered 403".into());
        assert_eq!(wrong.put("k", b"other".to_vec(), now).await, Err(refused));
        let refused = Fault::Refused("it answered 403".into());
        assert_eq!(wrong.get("k", 4, now).await, Err(refused));
        let refused = Fault::Refused("it answered 403".into());
        assert_eq!(wrong.exists("k", now).await, Err(refused));
        assert_eq!(real(&store, &bucket).get("k", 4, now).await, Ok(Some(b"kept".to_vec())));
    }

    #[tokio::test]
    async fn a_closed_port_is_silent() {
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage = storage(&format!("http://{}", closed.local_addr().unwrap()));
        drop(closed);
        let (now, started) = (SystemTime::now(), Instant::now());
        let put = storage.put("k", b"x".to_vec(), now).await;
        assert!(matches!(put, Err(Fault::Silent(_))), "{put:?}");
        let get = storage.get("k", 1, now).await;
        assert!(matches!(get, Err(Fault::Silent(_))), "{get:?}");
        let exists = storage.exists("k", now).await;
        assert!(matches!(exists, Err(Fault::Silent(_))), "{exists:?}");
        assert!(started.elapsed() < REQUEST_TIMEOUT, "{:?}", started.elapsed());
    }

    /// Puts, reads, looks and answers of every kind, one after another: all on the connection that the first one made.
    #[tokio::test]
    async fn requests_in_a_row_share_a_connection() {
        let Some(store) = store() else { return };
        let bucket = bucket(&store, "kept", true);
        let front = Front::start(&store.0).await;
        let storage = real(&(front.endpoint.clone(), store.1.clone(), store.2.clone()), &bucket);
        let now = SystemTime::now();
        let long: Vec<u8> = (0..=u8::MAX).cycle().take(300_000).collect();
        for n in 0..25 {
            let key = format!("k/{n}");
            assert_eq!(storage.exists(&key, now).await, Ok(false));
            assert_eq!(storage.get(&key, 0, now).await, Ok(None));
            storage.put(&key, long.clone(), now).await.unwrap();
            assert_eq!(storage.get(&key, long.len(), now).await, Ok(Some(long.clone())));
        }
        assert_eq!(front.connections(), 1, "100 requests");
    }

    /// Many at once wait for no other's connection, and only so many of theirs are kept.
    #[tokio::test]
    async fn requests_at_once_have_a_connection_each_and_few_are_kept() {
        let Some(store) = store() else { return };
        let bucket = bucket(&store, "atonce", true);
        let front = Front::start(&store.0).await;
        let storage = real(&(front.endpoint.clone(), store.1.clone(), store.2.clone()), &bucket);
        let storage = std::sync::Arc::new(storage);
        let mut asked = tokio::task::JoinSet::new();
        for _ in 0..MOST_IDLE * 3 {
            let storage = storage.clone();
            asked.spawn(async move { storage.exists("k", SystemTime::now()).await });
        }
        assert!(asked.join_all().await.iter().all(|answer| *answer == Ok(false)));
        assert!(front.connections() <= MOST_IDLE * 3);
        assert!(storage.idle().len() <= MOST_IDLE, "{} are kept", storage.idle().len());
    }

    /// A store that answers what each connection's list says, then does as the list ends: closes it, or reads one more
    /// request and closes it then. The requests it read, a line for each.
    async fn scripted(connections: &'static [(usize, bool)]) -> (Storage, std::sync::Arc<Mutex<Vec<String>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage = storage(&format!("http://{}", listener.local_addr().unwrap()));
        let heard = std::sync::Arc::new(Mutex::new(Vec::new()));
        let hears = heard.clone();
        tokio::spawn(async move {
            for (n, (answers, reads_on)) in connections.iter().enumerate() {
                let (mut stream, _) = listener.accept().await.unwrap();
                let hears = hears.clone();
                tokio::spawn(async move {
                    for answered in 0..answers + usize::from(*reads_on) {
                        let mut request = Vec::new();
                        while !request.ends_with(b"\r\n\r\n") {
                            if tokio::io::AsyncReadExt::read_buf(&mut stream, &mut request).await.unwrap_or(0) == 0 {
                                return;
                            }
                        }
                        let line = String::from_utf8(request).unwrap().lines().next().unwrap().to_owned();
                        hears.lock().unwrap().push(format!("{n}: {}", line.replace(" /ostro-bucket", "")));
                        if answered < *answers {
                            let answer = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
                            tokio::io::AsyncWriteExt::write_all(&mut stream, answer).await.unwrap();
                        }
                    }
                });
            }
        });
        (storage, heard)
    }

    /// A store closes a connection that it has not heard on for a while, also just as a request goes out on it. The
    /// request goes out once more, on a new one, and the caller is told of nothing.
    #[tokio::test]
    async fn a_kept_connection_that_the_store_closed_costs_one_try_that_nobody_sees() {
        let now = SystemTime::now();
        let (storage, heard) = scripted(&[(1, true), (1, true), (1, false), (1, false)]).await;
        assert_eq!(storage.exists("a", now).await, Ok(true));
        assert_eq!(storage.get("b", 0, now).await, Ok(Some(Vec::new())));
        assert_eq!(storage.put("c", Vec::new(), now).await, Ok(()));
        // Seen as closed before the next request, or not: no difference to the caller.
        assert_eq!(storage.exists("d", now).await, Ok(true));
        let heard = heard.lock().unwrap().clone();
        let lines = ["0: HEAD/a", "0: GET/b", "1: GET/b", "1: PUT/c", "2: PUT/c", "3: HEAD/d"];
        assert_eq!(heard, lines.map(|line| format!("{line} HTTP/1.1")));
    }

    /// Only what may be done twice is sent on a kept connection. And a new connection that fails is the caller's to
    /// try again.
    #[tokio::test]
    async fn a_request_that_is_not_safe_to_repeat_or_failed_on_a_new_connection_is_sent_once() {
        let now = SystemTime::now();
        let (storage, heard) = scripted(&[(1, true), (0, true), (0, true), (1, false)]).await;
        assert_eq!(storage.exists("a", now).await, Ok(true));
        let deleted = storage.request("DELETE", Some("b"), "", Vec::new(), 0, now).await;
        assert!(matches!(deleted, Err(Fault::Silent(_))), "{deleted:?}");
        storage.idle().clear();
        let get = storage.get("c", 0, now).await;
        assert!(matches!(get, Err(Fault::Silent(_))), "{get:?}");
        assert_eq!(heard.lock().unwrap().join(" "), "0: HEAD/a HTTP/1.1 1: DELETE/b HTTP/1.1 2: GET/c HTTP/1.1");
    }

    /// The limit is for the request, not for each try of it: a kept connection on which the store hangs.
    #[tokio::test]
    async fn a_kept_connection_that_hangs_is_silent_at_the_limit_and_not_used_again() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage = storage(&format!("http://{}", listener.local_addr().unwrap()));
        tokio::spawn(async move {
            let mut held = Vec::new();
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buffer = [0u8; 4096];
                drop(tokio::io::AsyncReadExt::read(&mut stream, &mut buffer).await);
                let answer = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
                drop(tokio::io::AsyncWriteExt::write_all(&mut stream, answer).await);
                held.push(stream);
            }
        });
        let now = SystemTime::now();
        assert_eq!(storage.exists("k", now).await, Ok(true));
        let started = Instant::now();
        assert_eq!(storage.exists("k", now).await, Err(Fault::Silent("no answer in time".into())));
        let took = started.elapsed();
        assert!(took >= REQUEST_TIMEOUT && took < REQUEST_TIMEOUT * 2, "{took:?}");
        assert_eq!(storage.exists("k", now).await, Ok(true), "on the connection that hangs");
    }

    /// Two runtimes have connections of their own: one that stands still holds up no request of the other.
    #[tokio::test]
    async fn a_client_set_apart_shares_no_connection() {
        let (storage, heard) = scripted(&[(1, true), (1, false)]).await;
        let now = SystemTime::now();
        assert_eq!(storage.exists("a", now).await, Ok(true));
        assert_eq!(storage.apart().exists("b", now).await, Ok(true));
        assert_eq!(heard.lock().unwrap().join(" "), "0: HEAD/a HTTP/1.1 1: HEAD/b HTTP/1.1");
    }

    /// A port that takes the connection and says nothing, which only the client's own limit ends.
    #[tokio::test]
    async fn a_store_that_never_answers_is_silent_at_the_limit() {
        let mute = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage = storage(&format!("http://{}", mute.local_addr().unwrap()));
        let started = Instant::now();
        let exists = storage.exists("k", SystemTime::now()).await;
        assert_eq!(exists, Err(Fault::Silent("no answer in time".into())));
        let took = started.elapsed();
        assert!(took >= REQUEST_TIMEOUT && took < REQUEST_TIMEOUT * 2, "{took:?}");
    }

    #[tokio::test]
    async fn an_object_cut_short_on_the_way_is_a_fault() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage = storage(&format!("http://{}", listener.local_addr().unwrap()));
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buffer = [0u8; 4096];
            drop(tokio::io::AsyncReadExt::read(&mut stream, &mut buffer).await);
            let answer = b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\nfour";
            drop(tokio::io::AsyncWriteExt::write_all(&mut stream, answer).await);
        });
        let get = storage.get("k", 100, SystemTime::now()).await;
        assert!(matches!(get, Err(Fault::Silent(_))), "{get:?}");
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

    /// A header cannot carry one, and what was not sent must not read as a store that is away.
    #[tokio::test]
    async fn a_control_character_in_the_key_or_region_is_refused_by_name() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        for (setting, at) in [("OSTRO_S3_KEY", 3), ("OSTRO_S3_REGION", 2)] {
            let mut values = [endpoint.as_str(), "ostro-bucket", "us-east-1", "a-key", "a-secret"].map(str::to_owned);
            values[at] = "hidden-value\n".to_owned();
            let get = |name: &str| VARIABLES.iter().position(|known| *known == name).map(|n| values[n].clone());
            let storage = Storage::from(get).unwrap().unwrap();
            let refused = Err(Fault::Refused(format!("{setting} holds a control character")));
            assert_eq!(storage.exists("k", SystemTime::now()).await, refused);
        }
    }

    #[test]
    fn an_answer_prints_its_status_and_sizes_only() {
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-echo", "test-key".parse().unwrap());
        let body = b"<AWSAccessKeyId>test-key</AWSAccessKeyId>".to_vec();
        let answer = Answer { status: 403, body, headers };
        let printed = format!("{answer:?} {answer:#?}");
        assert!(printed.contains("403") && printed.contains("41"), "{printed}");
        assert!(!printed.contains("test-key") && !printed.contains("116, 101"), "{printed}");
    }

    /// The layout that the agent writes and the server reads.
    #[test]
    fn a_logs_key_keeps_every_name_in_its_own_segment_or_is_refused() {
        let key = |flow: &str, task: &str, name: &str| log_key("n", flow, 4_294_967_297, task, 2, name);
        assert_eq!(key("f", "t", &log_chunk(12)).unwrap(), "logs/n/f/4294967297/t/2/000012");
        assert_eq!(key("a/b", "é %", LOG_END).unwrap(), "logs/n/a%2Fb/4294967297/%C3%A9%20%25/2/end");
        assert_eq!(key("f", "t", "").unwrap(), "logs/n/f/4294967297/t/2/");
        assert_eq!(log_chunk(1_000_000), "1000000");
        for bad in ["", ".", ".."] {
            assert!(key(bad, "t", "").is_err(), "flow {bad:?} was taken");
            assert!(key("f", bad, "").is_err(), "task {bad:?} was taken");
            assert!(log_key(bad, "f", 1, "t", 1, "").is_err(), "namespace {bad:?} was taken");
        }
        let longest = LONGEST_KEY - "logs/n//4294967297/t/2/".len();
        assert_eq!(key(&"x".repeat(longest), "t", "").unwrap().len(), LONGEST_KEY);
        assert!(key(&"x".repeat(longest), "t", "0").is_err(), "a key the store refuses was made");
    }

    #[test]
    fn only_a_whole_digest_names_packed_code() {
        let digest = sha256(b"code");
        assert_eq!(code_digest(&format!("code:sha256:{digest}")), Some(&*digest));
        let upper = digest.to_uppercase();
        for image in ["", "local", "code:", "code:sha256:", &digest, &format!("sha256:{digest}")] {
            assert_eq!(code_digest(image), None, "{image:?}");
        }
        for hex in [&digest[1..], &format!("{digest}0"), &upper, &format!("../{}", &digest[3..])] {
            assert_eq!(code_digest(&format!("code:sha256:{hex}")), None, "{hex:?}");
        }
    }

    #[test]
    fn dates_are_written_in_utc() {
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_369_353_600);
        assert_eq!(times(at), ("20130524".to_owned(), "20130524T000000Z".to_owned()));
    }
}
