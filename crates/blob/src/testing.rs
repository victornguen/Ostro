//! What the tests of this crate and of its users share: the object store that `OSTRO_TEST_S3*` names, buckets of
//! their own in it, and settings for what needs no store.

// Test code, compiled outside `cfg(test)` only for the tests of other crates, where the lint's exemption for tests
// does not reach.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::SystemTime;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use crate::{Storage, VARIABLES, encode};

/// Made-up settings, for what needs no store.
pub fn settings(endpoint: &str, key: &str, secret: &str) -> impl Fn(&str) -> Option<String> {
    let values = [endpoint, "ostro-bucket", "us-east-1", key, secret].map(str::to_owned);
    move |name| VARIABLES.iter().position(|known| *known == name).map(|n| values[n].clone())
}

/// The client on made-up settings.
pub fn storage(endpoint: &str) -> Storage {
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

/// `curl` with `args`: the status, then what it printed. Given a handed-out URL alone, it uses it as a task would.
pub fn fetch(args: &[&str]) -> (u16, Vec<u8>) {
    let mut command = std::process::Command::new("curl");
    // A handed-out URL goes out as it is written, as a task's client sends it: curl would otherwise resolve `.` and
    // `..` segments, `%2e` spellings included. Not beside curl's own signing: curl 8.14.1 refuses the two together.
    if !args.contains(&"--aws-sigv4") {
        command.arg("--path-as-is");
    }
    let output = command.args(["-s", "-w", "\n%{http_code}"]).args(args).output().unwrap();
    assert!(output.status.success(), "curl failed: {}", String::from_utf8_lossy(&output.stderr));
    let mut body = output.stdout;
    let at = body.iter().rposition(|byte| *byte == b'\n').unwrap();
    let status = String::from_utf8(body.split_off(at)).unwrap().trim().parse().unwrap();
    (status, body)
}

/// [`fetch`] with curl's own Signature Version 4, so that the store is set up and looked at by a client that is not
/// under test.
pub fn signed(store: &(String, String, String), args: &[&str]) -> (u16, Vec<u8>) {
    let user = format!("{}:{}", store.1, store.2);
    // Some curl versions do not send the payload hash and the store refuses the request: seen to work, as written here,
    // with curl 8.14.1.
    let payload = "x-amz-content-sha256: UNSIGNED-PAYLOAD";
    let signing = ["--aws-sigv4", "aws:amz:us-east-1:s3", "--user", &user, "-H", payload];
    fetch(&[&signing[..], args].concat())
}

/// A bucket of the test's own, with versioning when asked.
pub fn bucket(store: &(String, String, String), name: &str, versioned: bool) -> String {
    let nanos = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_nanos() % 1_000_000_000;
    let bucket = format!("ostro-{name}-{}-{nanos}", std::process::id());
    let (status, _) = signed(store, &["-X", "PUT", &format!("{}/{bucket}", store.0)]);
    assert_eq!(status, 200, "cannot create the bucket {bucket}");
    if versioned {
        let body = r#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>"#;
        // `versioning=`: curl 7.88.1 signs a query key that has no `=` differently from the store.
        let (status, _) =
            signed(store, &["-X", "PUT", "--data-binary", body, &format!("{}/{bucket}?versioning=", store.0)]);
        assert_eq!(status, 200, "cannot enable versioning");
    }
    bucket
}

/// The keys under `prefix`, in order, each as many times as it has versions: what was written twice shows.
pub fn versions(store: &(String, String, String), bucket: &str, prefix: &str) -> Vec<String> {
    let (mut keys, mut after) = (Vec::<String>::new(), String::new());
    loop {
        let (marker, prefix) = (encode(&after, false), encode(prefix, false));
        let url = format!("{}/{bucket}?key-marker={marker}&prefix={prefix}&versions=", store.0);
        let (status, listed) = signed(store, &[&url]);
        let listed = String::from_utf8(listed).unwrap();
        assert_eq!(status, 200, "cannot list {bucket}: {listed}");
        let found = listed.split("<Version>").skip(1);
        keys.extend(found.map(|version| {
            let (_, key) = version.split_once("<Key>").unwrap();
            key.split_once("</Key>").unwrap().0.to_owned()
        }));
        if !listed.contains("<IsTruncated>true") {
            return keys;
        }
        after = keys.last().unwrap().clone();
    }
}

/// The newest version of the object at `key`, which is there.
pub fn object(store: &(String, String, String), bucket: &str, key: &str) -> Vec<u8> {
    let (status, body) = signed(store, &[&url(store, bucket, key)]);
    assert_eq!(status, 200, "no object at {key}");
    body
}

/// The lines the store has at `keys`, of one object after another: one `curl` for many. For looking through, not for
/// comparing: the status that `fetch` has curl print after each object is taken out wherever a line begins with it.
pub fn lines(store: &(String, String, String), bucket: &str, keys: &[String]) -> String {
    let urls: Vec<String> = keys.iter().map(|key| url(store, bucket, key)).collect();
    // A command's arguments have a bound.
    let batches = urls.chunks(500).map(|urls| signed(store, &urls.iter().map(String::as_str).collect::<Vec<_>>()).1);
    String::from_utf8_lossy(&batches.collect::<Vec<_>>().join(&b"\n"[..])).replace("\n200", "\n")
}

fn url(store: &(String, String, String), bucket: &str, key: &str) -> String {
    format!("{}/{bucket}/{}", store.0, encode(key, true))
}

/// The client for `bucket` of the test store.
pub fn real(store: &(String, String, String), bucket: &str) -> Storage {
    with_secret(store, bucket, &store.2)
}

/// As [`real`], signing with `secret`.
pub fn with_secret(store: &(String, String, String), bucket: &str, secret: &str) -> Storage {
    let values = [store.0.as_str(), bucket, "us-east-1", &store.1, secret].map(str::to_owned);
    Storage::from(move |name| VARIABLES.iter().position(|known| *known == name).map(|n| values[n].clone()))
        .unwrap()
        .unwrap()
}

/// Has the store close the connection after this request, whose head this is, and so the client make another: for a
/// stand-in that looks at each request. The signature does not cover this header.
pub fn closing(head: &mut Vec<u8>) {
    let line = head.windows(2).position(|end| end == b"\r\n").unwrap();
    head.splice(line..line, *b"\r\nconnection: close");
}

/// A port in front of the store, which sees connections and not requests.
pub struct Front {
    pub endpoint: String,
    made: Arc<AtomicUsize>,
    /// False: the store is away. Every connection is cut, and a new one is closed at once.
    pub open: watch::Sender<bool>,
}

impl Front {
    pub async fn start(store: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (open, opened) = watch::channel(true);
        let made = Arc::new(AtomicUsize::new(0));
        let (store, count) = (store.strip_prefix("http://").unwrap().to_owned(), made.clone());
        tokio::spawn(async move {
            loop {
                let (mut client, _) = listener.accept().await.unwrap();
                let (store, mut opened) = (store.clone(), opened.clone());
                if !*opened.borrow_and_update() {
                    continue;
                }
                count.fetch_add(1, Ordering::Relaxed);
                tokio::spawn(async move {
                    let mut store = TcpStream::connect(store).await.unwrap();
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut client, &mut store) => {}
                        _ = opened.changed() => {}
                    }
                });
            }
        });
        Self { endpoint, made, open }
    }

    /// How many connections were made while the store was there.
    pub fn connections(&self) -> usize {
        self.made.load(Ordering::Relaxed)
    }
}
