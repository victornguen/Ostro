//! What the tests of this crate and of its users share: the object store that `OSTRO_TEST_S3*` names, buckets of
//! their own in it, and settings for what needs no store.

// Test code, compiled outside `cfg(test)` only for the tests of other crates, where the lint's exemption for tests
// does not reach.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use crate::{Storage, VARIABLES, encode};

/// A test's bucket this old was left by an earlier run: no run lasts this long.
const LEFT_BEHIND: Duration = Duration::from_secs(60 * 60);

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

/// A bucket of the test's own, with versioning when asked. Removes first what earlier runs of the test left: the
/// buckets of the same `name` made over an hour ago.
pub fn bucket(store: &(String, String, String), name: &str, versioned: bool) -> String {
    let now = since_epoch();
    // The store may hold what another program is using: no test fails because an old bucket stays.
    if std::panic::catch_unwind(|| sweep(store, name, now)).is_err() {
        eprintln!("the old buckets of {name} were not all removed");
    }
    let bucket = format!("ostro-{name}-{}-{}", std::process::id(), now.as_nanos());
    make(store, &bucket, versioned);
    bucket
}

fn since_epoch() -> Duration {
    SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap()
}

fn make(store: &(String, String, String), bucket: &str, versioned: bool) {
    let (status, _) = signed(store, &["-X", "PUT", &format!("{}/{bucket}", store.0)]);
    assert_eq!(status, 200, "cannot create the bucket {bucket}");
    if versioned {
        let body = r#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>"#;
        // `versioning=`: curl 7.88.1 signs a query key that has no `=` differently from the store.
        let (status, _) =
            signed(store, &["-X", "PUT", "--data-binary", body, &format!("{}/{bucket}?versioning=", store.0)]);
        assert_eq!(status, 200, "cannot enable versioning");
    }
}

/// Removes the buckets `ostro-{name}-{pid}-{nanos}` whose `nanos` since 1970 say they were made over an hour before
/// `now`: a younger one may be that of a run of the same test going on in another process.
fn sweep(store: &(String, String, String), name: &str, now: Duration) {
    // A last part under a second's worth is no time: names once ended in the fraction of a second alone, and a
    // checkout that still makes them may be using one.
    let old = 1_000_000_000..(now - LEFT_BEHIND).as_nanos();
    for bucket in buckets(store) {
        let mut parts = bucket.rsplitn(3, '-');
        let (Some(made), Some(_pid), Some(before)) = (parts.next(), parts.next(), parts.next()) else { continue };
        let left = before.strip_prefix("ostro-") == Some(name) && made.parse().is_ok_and(|made| old.contains(&made));
        if left && !remove(store, &bucket) {
            eprintln!("cannot remove the old bucket {bucket}");
        }
    }
}

/// The store's answer to a listing.
fn listing(store: &(String, String, String), url: &str) -> String {
    let (status, listed) = signed(store, &[url]);
    let listed = String::from_utf8(listed).unwrap();
    assert_eq!(status, 200, "cannot list {url}: {listed}");
    listed
}

/// What every `<tag>` of a listing holds, as it was before XML.
fn elements(listed: &str, tag: &str) -> Vec<String> {
    let (open, close) = (format!("<{tag}>"), format!("</{tag}>"));
    let text = |rest: &str| {
        let text = rest.split_once(&close).unwrap().0;
        let text = text.replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", "\"").replace("&apos;", "'");
        text.replace("&amp;", "&")
    };
    listed.split(&open).skip(1).map(text).collect()
}

fn buckets(store: &(String, String, String)) -> Vec<String> {
    elements(&listing(store, &format!("{}/", store.0)), "Name")
}

/// Removes a bucket with every version and delete marker in it. False if it is still there.
fn remove(store: &(String, String, String), bucket: &str) -> bool {
    let bucket = format!("{}/{bucket}", store.0);
    // A listing holds 1000 at most. Bounded: what the store does not remove is listed again and again.
    for _ in 0..100 {
        let listed = listing(store, &format!("{bucket}?versions="));
        let versions = elements(&listed, "Key").into_iter().zip(elements(&listed, "VersionId"));
        let urls: Vec<String> = versions
            .map(|(key, id)| format!("{bucket}/{}?versionId={}", encode(&key, true), encode(&id, false)))
            .collect();
        if urls.is_empty() {
            break;
        }
        for urls in urls.chunks(500) {
            let urls = urls.iter().map(String::as_str);
            signed(store, &["-X", "DELETE"].into_iter().chain(urls).collect::<Vec<_>>());
        }
    }
    signed(store, &["-X", "DELETE", &bucket]).0 == 204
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_earlier_runs_bucket_is_removed_with_what_it_holds_and_no_other() {
        let Some(store) = store() else { return };
        let made = |name: &str, ago: Duration, versioned: bool| {
            let nanos = (since_epoch() - ago).as_nanos();
            let bucket = format!("ostro-{name}-{}-{nanos}", std::process::id());
            make(&store, &bucket, versioned);
            bucket
        };
        let put = |bucket: &str, key: &str| {
            let (status, said) = signed(&store, &["-X", "PUT", "--data-binary", "x", &url(&store, bucket, key)]);
            assert_eq!(status, 200, "cannot put {key}: {}", String::from_utf8_lossy(&said));
        };
        let long_ago = 2 * LEFT_BEHIND;

        // Written twice and then deleted, so that it holds two versions and a delete marker.
        let old = made("sweep", long_ago, true);
        let awkward = "a b/\"<&>'+#?%\u{e9}";
        put(&old, awkward);
        put(&old, awkward);
        assert_eq!(signed(&store, &["-X", "DELETE", &url(&store, &old, awkward)]).0, 204);
        let old_plain = made("sweep", long_ago, false);
        put(&old_plain, "kept");

        let young = made("sweep", LEFT_BEHIND / 2, false);
        let other = made("sweep-other", long_ago, false);
        // As names once were, with no time in them.
        let timeless = format!("ostro-sweep-{}-7", std::process::id());
        make(&store, &timeless, false);

        let new = bucket(&store, "sweep", false);
        let there = buckets(&store);
        for gone in [&old, &old_plain] {
            assert!(!there.contains(gone), "{gone} stays");
        }
        for kept in [&young, &other, &timeless, &new] {
            assert!(there.contains(kept), "{kept} is gone");
            assert!(remove(&store, kept), "cannot remove {kept}");
        }
    }
}
