//! The packed code of flow versions, for an agent whose operator allows it to run what is published (`OSTRO_CODE`):
//! fetched from the bucket by its digest and kept as a file that a task process imports from.
//!
//! What the bucket holds under a digest is not trusted, and neither is the file: tasks run as the agent's user, and one
//! may have replaced it. Bytes are used only once their SHA-256 is what the flow's image says, and the file is checked
//! again before processes are forked with it. A task that replaces it between that check and the import is not
//! stopped: such a task can already do what the agent can.

use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, Read as _, Write as _};
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use ostro_blob::{Fault, MOST_CODE_BYTES, Storage, code_key, longer_than, sha256};
use tokio::sync::oneshot;
use tokio::time::sleep;
use tracing::warn;

/// How many digests are checked or fetched at once. Each holds up to `MOST_CODE_BYTES` in memory, twice for a moment,
/// and one descriptor: the connection of its request, and once that is over the file.
pub const FETCHES: usize = 8;
/// After a store that did not answer, or with an error, before the next try.
const PAUSE: Duration = Duration::from_millis(500);

/// What became of one try to have the code of a digest.
pub enum Had {
    /// Its file, as it should be a moment ago.
    Ready(PathBuf),
    /// Another try finds the same: why.
    Refused(String),
    /// The store did not say. To be asked again while an attempt waits.
    Away,
}

/// The directory for the code in `agent`, the agent's own, with nothing in it: what an earlier agent or its tasks left
/// there is not used.
pub fn emptied(agent: &Path) -> io::Result<PathBuf> {
    // Absolute: a task process need not stay in the directory that the agent was started in.
    let path = std::path::absolute(agent.join("code"))?;
    // A task may have left a file or a link there.
    match fs::remove_file(&path).or_else(|_| fs::remove_dir_all(&path)) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    DirBuilder::new().mode(0o700).create(&path)?;
    Ok(path)
}

/// One try to have the code of `digest`, which is one ([`ostro_blob::code_digest`]) and so safe in a path and a key, as
/// a file in `directory`: the file that is there if it is right, or else what the bucket holds. One request at most.
/// Not to be called for one digest twice at once.
pub async fn have(directory: &Path, digest: &str, storage: &Storage, at: SystemTime) -> Had {
    let file = directory.join(format!("{digest}.zip"));
    let (kept, expected) = (file.clone(), digest.to_owned());
    let checked = apart("code", move || {
        let right = is_right(&kept, &expected);
        if !right {
            discard(&kept);
        }
        right
    });
    match checked.await {
        Ok(true) => return Had::Ready(file),
        Ok(false) => {}
        Err(error) => return unkept(digest, &error),
    }
    let bytes = match storage.get(&code_key(digest), MOST_CODE_BYTES, at).await {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return Had::Refused(format!("the bucket holds no code under {digest}")),
        Err(fault) if fault == longer_than(MOST_CODE_BYTES) => {
            return Had::Refused(format!(
                "the code under {digest} in the bucket is longer than the {MOST_CODE_BYTES} bytes that code may have"
            ));
        }
        // A refusal too, by a rotated key say: it is the store that has to change, not the flow.
        Err(fault @ (Fault::Refused(_) | Fault::Silent(_))) => {
            warn!(digest, "cannot fetch code, to be tried again: {fault}");
            sleep(PAUSE).await;
            return Had::Away;
        }
    };
    let (kept, expected) = (file.clone(), digest.to_owned());
    // Hashed there too: this much would hold up a thread of the runtime.
    match apart("code", move || (sha256(&bytes) == expected).then(|| keep(&kept, &bytes))).await {
        Ok(Some(Ok(()))) => Had::Ready(file),
        Ok(None) => Had::Refused(format!("the code under {digest} in the bucket is not what its digest says")),
        Ok(Some(Err(error))) | Err(error) => unkept(digest, &error),
    }
}

/// By its kind alone: a path would show where the agent keeps its files.
fn unkept(digest: &str, error: &io::Error) -> Had {
    Had::Refused(format!("this worker cannot keep the code under {digest}: {}", error.kind()))
}

/// `work` on a thread of its own, not on the runtime's: the end of the agent would wait for those while a disk hangs.
pub async fn apart<T: Send + 'static>(name: &str, work: impl FnOnce() -> T + Send + 'static) -> io::Result<T> {
    let (done, result) = oneshot::channel();
    std::thread::Builder::new().name(name.into()).spawn(move || drop(done.send(work())))?;
    result.await.map_err(io::Error::other)
}

/// Whether a file is at `path`, no longer than code may be, with the bytes that `digest` says. One that cannot be read
/// is not right either.
fn is_right(path: &Path, digest: &str) -> bool {
    // Not a link, whose target may change, nor a pipe, whose opening may never return.
    let fits = |found: fs::Metadata| found.is_file() && found.len() <= MOST_CODE_BYTES as u64;
    if !path.symlink_metadata().is_ok_and(fits) {
        return false;
    }
    let mut bytes = Vec::new();
    // It may grow while it is read.
    let read = File::open(path).and_then(|file| file.take(MOST_CODE_BYTES as u64 + 1).read_to_end(&mut bytes));
    read.is_ok() && sha256(&bytes) == digest
}

/// Whole or not at all. Not synced: no later agent uses it.
fn keep(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let part = path.with_extension("part");
    discard(&part);
    let made = OpenOptions::new().write(true).create_new(true).mode(0o400).open(&part);
    let kept = made.and_then(|mut file| file.write_all(bytes)).and_then(|()| fs::rename(&part, path));
    if kept.is_err() {
        discard(&part);
    }
    kept
}

/// Whatever is there. What cannot be removed shows when the file is to take its place.
fn discard(path: &Path) {
    drop(fs::remove_file(path).or_else(|_| fs::remove_dir_all(path)));
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use ostro_blob::testing::{bucket, real, store, with_secret};

    use super::*;

    /// A directory for code of the test's own, and what removes it when the test ends.
    struct Kept(PathBuf);

    impl Kept {
        fn new(name: &str) -> Self {
            let agent = std::env::temp_dir().join(format!("ostro-code-{name}-{}", std::process::id()));
            drop(fs::remove_dir_all(&agent));
            fs::create_dir_all(&agent).unwrap();
            Self(agent)
        }
    }

    impl Drop for Kept {
        fn drop(&mut self) {
            drop(fs::set_permissions(self.0.join("code"), fs::Permissions::from_mode(0o700)));
            drop(fs::remove_dir_all(&self.0));
        }
    }

    /// Keys that the store does not take are the operator's to mend, as a store that is away: no task pays for them.
    #[tokio::test]
    async fn a_store_that_refuses_the_agents_keys_is_asked_again() {
        let Some(store) = store() else { return };
        let kept = Kept::new("keys");
        let (directory, digest) = (emptied(&kept.0).unwrap(), sha256(b"code"));
        let bucket = bucket(&store, "codekeys", false);
        let now = SystemTime::now();
        real(&store, &bucket).put(&code_key(&digest), b"code".to_vec(), now).await.unwrap();
        let refused = have(&directory, &digest, &with_secret(&store, &bucket, "another-secret"), now).await;
        assert!(matches!(refused, Had::Away));
        let had = have(&directory, &digest, &real(&store, &bucket), now).await;
        assert!(matches!(had, Had::Ready(file) if fs::read(&file).unwrap() == b"code"));
    }

    /// The platform's, in words that tell no path; and a directory in the file's place is no lasting obstacle.
    #[tokio::test]
    async fn a_disk_that_does_not_take_the_code_refuses_it() {
        let Some(store) = store() else { return };
        let kept = Kept::new("disk");
        let (directory, digest) = (emptied(&kept.0).unwrap(), sha256(b"code"));
        let bucket = bucket(&store, "codedisk", false);
        let (storage, now) = (real(&store, &bucket), SystemTime::now());
        storage.put(&code_key(&digest), b"code".to_vec(), now).await.unwrap();
        fs::create_dir_all(directory.join(format!("{digest}.zip/in/the/way"))).unwrap();
        // The name is no secret, so a task may have made this too.
        let outside = kept.0.join("outside");
        fs::write(&outside, "as it was").unwrap();
        std::os::unix::fs::symlink(&outside, directory.join(format!("{digest}.part"))).unwrap();
        assert!(matches!(have(&directory, &digest, &storage, now).await, Had::Ready(_)));
        assert_eq!(fs::read(&outside).unwrap(), b"as it was", "written through the link");

        emptied(&kept.0).unwrap();
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o500)).unwrap();
        if File::create(directory.join("probe")).is_ok() {
            eprintln!("SKIPPED: a directory without the permission can still be written here (root?)");
            return;
        }
        let Had::Refused(why) = have(&directory, &digest, &storage, now).await else { panic!("not refused") };
        assert_eq!(why, format!("this worker cannot keep the code under {digest}: permission denied"));
    }

    /// A task may leave anything of that name: it is no reason for the next agent not to start.
    #[test]
    fn whatever_is_in_the_place_of_the_directory_is_removed() {
        let kept = Kept::new("place");
        let place = kept.0.join("code");
        fs::write(&place, "a file").unwrap();
        assert!(emptied(&kept.0).unwrap().is_dir());
        fs::remove_dir(&place).unwrap();
        let outside = kept.0.join("outside");
        fs::create_dir_all(outside.join("kept")).unwrap();
        std::os::unix::fs::symlink(&outside, &place).unwrap();
        emptied(&kept.0).unwrap();
        assert!(place.symlink_metadata().unwrap().is_dir(), "the link stayed");
        assert!(outside.join("kept").exists(), "the link was followed");
    }

    /// Not a check: what looking at a file of the most bytes takes, by itself and as `have` does it. Prints with
    /// `CODE_CHECKS` set to how often.
    #[tokio::test]
    async fn measure_checking_the_largest_code() {
        let Some(times) = std::env::var("CODE_CHECKS").ok().and_then(|times| times.parse::<usize>().ok()) else {
            eprintln!("SKIPPED: CODE_CHECKS is not set");
            return;
        };
        let kept = Kept::new("measure");
        let directory = emptied(&kept.0).unwrap();
        let bytes: Vec<u8> = (0..MOST_CODE_BYTES).map(|n| (n * 31 % 251) as u8).collect();
        let digest = sha256(&bytes);
        keep(&directory.join(format!("{digest}.zip")), &bytes).unwrap();
        // Never asked.
        let storage = ostro_blob::testing::storage("http://127.0.0.1:9");
        let mut took = Vec::new();
        for _ in 0..times {
            let started = std::time::Instant::now();
            assert!(matches!(have(&directory, &digest, &storage, SystemTime::now()).await, Had::Ready(_)));
            took.push(started.elapsed());
        }
        took.sort();
        let at = |share: usize| took[(took.len() * share / 100).min(took.len() - 1)];
        println!("{times} checks of {MOST_CODE_BYTES} bytes: p50 {:?}, p95 {:?}, max {:?}", at(50), at(95), at(100));
    }
}
