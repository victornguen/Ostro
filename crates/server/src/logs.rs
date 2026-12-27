//! An attempt's log as the console reads it from object storage (0019): chunks numbered from 0, which the agent writes
//! in order and never again, and after the last of them an `end` object, which may never come.
//!
//! What is stored comes from a worker, so it is read with bounds and not believed where it cannot be true.

use std::collections::VecDeque;
use std::time::SystemTime;

use ostro_blob::{Fault, LOG_END, Storage, log_chunk, longer_than};
use ostro_proto::console::{self, get_task_log_request::Where};
use serde::Deserialize;

/// The most bytes of the chunks of one answer.
const MOST_TEXT: usize = 1 << 20;
/// The most chunks of one answer. A task that prints now and then leaves one for each time it looked, and each is a
/// request of the store.
const MOST_CHUNKS: usize = 64;
/// The most bytes of a chunk, as the agent cuts them.
const CHUNK: usize = 256 * 1024;
/// The most that is read of one: a chunk over this is not the agent's.
const MOST_CHUNK: usize = CHUNK + 1024;
/// The end is three numbers.
const MOST_END: usize = 1024;
/// The agent keeps 16 MiB of an attempt, and one chunk more that says so.
const MOST_KEPT: u64 = (16 << 20) + MOST_CHUNK as u64;
/// The most requests that look for the newest chunk of a log without an end.
const PROBES: u32 = 24;

#[derive(Deserialize)]
struct End {
    chunks: u32,
    bytes: u64,
    cut: bool,
}

impl End {
    /// Whether these can be the numbers of one log: no chunk is empty, and none is longer than [`MOST_CHUNK`].
    fn possible(&self) -> bool {
        let chunks = u64::from(self.chunks);
        self.bytes <= MOST_KEPT && chunks <= self.bytes && self.bytes <= chunks * MOST_CHUNK as u64
    }
}

/// Why a log was not read as far as asked.
#[derive(Debug)]
pub enum Failed {
    Store(Fault),
    /// What is stored cannot be a log.
    Damaged(&'static str),
}

/// What has been read of a log. It is filled as the store answers, so that what a deadline interrupts is still here.
#[derive(Default)]
pub struct Reading {
    end: Option<End>,
    /// The numbers of `chunks`: from `first` up to but without `next`.
    first: u32,
    next: u32,
    chunks: VecDeque<Vec<u8>>,
    bytes: usize,
}

impl Reading {
    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    /// Reads the asked part of the log whose objects are at `prefix`: forward from a number, back from before one, or
    /// back from the newest. It stops at what the store does not give.
    pub async fn read(&mut self, storage: &Storage, prefix: &str, wanted: Option<Where>) -> Result<(), Failed> {
        if let Some(end) = get(storage, &format!("{prefix}{LOG_END}"), MOST_END).await? {
            let end = serde_json::from_slice::<End>(&end).ok().filter(End::possible);
            self.end = Some(end.ok_or(Failed::Damaged("its end cannot be true"))?);
        }
        let stored = self.end.as_ref().map(|end| end.chunks);
        // Of a log that ended, a number past its last chunk is its end.
        let within = |number: u32| stored.map_or(number, |stored| number.min(stored));
        if let Some(Where::From(from)) = wanted {
            (self.first, self.next) = (within(from), within(from));
            while self.next < stored.unwrap_or(u32::MAX) && self.has_room() {
                let Some(chunk) = self.chunk(storage, prefix, self.next).await? else { break };
                if !self.fits(&chunk) {
                    break;
                }
                self.chunks.push_back(chunk);
                self.next += 1;
            }
            return Ok(());
        }
        let before = match (wanted, stored) {
            (Some(Where::Before(before)), _) => within(before),
            (_, Some(stored)) => stored,
            _ => count(storage, prefix).await?,
        };
        (self.first, self.next) = (before, before);
        while self.first > 0 && self.has_room() {
            let Some(chunk) = self.chunk(storage, prefix, self.first - 1).await? else { break };
            if !self.fits(&chunk) {
                break;
            }
            self.chunks.push_front(chunk);
            self.first -= 1;
        }
        Ok(())
    }

    /// Room for one more chunk of the size the agent cuts.
    fn has_room(&self) -> bool {
        self.chunks.len() < MOST_CHUNKS && self.bytes + CHUNK <= MOST_TEXT
    }

    /// Counts the chunk in, if it is not too long for what is left.
    fn fits(&mut self, chunk: &[u8]) -> bool {
        let fits = self.bytes + chunk.len() <= MOST_TEXT;
        self.bytes += if fits { chunk.len() } else { 0 };
        fits
    }

    /// The chunk of this number, `None` if it is not stored. One that the end counts must be.
    async fn chunk(&self, storage: &Storage, prefix: &str, number: u32) -> Result<Option<Vec<u8>>, Failed> {
        let found = get(storage, &format!("{prefix}{}", log_chunk(number)), MOST_CHUNK).await?;
        if found.is_none() && self.end.is_some() {
            return Err(Failed::Damaged("a chunk that its end counts is not stored"));
        }
        Ok(found)
    }

    pub fn answer(self) -> console::TaskLog {
        let end = self.end.as_ref();
        console::TaskLog {
            first: self.first,
            next: self.next,
            ended: end.is_some_and(|end| self.next >= end.chunks),
            cut: end.is_some_and(|end| end.cut),
            bytes: end.map_or(0, |end| end.bytes),
            text: Vec::from(self.chunks).concat(),
        }
    }
}

/// The object at `key`, `None` if nothing is there.
async fn get(storage: &Storage, key: &str, most: usize) -> Result<Option<Vec<u8>>, Failed> {
    storage.get(key, most, SystemTime::now()).await.map_err(|fault| {
        if fault == longer_than(most) {
            Failed::Damaged("an object of it is longer than an agent writes")
        } else {
            Failed::Store(fault)
        }
    })
}

/// How many chunks a log without an end has: the numbers below that are stored and no others, as they are written in
/// order. Asks for numbers that double, then halves the gap, [`PROBES`] times at most. Of a log with more chunks than
/// that finds the answer is smaller: that of chunks which are stored, from which a reader goes on.
async fn count(storage: &Storage, prefix: &str) -> Result<u32, Failed> {
    // All below `stored` are there; `absent` is not.
    let (mut stored, mut absent) = (0u32, None::<u32>);
    for _ in 0..PROBES {
        let number = match absent {
            None => stored.saturating_mul(2),
            Some(absent) if absent > stored => stored + (absent - stored) / 2,
            Some(_) => break,
        };
        let key = format!("{prefix}{}", log_chunk(number));
        if storage.exists(&key, SystemTime::now()).await.map_err(Failed::Store)? {
            stored = number.saturating_add(1);
        } else {
            absent = Some(number);
        }
    }
    Ok(stored)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use ostro_blob::testing;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;

    /// A store that has the chunks below `chunks`, and counts what it is asked.
    async fn chunks_below(chunks: u32, asked: Arc<AtomicU32>) -> Storage {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let storage = testing::storage(&format!("http://{}", listener.local_addr().unwrap()));
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut head = [0; 4096];
                let read = stream.read(&mut head).await.unwrap();
                let line = String::from_utf8_lossy(&head[..read]).lines().next().unwrap().to_owned();
                let target = line.split(' ').nth(1).unwrap();
                let number: u32 = target.rsplit_once('/').unwrap().1.parse().unwrap();
                asked.fetch_add(1, Ordering::SeqCst);
                let status = if number < chunks { "200 OK" } else { "404 Not Found" };
                let answer = format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\n\r\n");
                stream.write_all(answer.as_bytes()).await.unwrap();
            }
        });
        storage
    }

    #[tokio::test]
    async fn the_newest_chunk_is_found_in_24_requests_at_most() {
        // The last two are more than 24 requests can tell apart: the answer is below, never above.
        for (chunks, exact) in
            [(0, true), (1, true), (3, true), (64, true), (4_094, true), (4_095, false), (100_000, false)]
        {
            let asked = Arc::new(AtomicU32::new(0));
            let found = count(&chunks_below(chunks, asked.clone()).await, "log/").await.unwrap();
            let asked = asked.load(Ordering::SeqCst);
            assert!(asked <= PROBES, "{chunks} chunks took {asked} requests");
            if exact {
                assert_eq!(found, chunks);
            } else {
                assert!(found <= chunks && found > chunks / 2, "{found} of {chunks}");
            }
        }
    }
}
