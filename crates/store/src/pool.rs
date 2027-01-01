//! The pools of this crate. A connection can fall silent: the host at its other end vanished, or something between
//! drops what is sent, and nothing closes it. sqlx does not notice. It waits without end for the answer to a statement,
//! and to the ping with which it takes a connection back, which keeps the connection's place in the pool; nor does it
//! set keepalives on its sockets. So each of these waits has a limit here, and a connection that exceeds it is dropped.

use std::io;
use std::ops::{Deref, DerefMut};
use std::time::Duration;

use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, PgPoolOptions};
use sqlx::{Connection, Error, Postgres};
use tokio::time::{Instant, timeout, timeout_at};

/// How long an idle connection has to show that it still answers, before it is used. Well within every pool's wait for
/// a connection, so that there is time left to make another.
const CHECK: Duration = Duration::from_secs(1);
/// How much longer than Postgres itself this side waits for a statement: while Postgres is there, its refusal comes
/// first. Postgres' limit counts neither the time it takes to send the statement nor the wait of a commit for a
/// synchronous standby, and this one does.
const LATE: Duration = Duration::from_secs(5);

/// Not an executor as sqlx's pool is, so that a statement either has a limit, by [`Pool::run`], or stands where
/// [`Pool::acquire`] asks the caller for one.
#[derive(Debug, Clone)]
pub(crate) struct Pool {
    pool: PgPool,
    answer: Duration,
}

impl Pool {
    /// Connects to nothing yet. `longest` is how long Postgres lets a statement run.
    pub fn new(pool: PgPoolOptions, options: PgConnectOptions, longest: Duration) -> Self {
        let options = options.options([("statement_timeout", longest.as_millis().to_string())]);
        // In the place of sqlx's own check, which takes all of the wait for a connection if no answer comes, and then
        // fails whoever waits.
        let pool = pool.test_before_acquire(false).before_acquire(|connection, _| {
            let answer = timeout(CHECK, connection.ping());
            Box::pin(async { answer.await.unwrap_or_else(|_| Err(silent(CHECK))).map(|()| true) })
        });
        Self { pool: pool.connect_lazy_with(options), answer: longest + LATE }
    }

    pub fn connect_options(&self) -> PgConnectOptions {
        (*self.pool.connect_options()).clone()
    }

    /// Runs a statement, or a few that take no longer together than one may. Without an answer the connection is
    /// dropped, and its place in the pool is free, this long after the first began, whenever the caller gave up.
    pub async fn run<T, E: From<Error>>(
        &self,
        work: impl AsyncFnOnce(&mut PgConnection) -> Result<T, E>,
    ) -> Result<T, E> {
        let mut session = self.acquire().await?;
        let until = Instant::now() + self.answer;
        session.until = Some(until);
        if let Ok(answer) = timeout_at(until, work(&mut session)).await {
            return answer;
        }
        Err(silent(self.answer).into())
    }

    /// For statements whose caller limits the time they take, all of them together.
    pub async fn acquire(&self) -> Result<Session, Error> {
        Ok(Session { connection: self.pool.acquire().await?, answer: self.answer, until: None })
    }
}

/// A connection of the pool.
pub(crate) struct Session {
    connection: PoolConnection<Postgres>,
    answer: Duration,
    /// When the last answer is due. `None`: nobody noted when the last statement began, so it counts from the drop.
    until: Option<Instant>,
}

impl Deref for Session {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        &self.connection
    }
}

impl DerefMut for Session {
    fn deref_mut(&mut self) -> &mut PgConnection {
        &mut self.connection
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // What sqlx does when a connection is dropped, but for the limit. Whoever gave up a statement leaves it
        // running, and the place stays taken for as long as Postgres may be at it: a pool that was free sooner would
        // open ever more sessions, just when the database is slow.
        let until = self.until.unwrap_or_else(|| Instant::now() + self.answer);
        tokio::spawn(timeout_at(until, self.connection.return_to_pool()));
    }
}

fn silent(waited: Duration) -> Error {
    Error::Io(io::Error::new(io::ErrorKind::TimedOut, format!("no answer within {waited:?}")))
}
