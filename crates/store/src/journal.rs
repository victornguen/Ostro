//! The facts journal: the leader appends batches of facts in fenced transactions, standbys and readers tail them.
//! The store does not read facts: it keeps the kind and the bytes that the core encoded.

use std::collections::HashSet;
use std::io;
use std::time::Duration;

use ostro_core::model::{Ms, RunId};
use sqlx::postgres::{PgConnectOptions, PgConnection, PgListener, PgPoolOptions};
use sqlx::{AssertSqlSafe, ConnectOptions, Connection};
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use tracing::warn;

use crate::audit::{NewAudit, as_json};
use crate::pool::Pool;
use crate::{Database, Journal, PLAIN_NAME, Store, StoreError, journal_options, millis};

/// A batch with more rows than this would take long enough to write to cost the lease.
pub const MOST_ROWS: usize = 5_000;
/// Bytes of one batch, in payloads and audit rows, for the same reason.
pub const MOST_BYTES: usize = 16 * 1024 * 1024;
/// The part of [`Store::append`] that writes the audit rows.
const AUDITED: &str = ", audited as (
                       insert into audit (shard, at, epoch, actor, proven, groups, via, action, target, details)
                       select l.shard, from_ms(a.at), $2, a.actor, a.proven, a.groups, a.via, a.action, a.target,
                              a.details
                       from lease l,
                            rows from (jsonb_to_recordset($12::jsonb) as (at bigint, actor text, proven text,
                                groups text[], via text, action text, target text, details jsonb))
                            with ordinality as a (at, actor, proven, groups, via, action, target, details, n)
                       order by a.n
                   )";
/// Of the journal and of the audit record alike.
const DAYS_AHEAD: i32 = 7;

/// What became of the days that are old enough to go.
#[derive(Debug, Clone, Default, PartialEq, Eq, sqlx::FromRow)]
pub struct OldDays {
    /// How many were dropped, or would be.
    pub gone: i32,
    /// How many more the next call can drop.
    pub more: i32,
    /// How many wait, for an archive or for a snapshot.
    pub waiting: i32,
    /// The newest of `gone`, as `2026-12-31`.
    pub up_to: Option<String>,
}
const CHANNEL: &str = "ostro_journal";
/// How long one notification may take, a new session for it included. sqlx sets no limit, and a host may vanish.
const TELL: Duration = Duration::from_secs(2);
/// The pause after one that failed.
const TELL_AGAIN: Duration = Duration::from_secs(1);
/// How long it may take until a tail listens, its connection included, for the same reason.
const LISTEN: Duration = Duration::from_secs(10);

/// Facts of shard `$1` after seq `$2` for which `$only` holds, in ascending seq: at most `$3`, and none that takes their
/// payloads over `$4` bytes but the first. Beside each what `$before` selects. One statement, so that this is of the same
/// journal as the page. A payload's length is known without reading it, and the ones that are left out are not read.
macro_rules! page {
    ($before:literal, $only:literal) => {
        concat!(
            "select seq, to_ms(at), kind, payload, (",
            $before,
            ") from (
                 select seq, at, kind, payload,
                        sum(octet_length(payload)) over (order by seq rows unbounded preceding) as bytes
                 from fact where shard = $1 and seq > $2 ",
            $only,
            " order by seq limit $3
             ) page
             where bytes <= $4 or bytes = octet_length(payload) order by page.seq"
        )
    };
}
pub(crate) use page;

/// Of [`page!`]: seq, time, kind, payload and what is beside them.
pub(crate) type PageRow = (i64, Ms, String, Vec<u8>, Option<i64>);

/// The lease, as the takeover left it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Held {
    pub epoch: i64,
    /// The journal continues after this seq.
    pub last_seq: i64,
    /// The database's clock at the takeover: all leaders read the same clock. It can still be set back, or differ
    /// after a database failover, so the caller keeps the times it journals from going back. Of a journal in memory
    /// it is this machine's clock.
    pub now: Ms,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub seq: i64,
    pub at: Ms,
    pub kind: String,
    pub payload: Vec<u8>,
}

/// What [`Store::read_page`] gives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    /// The time of the fact right before the page, for a reader that has to know whether this is still the journal it
    /// read that fact in. `None`: the journal no longer has it, or the page is empty.
    pub before: Option<Ms>,
    pub facts: Vec<Entry>,
}

#[derive(Debug, Clone, Copy)]
pub struct NewFact<'a> {
    pub at: Ms,
    pub kind: &'a str,
    pub payload: &'a [u8],
}

#[derive(Debug, Clone, Copy)]
pub struct NewKey<'a> {
    pub flow: &'a str,
    pub key: &'a str,
    pub run: RunId,
    pub generation: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaderInfo {
    pub epoch: i64,
    pub holder: String,
    /// Where clients reach the leader.
    pub address: String,
    pub last_seq: i64,
}

/// Notifications of commits to one shard's journal.
pub struct Tail {
    /// `None`: of a journal in memory, or in a database that tells nobody.
    listener: Option<PgListener>,
    shard: i16,
}

impl Tail {
    /// The newest `last_seq` after a commit. Notifications sent while the connection was down are lost without a word,
    /// so callers also poll. After an error, begin again with [`Store::listen`]. Where [`Store::notifies`] is false it
    /// never returns.
    pub async fn recv(&mut self) -> Result<i64, StoreError> {
        // Only followers wait for this, and they poll too, which is all they have in YugabyteDB; the one node of a
        // journal in memory soon leads, and then needs no telling. An error would be reported and tried again for ever,
        // and an answer without a commit would have the caller spin.
        // ponytail: wake it from `append` when several nodes in one process must follow each other within a poll.
        let Some(listener) = &mut self.listener else { return std::future::pending().await };
        loop {
            // `None`: the connection is gone. sqlx would make another and wait for that to listen without a limit.
            let Some(notification) = listener.try_recv().await? else {
                return Err(sqlx::Error::from(io::Error::from(io::ErrorKind::ConnectionReset)).into());
            };
            if let Some((shard, seq)) = notification.payload().split_once(':')
                && shard.parse() == Ok(self.shard)
                && let Ok(seq) = seq.parse()
            {
                return Ok(seq);
            }
        }
    }
}

impl Store {
    /// The leader's own connection. Its sessions carry `holder` as their application name, which is how the next
    /// leader finds and ends them; holder names must differ between processes. The timeouts keep a takeover from
    /// waiting on a leader that froze or vanished in the middle of a batch.
    pub async fn connect_as(url: &str, shard: i16, holder: &str) -> Result<Self, StoreError> {
        check_holder(holder)?;
        let options = journal_options(url)?;
        let plain = options.clone();
        // sqlx cannot set keepalives on its side; the server's settings let Postgres drop a leader that vanished.
        let options = options.application_name(holder).options([
            // Overrides a weaker default of the database or role: effects follow a commit only once a synchronous
            // standby has it.
            ("synchronous_commit", "on"),
            ("lock_timeout", "1s"),
            ("idle_in_transaction_session_timeout", "5s"),
            ("tcp_keepalives_idle", "5"),
            ("tcp_keepalives_interval", "1"),
            ("tcp_keepalives_count", "3"),
        ]);
        let pool = PgPoolOptions::new().max_connections(1).acquire_timeout(Duration::from_secs(5));
        let pool = Pool::new(pool, options, Duration::from_secs(5));
        // So that a name that Postgres refuses is refused here, too. Whether the database is fit is for the plain store
        // to ask: a standby gets here each time it finds the lease free.
        let database = pool.run(Database::kind).await?;
        let mut store = Self { journal: Journal::Postgres(pool), shard, database: Some(database), committed: None };
        // In YugabyteDB notifications are early access and off by default. With their flag on and databases colocated
        // by default, a server fails for ever to make the table they need, and logs it until the disk is full. So the
        // store never uses them there, whatever the flag: nobody is told, and nobody listens.
        if store.notifies() {
            let (committed, commits) = watch::channel(0);
            tokio::spawn(tell(plain, shard, commits));
            store.committed = Some(committed);
        }
        Ok(store)
    }

    /// Takes the lease if it has expired, or nobody ever held it, by the database's clock. Only on a store from
    /// [`Store::connect_as`] with the same `holder`. Ends the sessions of the holder it replaces first, so a frozen
    /// old leader cannot hold the lock on the lease row. Every takeover adds 1 to the epoch.
    ///
    /// Once the caller stops waiting for this call, the lease is not taken any more, unless the `COMMIT` was sent
    /// already.
    ///
    /// A journal in memory has no sessions to end or to tell holders apart by: any clone may ask for any holder.
    pub async fn take_over(&self, holder: &str, address: &str, lasts: Duration) -> Result<Option<Held>, StoreError> {
        let pool = match &self.journal {
            Journal::Postgres(pool) => pool,
            Journal::Memory(memory) => return memory.take_over(holder, address, lasts),
        };
        // The next takeover ends the sessions named like the holder: a holder that its sessions are not named after
        // would make it end the wrong ones, or none.
        let sql = "select current_setting('application_name') = $1";
        if !pool.run(async |c| sqlx::query_scalar::<_, bool>(sql).bind(holder).fetch_one(c).await).await? {
            return Err(StoreError::Holder(holder.to_owned()));
        }
        // Reads without a lock: a standby that asks while the lease is held must neither wait for a batch nor end
        // anyone's session. Judging the lease and ending the sessions in one statement leaves no time between them
        // for the old holder to renew. Waits up to a second for each session to be gone. The session of this takeover
        // is spared, so a holder can take its own expired lease back.
        let sql = "select e.expired, (select count(pg_terminate_backend(a.pid, 1000)) from pg_stat_activity a
                                      where e.expired and a.application_name = l.holder
                                        and a.datname = current_database() and a.pid <> pg_backend_pid())
                   from core_lease l, lateral (select l.expires_at < clock_timestamp() as expired) e
                   where l.shard = $1";
        let row: Option<(bool, i64)> =
            pool.run(async |c| sqlx::query_as(sql).bind(self.shard).fetch_optional(c).await).await?;
        if let Some((false, _)) = row {
            return Ok(None);
        }
        // Two standbys may get here at once: the second waits for the first, then finds the lease held.
        let sql = "insert into core_lease as l (shard, epoch, holder, address, last_seq, expires_at)
                   values ($1, 1, $2, $3, 0, clock_timestamp() + $4 * interval '1 millisecond')
                   on conflict (shard) do update
                   set epoch = l.epoch + 1, holder = excluded.holder, address = excluded.address,
                       expires_at = excluded.expires_at
                   where l.expires_at < clock_timestamp()
                   returning epoch, last_seq, to_ms(clock_timestamp())";
        let query = sqlx::query_as(sql).bind(self.shard).bind(holder).bind(address).bind(millis(lasts));
        // Not by itself, though it is one statement: one that commits when it is done would take the lease for a caller
        // who is gone by then, if it got the row late. And in YugabyteDB nobody would end the wait in time.
        let row: Option<(i64, i64, i64)> = pool
            .run(async |c| {
                let mut taking = c.begin().await?;
                let row = query.fetch_optional(&mut *taking).await?;
                taking.commit().await?;
                Ok::<_, sqlx::Error>(row)
            })
            .await?;
        Ok(row.map(|(epoch, last_seq, now)| Held { epoch, last_seq, now }))
    }

    /// Commits a batch in one transaction: the lease statement checks the epoch and that the journal still ends at
    /// `prev_seq`, moves it to `prev_seq + facts.len()` and renews the lease; then the facts with the seqs after
    /// `prev_seq`, the run keys and the audit rows. An empty batch only renews, and one may have audit rows alone.
    /// Returns the new `last_seq`; the notification of it follows by itself ([`tell`]).
    ///
    /// [`StoreError::Unknown`] means the batch may or may not be in the journal: the caller must step down and must
    /// not assume either. A caller that stops waiting for this call has to treat that the same way.
    pub async fn append(
        &self,
        epoch: i64,
        prev_seq: i64,
        facts: &[NewFact<'_>],
        keys: &[NewKey<'_>],
        audit: &[NewAudit],
        lasts: Duration,
    ) -> Result<i64, StoreError> {
        let rows = facts.len() + keys.len() + audit.len();
        let bytes = facts.iter().map(|fact| fact.payload.len()).chain(audit.iter().map(NewAudit::bytes)).sum();
        if rows > MOST_ROWS || bytes > MOST_BYTES {
            return Err(StoreError::TooBig { rows, bytes });
        }
        let pool = match &self.journal {
            Journal::Postgres(pool) => pool,
            Journal::Memory(memory) => return memory.append(epoch, prev_seq, facts, keys, audit, lasts),
        };
        // Seqs and the new `last_seq` come from the same array, in SQL: no caller can commit a gap or a repeat.
        // Most batches have no audit row, and leave that table and its locks alone.
        let audited = if audit.is_empty() { "" } else { AUDITED };
        let sql = format!(
            "with lease as (
                       update core_lease
                       set last_seq = $3 + cardinality($5::bigint[]),
                           expires_at = clock_timestamp() + $4 * interval '1 millisecond'
                       where shard = $1 and epoch = $2 and last_seq = $3
                       returning shard, last_seq
                   ), facts as (
                       insert into fact (shard, seq, at, kind, payload)
                       select l.shard, $3 + f.n, from_ms(f.at), f.kind, f.payload
                       from lease l,
                            unnest($5::bigint[], $6::text[], $7::bytea[]) with ordinality as f (at, kind, payload, n)
                   ), keys as (
                       insert into run_key (shard, flow_id, run_key, run_id, generation)
                       select l.shard, k.flow, k.key, k.run, k.generation
                       from lease l,
                            unnest($8::text[], $9::text[], $10::bigint[], $11::integer[])
                                as k (flow, key, run, generation)
                   ){audited}
                   select last_seq from lease"
        );
        let mut query = sqlx::query_scalar(AssertSqlSafe(sql))
            .bind(self.shard)
            .bind(epoch)
            .bind(prev_seq)
            .bind(millis(lasts))
            .bind(facts.iter().map(|fact| fact.at).collect::<Vec<_>>())
            .bind(facts.iter().map(|fact| fact.kind).collect::<Vec<_>>())
            .bind(facts.iter().map(|fact| fact.payload).collect::<Vec<_>>())
            .bind(keys.iter().map(|key| key.flow).collect::<Vec<_>>())
            .bind(keys.iter().map(|key| key.key).collect::<Vec<_>>())
            .bind(keys.iter().map(|key| key.run).collect::<Vec<_>>())
            .bind(keys.iter().map(|key| key.generation).collect::<Vec<_>>());
        if !audit.is_empty() {
            query = query.bind(as_json(audit));
        }
        // Until `COMMIT` is sent, a failure leaves nothing behind: the transaction cannot commit without it.
        let mut session = pool.acquire().await?;
        let mut batch = session.begin().await?;
        let last_seq: Option<i64> = match query.fetch_optional(&mut *batch).await {
            Ok(last_seq) => last_seq,
            Err(error) => {
                let clash = match twice(&error) {
                    Twice::No => false,
                    Twice::Named(constraint) => constraint == "run_key_pkey",
                    Twice::Somewhere => {
                        // The error stands if the keys cannot be looked up: it is as true.
                        batch.rollback().await.is_ok() && self.any_key(&mut session, keys).await.unwrap_or_default()
                    }
                };
                let why = error.to_string();
                return Err(if clash { StoreError::KeyClash(why) } else { StoreError::Database(error) });
            }
        };
        let Some(last_seq) = last_seq else {
            return Err(StoreError::Fenced(epoch)); // dropping `batch` rolls it back
        };
        // Even an error answer to `COMMIT` does not prove an abort: a session ended while it waits for the
        // synchronous standby has already committed locally.
        batch.commit().await.map_err(StoreError::Unknown)?;
        if let Some(committed) = &self.committed {
            committed.send_replace(last_seq);
        }
        Ok(last_seq)
    }

    /// Whether one of these keys is taken, or asked for twice. No key is ever deleted, so one that a batch failed on is
    /// there.
    async fn any_key(&self, connection: &mut PgConnection, keys: &[NewKey<'_>]) -> Result<bool, sqlx::Error> {
        let mut asked = HashSet::new();
        if !keys.iter().all(|key| asked.insert((key.flow, key.key))) {
            return Ok(true);
        }
        let sql = "select exists (select from run_key r join unnest($2::text[], $3::text[]) as k (flow, key)
                                  on r.flow_id = k.flow and r.run_key = k.key
                                  where r.shard = $1)";
        sqlx::query_scalar(sql)
            .bind(self.shard)
            .bind(keys.iter().map(|key| key.flow).collect::<Vec<_>>())
            .bind(keys.iter().map(|key| key.key).collect::<Vec<_>>())
            .fetch_one(connection)
            .await
    }

    /// Planned hand-off: the holder lets its lease end now, so a standby can take over at once.
    pub async fn release(&self, epoch: i64) -> Result<(), StoreError> {
        let pool = match &self.journal {
            Journal::Postgres(pool) => pool,
            Journal::Memory(memory) => return memory.release(epoch),
        };
        let sql = "update core_lease set expires_at = clock_timestamp() where shard = $1 and epoch = $2";
        let done = pool.run(async |c| sqlx::query(sql).bind(self.shard).bind(epoch).execute(c).await).await?;
        if done.rows_affected() == 1 { Ok(()) } else { Err(StoreError::Fenced(epoch)) }
    }

    /// Where the journal ends, whoever leads; 0 while nobody ever has.
    pub async fn last_seq(&self) -> Result<i64, StoreError> {
        let pool = match &self.journal {
            Journal::Postgres(pool) => pool,
            Journal::Memory(memory) => return Ok(memory.last_seq()),
        };
        let sql = "select last_seq from core_lease where shard = $1";
        let seq: Option<i64> =
            pool.run(async |c| sqlx::query_scalar(sql).bind(self.shard).fetch_optional(c).await).await?;
        Ok(seq.unwrap_or(0))
    }

    /// The facts of [`Store::read_page`].
    pub async fn read_after(&self, seq: i64, limit: i64) -> Result<Vec<Entry>, StoreError> {
        Ok(self.read_page(seq, limit).await?.facts)
    }

    /// Facts after `seq`, in ascending seq: at most `limit`, and none that takes their payloads over [`MOST_BYTES`]
    /// but the first, without which a reader would never get past it. So only an empty page is the journal's end.
    pub async fn read_page(&self, seq: i64, limit: i64) -> Result<Page, StoreError> {
        let pool = match &self.journal {
            Journal::Postgres(pool) => pool,
            Journal::Memory(memory) => return Ok(memory.read_page(seq, limit)),
        };
        let sql = page!("select to_ms(b.at) from fact b where b.shard = $1 and b.seq = $2", "");
        let query = sqlx::query_as(sql).bind(self.shard).bind(seq).bind(limit).bind(MOST_BYTES as i64);
        let rows: Vec<PageRow> = pool.run(async |c| query.fetch_all(c).await).await?;
        let before = rows.first().and_then(|row| row.4);
        let facts = rows.into_iter().map(|(seq, at, kind, payload, _)| Entry { seq, at, kind, payload }).collect();
        Ok(Page { before, facts })
    }

    /// Hears of every commit to this shard's journal, on a connection beside the store's own. Not for a store from
    /// [`Store::connect_as`]: it would listen under the leader's name, and a takeover ends the sessions of that name.
    pub async fn listen(&self) -> Result<Tail, StoreError> {
        let pool = match &self.journal {
            Journal::Postgres(pool) => pool,
            Journal::Memory(_) => return Ok(Tail { listener: None, shard: self.shard }),
        };
        if !self.notifies() {
            return Ok(Tail { listener: None, shard: self.shard }); // as in `connect_as`
        }
        // A listener that is dropped gives its connection back by a statement that sqlx waits for without a limit, so
        // one that fell silent would keep a place of the store's for good.
        let own = PgPoolOptions::new().max_connections(1).acquire_timeout(LISTEN);
        let own = own.connect_lazy_with(pool.connect_options());
        let listen = async {
            let mut listener = PgListener::connect_with(&own).await?;
            listener.eager_reconnect(false); // `recv` says that the connection is gone
            listener.listen(CHANNEL).await?;
            Ok::<_, sqlx::Error>(listener)
        };
        let listener = timeout(LISTEN, listen).await.map_err(|_| StoreError::Slow)??;
        Ok(Tail { listener: Some(listener), shard: self.shard })
    }

    pub async fn find_key(&self, flow: &str, key: &str) -> Result<Option<RunId>, StoreError> {
        let pool = match &self.journal {
            Journal::Postgres(pool) => pool,
            Journal::Memory(memory) => return Ok(memory.find_key(flow, key)),
        };
        let sql = "select run_id from run_key where shard = $1 and flow_id = $2 and run_key = $3";
        Ok(pool
            .run(async |c| sqlx::query_scalar(sql).bind(self.shard).bind(flow).bind(key).fetch_optional(c).await)
            .await?)
    }

    /// The current leader; `None` when the lease has expired or was never taken.
    pub async fn leader(&self) -> Result<Option<LeaderInfo>, StoreError> {
        let pool = match &self.journal {
            Journal::Postgres(pool) => pool,
            Journal::Memory(memory) => return Ok(memory.leader()),
        };
        let sql = "select epoch, holder, address, last_seq from core_lease
                   where shard = $1 and expires_at >= clock_timestamp()";
        let row: Option<(i64, String, String, i64)> =
            pool.run(async |c| sqlx::query_as(sql).bind(self.shard).fetch_optional(c).await).await?;
        Ok(row.map(|(epoch, holder, address, last_seq)| LeaderInfo { epoch, holder, address, last_seq }))
    }

    /// The epoch of the lease, held or run out, and the database's time. Locks nothing. `None`: nobody led yet.
    pub async fn epoch_and_time(&self) -> Result<Option<(i64, Ms)>, StoreError> {
        let pool = match &self.journal {
            Journal::Postgres(pool) => pool,
            Journal::Memory(memory) => return Ok(memory.leader().map(|leader| (leader.epoch, crate::memory::wall()))),
        };
        let sql = "select epoch, (extract(epoch from now()) * 1000)::bigint from core_lease where shard = $1";
        Ok(pool.run(async |c| sqlx::query_as(sql).bind(self.shard).fetch_optional(c).await).await?)
    }

    /// Keeps the latest three: one bad snapshot still leaves older ones to recover from. Partitions are dropped only
    /// up to the oldest of them, so each stays usable.
    pub async fn put_snapshot(&self, seq: i64, body: &[u8]) -> Result<(), StoreError> {
        let pool = match &self.journal {
            Journal::Postgres(pool) => pool,
            Journal::Memory(memory) => return memory.put_snapshot(seq, body),
        };
        // A snapshot of a seq the journal has not reached would let partitions go that no snapshot covers. The same
        // seq again keeps the first body: both are the same folded state.
        let sql = "insert into snapshot as s (shard, seq, body)
                   select $1, $2, $3 where $2 <= (select last_seq from core_lease where shard = $1)
                   on conflict (shard, seq) do update set body = s.body";
        let done = pool.run(async |c| sqlx::query(sql).bind(self.shard).bind(seq).bind(body).execute(c).await).await?;
        if done.rows_affected() == 0 {
            return Err(StoreError::SnapshotAhead(seq));
        }
        let sql = "delete from snapshot where shard = $1
                   and seq < (select seq from snapshot where shard = $1 order by seq desc offset 2 limit 1)";
        pool.run(async |c| sqlx::query(sql).bind(self.shard).execute(c).await).await?;
        Ok(())
    }

    pub async fn latest_snapshot(&self) -> Result<Option<(i64, Vec<u8>)>, StoreError> {
        let pool = match &self.journal {
            Journal::Postgres(pool) => pool,
            Journal::Memory(memory) => return Ok(memory.latest_snapshot()),
        };
        let sql = "select seq, body from snapshot where shard = $1 order by seq desc limit 1";
        Ok(pool.run(async |c| sqlx::query_as(sql).bind(self.shard).fetch_optional(c).await).await?)
    }

    /// Creates the partitions of today and of the coming days, of the journal and of the audit record. Without one for
    /// the day of a fact or of an audit row, its batch cannot be committed. Whoever reads one of the tables meanwhile, in
    /// a transaction that stays open, makes this fail if a day is missing.
    pub async fn keep_partitions(&self) -> Result<(), StoreError> {
        self.make_partitions(DAYS_AHEAD).await
    }

    /// The same for today alone, which is all that a term needs to begin. If they are there it takes no lock and only
    /// reads.
    pub async fn keep_today(&self) -> Result<(), StoreError> {
        self.make_partitions(0).await
    }

    async fn make_partitions(&self, days_ahead: i32) -> Result<(), StoreError> {
        // In memory nothing is split by day.
        let Journal::Postgres(pool) = &self.journal else { return Ok(()) };
        // Each in a transaction of its own: while one waits for a lock, the other's must not be held.
        for (table, make) in
            [("fact", "select keep_fact_partitions($1)"), ("audit", "select keep_audit_partitions($1)")]
        {
            let mut tries = self.tries();
            while let Err(error) = pool.run(async |c| make_missing(c, table, make, days_ahead).await).await {
                tries.again(error.into()).await?;
            }
        }
        Ok(())
    }

    /// Drops at most 8 days of the journal that ended more than `days` days ago, the oldest first: those whose facts the
    /// oldest kept snapshot of every shard covers, and which every shard that archives has archived. Postgres warns of
    /// those that wait for their archive. Locks the journal for a moment. [`StoreError::locked`] if somebody reads it in
    /// a transaction that stays open: nothing is dropped then. In YugabyteDB it is that now and then with nobody there,
    /// hence [`Store::tries`].
    pub async fn drop_old_fact_partitions(&self, days: i32) -> Result<OldDays, StoreError> {
        self.old_days("select dropped as gone, free as more, waiting, up_to::text from drop_old_fact_days($1)", days)
            .await
    }

    /// What [`Store::drop_old_fact_partitions`] would drop if it were called until nothing is left. Only reads.
    pub async fn old_fact_partitions(&self, days: i32) -> Result<OldDays, StoreError> {
        let sql = "select (count(*) filter (where waits_for is null))::int as gone, 0 as more,
                          count(waits_for)::int as waiting, (max(day) filter (where waits_for is null))::text as up_to
                   from old_fact_days($1)";
        self.old_days(sql, days).await
    }

    /// As [`Store::drop_old_fact_partitions`], of the audit record. Nothing keeps an old day of it.
    pub async fn drop_old_audit_partitions(&self, days: i32) -> Result<OldDays, StoreError> {
        let sql = "select dropped as gone, free as more, 0 as waiting, up_to::text from drop_old_audit_days($1)";
        self.old_days(sql, days).await
    }

    /// As [`Store::old_fact_partitions`], of the audit record.
    pub async fn old_audit_partitions(&self, days: i32) -> Result<OldDays, StoreError> {
        let sql =
            "select count(*)::int as gone, 0 as more, 0 as waiting, max(day)::text as up_to from old_audit_days($1)";
        self.old_days(sql, days).await
    }

    async fn old_days(&self, sql: &'static str, days: i32) -> Result<OldDays, StoreError> {
        // In memory nothing is dropped: no local run gets as old as what this lets go of.
        let Journal::Postgres(pool) = &self.journal else { return Ok(OldDays::default()) };
        Ok(pool.run(async |c| sqlx::query_as(sql).bind(days).fetch_one(c).await).await?)
    }
}

/// Calls the function `make` if the table lacks one of the days. The function would find out by itself, but by a change of
/// the schema for each day: after YugabyteDB has lost a node such a statement does not end for longer than a lease, also
/// where the day is there, while the catalog can be read as soon as rows can be written.
async fn make_missing(
    connection: &mut PgConnection,
    table: &str,
    make: &'static str,
    days_ahead: i32,
) -> Result<(), sqlx::Error> {
    // The days and their names as the function has them.
    let sql = "select bool_or(to_regclass($1 || '_' || to_char(current_date + n, 'YYYYMMDD')) is null)
               from generate_series(0, $2) n";
    if sqlx::query_scalar(sql).bind(table).bind(days_ahead).fetch_one(&mut *connection).await? {
        sqlx::query(make).bind(days_ahead).execute(connection).await?;
    }
    Ok(())
}

/// Notifies of commits, until the last clone of the leader's store is gone. Not in the batch's own transaction: Postgres
/// has one lock for the notifications of all its databases, which a transaction keeps until its commit is on disk and on
/// the synchronous standby, so a batch could time out behind the commit of another database. The commit of a transaction
/// that only notifies does not wait for the disk. Nor on the leader's connection, or the next batch would wait for that
/// lock.
///
/// A notification that cannot leave is lost, and that only delays: followers also read the journal by themselves.
async fn tell(options: PgConnectOptions, shard: i16, mut commits: watch::Receiver<i64>) {
    let options = options.application_name(PLAIN_NAME).options([
        // The wait for that lock comes in the commit, where `statement_timeout` no longer counts. Shorter than `TELL`,
        // so that a session given up on this side does not wait on.
        ("lock_timeout", "500ms"),
        ("tcp_keepalives_idle", "5"),
        ("tcp_keepalives_interval", "1"),
        ("tcp_keepalives_count", "3"),
    ]);
    let (mut session, mut failing) = (None, false);
    // While one notification waits, the commits after it come together in the next.
    while commits.changed().await.is_ok() {
        let notice = format!("{shard}:{}", *commits.borrow_and_update());
        let send = async {
            // Taken, and given back only when it worked: the next notification does not get a session that may be dead.
            let mut connection = match session.take() {
                Some(connection) => connection,
                None => options.connect().await?,
            };
            sqlx::query("select pg_notify($1, $2)").bind(CHANNEL).bind(notice).execute(&mut connection).await?;
            session = Some(connection);
            Ok::<_, sqlx::Error>(())
        };
        let error = match timeout(TELL, send).await {
            Ok(Ok(())) => {
                failing = false;
                continue;
            }
            Ok(Err(error)) => error.to_string(),
            Err(late) => late.to_string(),
        };
        // Once for each outage.
        if !failing {
            warn!("a notification of commits is lost, and followers learn of them only by reading on: {error}");
        }
        failing = true;
        // A leader commits up to a hundred times a second, and each time would be a new session.
        sleep(TELL_AGAIN).await;
    }
}

/// Whether an error says that a row is there twice, and of which constraint.
enum Twice<'a> {
    No,
    Named(&'a str),
    /// YugabyteDB says it in the text for people alone.
    Somewhere,
}

fn twice(error: &sqlx::Error) -> Twice<'_> {
    match error.as_database_error() {
        Some(error) if error.is_unique_violation() => error.constraint().map_or(Twice::Somewhere, Twice::Named),
        _ => Twice::No,
    }
}

/// Postgres cuts application names at 63 bytes and replaces what is not printable ASCII: such a name would never be
/// found again. Nor may it be the name of plain sessions, which a takeover would then end.
pub(crate) fn check_holder(holder: &str) -> Result<(), StoreError> {
    let printable = holder.bytes().all(|byte| byte.is_ascii_graphic());
    if holder.is_empty() || holder.len() > 63 || !printable || holder == PLAIN_NAME {
        return Err(StoreError::Holder(holder.to_owned()));
    }
    Ok(())
}
