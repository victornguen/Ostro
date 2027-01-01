//! Which days of the journal are archived. The journal hands a day's facts to an archiver and keeps its word that the day
//! is archived; from the first archiver of a shard on, no day of that shard is dropped without it
//! (`changes/0003_drop_only_archived_days.sql`). Where the facts go is not known here.

use std::fmt;

use sqlx::ConnectOptions;
use sqlx::postgres::PgConnection;

use crate::journal::{PageRow, page};
use crate::{Entry, Journal, MOST_BYTES, PLAIN_NAME, Store, StoreError};

/// The first half of the lock's key, the shard being the second. The numbers before it are history's lock and that of
/// the changes of the schema, which may be in the same database.
const LOCK: i32 = 1_751_741_302;

/// A UTC day of the journal. Prints as `YYYY-MM-DD`.
// As text, which orders as the days do: no crate for dates is needed to hand it from one query to the next.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Day(String);

impl fmt::Display for Day {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The record of a day: the archive has all of its facts from the first seq to the last.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchivedDay {
    pub day: Day,
    pub first_seq: i64,
    pub last_seq: i64,
}

/// The right to archive a shard's days. Lives on the one connection that holds the lock: when that goes, so does the
/// right, and nothing more is recorded. Bound the time you wait for a call: a host that vanished never answers.
#[derive(Debug)]
pub struct Archiver {
    connection: PgConnection,
    shard: i16,
}

impl Store {
    /// The right to archive, `None` while another session has it, and always `None` of a journal in memory.
    ///
    /// The first time it is given for a shard, archiving is on there for good: a day that is not recorded is not dropped
    /// any more, by any node. This waits for a drop that is running, no longer than the store's sessions wait for any
    /// lock (10 s from [`Store::connect`]): after that error, try again.
    pub async fn archiver(&self) -> Result<Option<Archiver>, StoreError> {
        let Journal::Postgres(pool) = &self.journal else { return Ok(None) };
        // Not under a leader's name, so that a takeover does not end it.
        let options = pool.connect_options().application_name(PLAIN_NAME).options([
            // As the projector's: Postgres drops the session of a node that vanished, and with it the lock.
            ("tcp_keepalives_idle", "5"),
            ("tcp_keepalives_interval", "1"),
            ("tcp_keepalives_count", "3"),
        ]);
        let mut connection = options.connect().await?;
        let sql = "select pg_try_advisory_lock($1, $2)";
        if !sqlx::query_scalar(sql).bind(LOCK).bind(i32::from(self.shard)).fetch_one(&mut connection).await? {
            return Ok(None);
        }
        let sql = "insert into fact_archiving (shard) values ($1) on conflict do nothing";
        sqlx::query(sql).bind(self.shard).execute(&mut connection).await?;
        Ok(Some(Archiver { connection, shard: self.shard }))
    }

    /// The first archived day with a fact after `seq`, for a reader who finds the journal's own facts gone there.
    pub async fn archived_after(&self, seq: i64) -> Result<Option<ArchivedDay>, StoreError> {
        let Journal::Postgres(pool) = &self.journal else { return Ok(None) };
        let sql = "select to_char(day, 'YYYY-MM-DD'), first_seq, last_seq from fact_archive
                   where shard = $1 and last_seq > $2 order by day limit 1";
        let row: Option<(String, i64, i64)> =
            pool.run(async |c| sqlx::query_as(sql).bind(self.shard).bind(seq).fetch_optional(c).await).await?;
        Ok(row.map(|(day, first_seq, last_seq)| ArchivedDay { day: Day(day), first_seq, last_seq }))
    }
}

impl Archiver {
    /// The oldest day that ended at least a full day ago and has a fact that is not archived. A day comes again when a
    /// late fact did, and is then to be archived whole.
    pub async fn next_day(&mut self) -> Result<Option<Day>, StoreError> {
        let sql = "select to_char(next_unarchived_fact_day($1), 'YYYY-MM-DD')";
        let day: Option<String> = sqlx::query_scalar(sql).bind(self.shard).fetch_one(&mut self.connection).await?;
        Ok(day.map(Day))
    }

    /// The day's facts after this seq, cut as [`Store::read_page`] cuts a page: only an empty one is the day's end. A
    /// journal's time never goes back as its seqs go up, so a day holds an unbroken row of seqs, and anything else is
    /// [`StoreError::Hole`].
    pub async fn facts(&mut self, day: &Day, after: i64, limit: i64) -> Result<Vec<Entry>, StoreError> {
        // Beside each fact: the last one of the day up to `after`, which is what the page has to follow.
        let sql = page!(
            "select b.seq from fact b where b.shard = $1 and b.seq <= $2
                 and b.at >= $5::date::timestamp at time zone 'utc'
                 and b.at < ($5::date + 1)::timestamp at time zone 'utc'
             order by b.seq desc limit 1",
            "and at >= $5::date::timestamp at time zone 'utc' and at < ($5::date + 1)::timestamp at time zone 'utc'"
        );
        let query = sqlx::query_as(sql).bind(self.shard).bind(after).bind(limit).bind(MOST_BYTES as i64).bind(&day.0);
        let rows: Vec<PageRow> = query.fetch_all(&mut self.connection).await?;
        let mut last = rows.first().and_then(|row| row.4);
        for &(next, ..) in &rows {
            if let Some(last) = last.filter(|last| last + 1 != next) {
                return Err(StoreError::Hole { day: day.clone(), after: last, next });
            }
            last = Some(next);
        }
        Ok(rows.into_iter().map(|(seq, at, kind, payload, _)| Entry { seq, at, kind, payload }).collect())
    }

    /// Records that the archive has the day's facts from `first_seq` to `last_seq`, in place of what was recorded of the
    /// day before. From now on they may be dropped, so call it once the archive has them for good.
    pub async fn record(&mut self, day: &Day, first_seq: i64, last_seq: i64) -> Result<(), StoreError> {
        // Both ends have to be facts of the day: a record past the last one would cover late ones that nobody has read.
        let sql = "insert into fact_archive as a (shard, day, first_seq, last_seq)
                   select $1, $2::date, min(seq), max(seq)
                   from fact where shard = $1 and seq in ($3, $4)
                        and at >= $2::date::timestamp at time zone 'utc'
                        and at < ($2::date + 1)::timestamp at time zone 'utc'
                   having min(seq) = $3 and max(seq) = $4
                   on conflict (shard, day) do update
                   set first_seq = excluded.first_seq, last_seq = excluded.last_seq, archived_at = now()";
        let query = sqlx::query(sql).bind(self.shard).bind(&day.0).bind(first_seq).bind(last_seq);
        let done = query.execute(&mut self.connection).await?;
        if done.rows_affected() == 0 {
            return Err(StoreError::NotOfDay { day: day.clone(), first_seq, last_seq });
        }
        Ok(())
    }
}
