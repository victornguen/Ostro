//! Who did what: a row beside each change that a caller asked for, in the same transaction. Rows beside the journal: no
//! fact of it, and no part of the core's state. No row is ever changed, and rows leave only by
//! whole days, once they are older than they are kept.

use std::time::Duration;

use ostro_core::model::Ms;
use serde_json::{Value as Json, json};
use sqlx::postgres::PgConnection;
use sqlx::{AssertSqlSafe, Connection, Postgres, QueryBuilder};
use tokio::time::timeout;

use crate::{Journal, Store, StoreError};

/// The most that the rows of one answer take, or one row alone: a client takes messages of 4 MiB.
const MOST_PAGE_BYTES: usize = 3 * 1024 * 1024;

/// How many rows are fetched at once: few, as one may have some 256 KiB, and a large page still takes only 21 fetches.
const FETCH: usize = 50;

/// How long an answer may take.
const ANSWER: Duration = Duration::from_secs(5);

/// `query_canceled`, by which Postgres ends what takes longer than `statement_timeout`.
pub(crate) const CANCELLED: &str = "57014";

/// The end of the year 9999.
const LAST_MS: Ms = 253_402_300_799_999;

/// Who asked for a change. All of it is empty where nobody is asked who they are.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Actor {
    pub name: String,
    /// The word for how the name was proven.
    pub proven: String,
    /// As they were at the call.
    pub groups: Vec<String>,
    /// The server that passed the call on, empty if the leader was called itself.
    pub via: String,
}

impl Actor {
    pub fn bytes(&self) -> usize {
        // Each group costs something of its own, an empty one too.
        let groups: usize = self.groups.iter().map(|group| group.len() + 4).sum();
        self.name.len() + self.proven.len() + groups + self.via.len()
    }
}

fn size(by: &Actor, action: &str, target: &str, details: &Json) -> usize {
    by.bytes() + action.len() + target.len() + details.to_string().len()
}

/// A row to write. The caller sees to it that no text has a zero character, which Postgres would refuse.
#[derive(Debug, Clone, PartialEq)]
pub struct NewAudit {
    pub at: Ms,
    pub by: Actor,
    /// The name of the call.
    pub action: &'static str,
    pub target: String,
    /// A small object of what was asked and what came of it.
    pub details: Json,
}

impl NewAudit {
    pub fn bytes(&self) -> usize {
        size(&self.by, self.action, &self.target, &self.details)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AuditRow {
    pub id: i64,
    pub at: Ms,
    pub epoch: i64,
    pub by: Actor,
    pub action: String,
    pub target: String,
    pub details: Json,
}

impl AuditRow {
    fn bytes(&self) -> usize {
        size(&self.by, &self.action, &self.target, &self.details)
    }
}

/// Which rows are wanted: each of these that is given has to hold.
#[derive(Debug, Clone, Default)]
pub struct AuditFilter {
    pub actor: Option<String>,
    pub action: Option<String>,
    pub target: Option<String>,
    pub since: Option<Ms>,
    /// Only what comes after this time and id in the order of the answer: the last row of the page before.
    pub before: Option<(Ms, i64)>,
}

impl AuditFilter {
    pub(crate) fn takes(&self, row: &AuditRow) -> bool {
        let is = |wanted: &Option<String>, text: &String| wanted.as_ref().is_none_or(|wanted| wanted == text);
        is(&self.actor, &row.by.name)
            && is(&self.action, &row.action)
            && is(&self.target, &row.target)
            && self.since.is_none_or(|since| row.at >= since)
            && self.before.is_none_or(|before| (row.at, row.id) < before)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AuditPage {
    /// The newest first.
    pub rows: Vec<AuditRow>,
    /// There are older ones that the filter takes.
    pub more: bool,
}

impl AuditPage {
    /// Of one row more than `limit`, if there are so many.
    pub(crate) fn of(mut rows: Vec<AuditRow>, limit: usize) -> Self {
        let mut bytes = 0;
        let fits = |row: &&AuditRow| {
            let first = bytes == 0;
            bytes += row.bytes();
            first || bytes <= MOST_PAGE_BYTES
        };
        let most = rows.iter().take(limit).take_while(fits).count();
        let more = rows.len() > most;
        rows.truncate(most);
        Self { rows, more }
    }
}

/// The rows as one parameter of a statement: lists of groups differ in length, and an array of arrays cannot.
pub(crate) fn as_json(rows: &[NewAudit]) -> String {
    let rows = rows.iter().map(|NewAudit { at, by, action, target, details }| {
        json!({"at": at, "actor": by.name, "proven": by.proven, "groups": by.groups, "via": by.via, "action": action,
               "target": target, "details": details})
    });
    Json::from_iter(rows).to_string()
}

/// Adds a row in the caller's transaction, which holds the lease row of `epoch`. At the database's time.
pub(crate) async fn add(
    writes: &mut PgConnection,
    (shard, epoch): (i16, i64),
    by: &Actor,
    (action, target, details): (&str, &str, Json),
) -> Result<(), sqlx::Error> {
    let sql = "insert into audit (shard, at, epoch, actor, proven, groups, via, action, target, details)
               values ($1, from_ms(to_ms(clock_timestamp())), $2, $3, $4, $5, $6, $7, $8, $9::jsonb)";
    let row = sqlx::query(sql).bind(shard).bind(epoch).bind(&by.name).bind(&by.proven).bind(&by.groups).bind(&by.via);
    row.bind(action).bind(target).bind(details.to_string()).execute(writes).await?;
    Ok(())
}

type Read = (i64, Ms, i64, String, String, Vec<String>, String, String, String, String);

impl Store {
    /// The rows that the filter takes, the newest first: at most `limit`, and fewer if they are large. With
    /// [`StoreError::Slow`] it was given up after 5 s.
    pub async fn audit(&self, filter: &AuditFilter, limit: u32) -> Result<AuditPage, StoreError> {
        let pool = match &self.journal {
            Journal::Postgres(pool) => pool,
            Journal::Memory(memory) => return Ok(memory.audit(filter, limit as usize)),
        };
        // No row is from outside these years, and Postgres has no time for every number.
        let time = |at: Ms| at.clamp(0, LAST_MS);
        // Only the conditions that are wanted: with all of them in one statement, each to be left out by a null, a plan
        // for any values would use no index.
        let mut sql = QueryBuilder::<Postgres>::new(
            "declare page no scroll cursor for
             select id, to_ms(at), epoch, actor, proven, groups, via, action, target, details::text
             from audit where shard = ",
        );
        sql.push_bind(self.shard);
        for (column, wanted) in [("actor", &filter.actor), ("target", &filter.target)] {
            if let Some(wanted) = wanted {
                // The first is for the index, which has only the start of the text.
                sql.push(format_args!(" and left({column}, 256) = left(")).push_bind(wanted);
                sql.push(format_args!(", 256) and {column} = ")).push_bind(wanted);
            }
        }
        if let Some(action) = &filter.action {
            sql.push(" and action = ").push_bind(action);
        }
        if let Some(since) = filter.since {
            sql.push(" and at >= from_ms(").push_bind(time(since)).push(")");
        }
        if let Some((at, id)) = filter.before {
            // The first says nothing new, but only by such a one does Postgres leave out the days after it.
            sql.push(" and at <= from_ms(").push_bind(time(at)).push(") and (at, id) < (from_ms(").push_bind(time(at));
            sql.push("), ").push_bind(id).push(")");
        }
        // In the order of the partitions, so that Postgres reads the newest day first and stops at the limit.
        sql.push(" order by at desc, id desc limit ").push_bind(i64::from(limit) + 1);
        let mut session = pool.acquire().await?;
        let mut reads = timeout(ANSWER, session.begin()).await.map_err(|_| StoreError::Slow)??;
        let (mut rows, mut bytes) = (Vec::new(), 0);
        let read = async {
            // So that Postgres gives up too. It ends with the transaction, and the connection is used again.
            let mut limit = format!("set local statement_timeout = {}", ANSWER.as_millis());
            if self.yugabyte() {
                // YugabyteDB looks for the newest rows of every day, whatever order the days are in, and reads 1,024 at
                // a time of each, however large they are and however few are asked for.
                limit.push_str(&format!("; set local yb_fetch_row_limit = {FETCH}"));
            }
            sqlx::raw_sql(AssertSqlSafe(limit)).execute(&mut *reads).await?;
            sql.build().execute(&mut *reads).await?;
            // By a cursor: of a plain query Postgres sends every row, also to one that has stopped listening.
            let fetch = format!("fetch {FETCH} from page");
            loop {
                let fetched: Vec<Read> = sqlx::query_as(AssertSqlSafe(&*fetch)).fetch_all(&mut *reads).await?;
                let ended = fetched.len() < FETCH;
                for (id, at, epoch, name, proven, groups, via, action, target, details) in fetched {
                    let details = serde_json::from_str(&details).unwrap_or_default(); // jsonb is always JSON
                    let by = Actor { name, proven, groups, via };
                    let row = AuditRow { id, at, epoch, by, action, target, details };
                    bytes += row.bytes();
                    rows.push(row);
                }
                if ended || bytes > MOST_PAGE_BYTES {
                    return Ok(());
                }
            }
        };
        match timeout(ANSWER, read).await {
            Ok(Ok(())) => Ok(AuditPage::of(rows, limit as usize)),
            Ok(Err(sqlx::Error::Database(error))) if error.code().as_deref() == Some(CANCELLED) => {
                Err(StoreError::Slow)
            }
            Ok(Err(error)) => Err(error.into()),
            Err(_) => Err(StoreError::Slow),
        }
    }
}
