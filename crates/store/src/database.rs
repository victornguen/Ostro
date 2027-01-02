//! Which database is at the other end. YugabyteDB speaks Postgres' protocol and runs the same statements and schema.
//! Where it behaves otherwise, the place says so; here it is told apart, and refused if it lacks what the journal
//! needs.

use std::time::Duration;

use sqlx::postgres::PgConnection;
use sqlx::{AssertSqlSafe, Connection};
use tokio::time::sleep;

use crate::StoreError;

/// The first version of YugabyteDB that is known to work.
const SINCE: (u32, u32) = (2026, 1);

/// How often a change of the schema is tried in YugabyteDB, and the pause after which. If somebody is in the way after
/// all, the leader's batches queue behind each try for up to two seconds, and the pause lets them through. A batch whose
/// own wait ran out is told up to a second after the try is over, and only then sent again: with a pause of a second it
/// was now and then behind the next try too, and once that took longer than a lease.
const TRIES: u32 = 3;
pub(crate) const AGAIN: Duration = Duration::from_secs(2);

/// What a store is connected to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Database {
    /// As it says it itself: of Postgres all of `version()`, of YugabyteDB its own number.
    pub version: String,
    pub yugabyte: bool,
}

/// What YugabyteDB says of itself and of the database.
#[derive(Debug, Clone, sqlx::FromRow)]
struct Said {
    name: String,
    colocated: bool,
    /// A change of the schema is part of the transaction it is made in, at this isolation level too.
    rolls_back: bool,
    /// What it gives to those who ask for `read committed` is that.
    #[sqlx(skip)]
    reads_committed: bool,
    #[sqlx(skip)]
    locks_tables: bool,
}

impl Database {
    /// Of a database that lacks what the journal or the history needs it is [`StoreError::Unfit`].
    pub(crate) async fn of(connection: &mut PgConnection) -> Result<Self, StoreError> {
        let database = Self::known(connection).await?;
        if !database.yugabyte {
            return Ok(database);
        }
        // A setting that is not there is one that is off.
        let sql = "select current_database()::text as name, yb_is_database_colocated() as colocated,
                          coalesce(current_setting('yb_ddl_transaction_block_enabled', true) = 'on'
                              and current_setting('yb_disable_ddl_transaction_block_for_read_committed', true)
                                  is distinct from 'on', false) as rolls_back";
        let mut said: Said = sqlx::query_as(sql).fetch_one(&mut *connection).await?;
        said.reads_committed = reads_committed(connection).await?;
        said.locks_tables = locks_tables(connection).await?;
        let lacks = lacks(&said);
        if lacks.is_empty() { Ok(database) } else { Err(StoreError::Unfit(lacks.join("; "))) }
    }

    /// The first question, and alone: an older one may not even know the others. It is [`StoreError::Unfit`] if it is
    /// one.
    pub(crate) async fn known(connection: &mut PgConnection) -> Result<Self, StoreError> {
        let database = Self::kind(connection).await?;
        match too_old(&database.version).filter(|_| database.yugabyte) {
            Some(lack) => Err(StoreError::Unfit(lack)),
            None => Ok(database),
        }
    }

    /// Only which one it is, by one question, for whoever need not know whether it is fit.
    pub(crate) async fn kind(connection: &mut PgConnection) -> Result<Self, sqlx::Error> {
        let version: String = sqlx::query_scalar("select version()").fetch_one(connection).await?;
        Ok(match yugabyte(&version) {
            Some(number) => Self { version: number.to_owned(), yugabyte: true },
            None => Self { version, yugabyte: false },
        })
    }
}

async fn reads_committed(connection: &mut PgConnection) -> Result<bool, StoreError> {
    // A session that begins at another level is not given this one by the journal either.
    let sql = "select current_setting('transaction_isolation') <> 'read committed',
                      to_regproc('yb_get_effective_transaction_isolation_level') is not null";
    let (other, asked): (bool, bool) = sqlx::query_as(sql).fetch_one(&mut *connection).await?;
    // The setting is the older way to ask, and is to go.
    let sql = if asked {
        "select yb_get_effective_transaction_isolation_level()::text"
    } else {
        "select current_setting('yb_effective_transaction_isolation_level', true)"
    };
    let gives: Option<String> = sqlx::query_scalar(sql).fetch_one(connection).await?;
    Ok(other || gives.as_deref() == Some("read committed"))
}

/// YugabyteDB tells by its grammar whether tables can be locked: without the flag it has no words for a lock that keeps
/// anybody out, but still has those for the weakest one. Nothing is locked, no right to a table is needed, and a
/// database that is fit refuses nothing, which it would log.
async fn locks_tables(connection: &mut PgConnection) -> Result<bool, StoreError> {
    let words = |mode| format!("lock table pg_class in {mode} mode");
    match read(connection, &words("share row exclusive")).await {
        // If even the second is refused, the database is in trouble, and nothing is known of its locks.
        Err(sqlx::Error::Database(error)) if refuses_the_words(error.code().as_deref()) => {
            read(connection, &words("access share")).await?;
            Ok(false)
        }
        done => Ok(done.map(|()| true)?),
    }
}

/// Whether an error with this code is about the statement as it is written. A node without the flag answers `0A000`;
/// the rule was written before one was seen, so it is all codes but those of a moment: a lost connection, a transaction
/// to be made again, no room, a lock or a state that is not there yet, a statement or a session that was ended, and
/// trouble of the database's own, as which YugabyteDB also tells that one of its servers did not answer in time.
fn refuses_the_words(code: Option<&str>) -> bool {
    let of_a_moment = ["08", "40", "53", "55", "57", "58", "XX"];
    !code.is_some_and(|code| of_a_moment.iter().any(|class| code.starts_with(class)))
}

/// Has the database read a statement and not run it: what stands in a branch that never runs is read all the same,
/// unless the session's setting says that no body is looked at. That may be the role's or the database's own.
async fn read(connection: &mut PgConnection, statement: &str) -> Result<(), sqlx::Error> {
    let mut asked = connection.begin().await?;
    sqlx::raw_sql("set local check_function_bodies = on").execute(&mut *asked).await?;
    let sql = format!("do $$ begin if false then {statement}; end if; end $$");
    sqlx::raw_sql(AssertSqlSafe(sql)).execute(&mut *asked).await?;
    asked.rollback().await
}

/// The number of a YugabyteDB, as `2026.1.3.3-b0`. `None`: it is Postgres.
fn yugabyte(version: &str) -> Option<&str> {
    version.split_once("-YB-")?.1.split_whitespace().next()
}

fn too_old(number: &str) -> Option<String> {
    let mut parts = number.split('.').map_while(|part| part.parse::<u32>().ok());
    let known = parts.next().zip(parts.next()).is_some_and(|version| version >= SINCE);
    let (year, minor) = SINCE;
    (!known).then(|| format!("it is YugabyteDB {number}, and {year}.{minor} is the first version known to work"))
}

fn lacks(said: &Said) -> Vec<String> {
    let mut lacks = vec![];
    if !said.rolls_back {
        lacks.push(
            "a change of the schema does not roll back with its transaction: start its servers with \
             ysql_yb_ddl_transaction_block_enabled=true, and without \
             ysql_yb_disable_ddl_transaction_block_for_read_committed"
                .to_owned(),
        );
    }
    if !said.locks_tables {
        lacks.push(
            "tables cannot be locked: start its servers with enable_object_locking_for_table_locks=true".to_owned(),
        );
    }
    if !said.reads_committed {
        lacks.push(
            "it has no isolation level read committed: start its servers with yb_enable_read_committed_isolation=true"
                .to_owned(),
        );
    }
    if !said.colocated {
        let name = &said.name;
        lacks.push(format!(
            "the database {name} is not colocated, so each table, index and day would be a tablet of its own: make one \
             with `create database {name} with colocation = true`"
        ));
    }
    lacks
}

/// The tries of a change of the schema, or of a drop of old days, that is one transaction and so leaves nothing when it
/// fails.
///
/// In YugabyteDB each lock of a table is a question to another process, and `lock_timeout` counts the time that the
/// answer takes, also of a table that nobody else can know yet. It takes a millisecond, and now and then more than 200,
/// with one session in the database too. And what reads the catalog while another session changes it may be told to
/// start over. In Postgres the same errors say that somebody is in the way, and are the caller's: there is one try.
#[derive(Debug)]
pub struct Tries(u32);

impl Tries {
    pub(crate) fn of(yugabyte: bool) -> Self {
        Self(if yugabyte { TRIES } else { 1 })
    }

    /// Returns when it is time for the next one, or what the last one failed with.
    pub async fn again(&mut self, error: StoreError) -> Result<(), StoreError> {
        self.0 -= 1;
        if self.0 == 0 || !matches!(error.code().as_deref(), Some("55P03" | "40001")) {
            return Err(error);
        }
        sleep(AGAIN).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WHOLE: &str = "PostgreSQL 15.12-YB-2026.1.3.3-b0 on aarch64-unknown-linux-gnu, compiled by clang, 64-bit";

    fn good() -> Said {
        Said { name: "d".into(), colocated: true, rolls_back: true, reads_committed: true, locks_tables: true }
    }

    #[test]
    fn a_yugabyte_is_told_by_its_version() {
        assert_eq!(yugabyte(WHOLE), Some("2026.1.3.3-b0"));
        assert_eq!(yugabyte("PostgreSQL 17.2 on aarch64-unknown-linux-musl, compiled by gcc, 64-bit"), None);
    }

    #[test]
    fn one_from_before_the_first_that_is_known_to_work_is_refused() {
        for number in ["2026.1.0.0-b1", "2026.1", "2026.2.0.0-b0", "2027.1.1.0-b9"] {
            assert_eq!(too_old(number), None, "{number}");
        }
        for number in ["2025.2.9.0-b1", "2.25.2.0-b359", "2026", "", "x.y"] {
            let said = format!("it is YugabyteDB {number}, and 2026.1 is the first version known to work");
            assert_eq!(too_old(number), Some(said));
        }
    }

    /// The setting is off for every session of a database whose owner wants it so. Both databases have a statement in
    /// their grammar only to refuse it.
    #[tokio::test]
    async fn a_statement_is_read_also_where_no_body_is_looked_at() {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            assert!(std::env::var_os("CI").is_none(), "SKIPPED: TEST_DATABASE_URL is not set (and CI is set)");
            return eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
        };
        let mut session = PgConnection::connect(&url).await.unwrap();
        sqlx::raw_sql("set check_function_bodies = off").execute(&mut session).await.unwrap();
        let refused = read(&mut session, "create assertion a check (true)").await;
        assert!(matches!(refused, Err(sqlx::Error::Database(_))), "{refused:?}");
        assert!(locks_tables(&mut session).await.unwrap());
        let set: String = sqlx::query_scalar("show check_function_bodies").fetch_one(&mut session).await.unwrap();
        assert_eq!(set, "off", "the session's own setting stays");
    }

    /// While YugabyteDB's masters change their leader a statement may be ended or fail, and the next one is answered. A
    /// server that took that for a database without table locks would end, and say that a fit one cannot be used.
    #[test]
    fn only_a_refusal_of_the_words_says_that_tables_cannot_be_locked() {
        // What it says of words that it does not have, and what others would.
        for code in [Some("0A000"), Some("42601"), Some("25P01"), None] {
            assert!(refuses_the_words(code), "{code:?}");
        }
        for code in ["57014", "57P01", "57P03", "40001", "40P01", "55P03", "08006", "53300", "58000", "XX000"] {
            assert!(!refuses_the_words(Some(code)), "{code}");
        }
    }

    #[test]
    fn each_thing_that_is_missing_is_named_with_what_gives_it() {
        assert!(lacks(&good()).is_empty());
        let one = |said: Said, words: &str| {
            let lacks = lacks(&said);
            assert!(lacks.len() == 1 && lacks[0].contains(words), "{lacks:?}");
        };
        one(Said { rolls_back: false, ..good() }, "ysql_yb_ddl_transaction_block_enabled=true");
        one(Said { locks_tables: false, ..good() }, "enable_object_locking_for_table_locks=true");
        one(Said { reads_committed: false, ..good() }, "yb_enable_read_committed_isolation=true");
        one(Said { colocated: false, ..good() }, "`create database d with colocation = true`");
        let none = Said { colocated: false, rolls_back: false, reads_committed: false, locks_tables: false, ..good() };
        assert_eq!(lacks(&none).len(), 4);
    }
}
