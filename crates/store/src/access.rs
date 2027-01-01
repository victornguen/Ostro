//! Roles and grants, which say who may do what. Rows beside the journal: no fact of it, and no part of the core's
//! state. What a role, a permission or a subject may be is for the caller to check: here they are text.

use std::io;

use serde_json::{Value as Json, json};
use sqlx::postgres::PgConnection;
use sqlx::{Connection, Postgres, Transaction};

use crate::audit::{self, Actor};
use crate::{Journal, Store, StoreError};

/// All roles that somebody made, and all grants, in the order of their names.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Access {
    /// How many changes there were.
    pub version: i64,
    /// The name and the permissions.
    pub roles: Vec<(String, Vec<String>)>,
    /// The subject and the role.
    pub grants: Vec<(String, String)>,
}

/// `built_in`: the caller knows the role, so that it need not be among those that somebody made.
#[derive(Debug, Clone)]
pub enum AccessChange {
    /// Makes the role or replaces it, for everybody who has it.
    PutRole { name: String, permissions: Vec<String> },
    /// [`StoreError::Granted`] while somebody has it.
    DeleteRole { name: String },
    /// [`StoreError::NoRole`] if there is no such role.
    Grant { subject: String, role: String, built_in: bool },
    /// As for `Grant`, unless there was such a grant: what a newer build gave can be taken away after a roll-back.
    Revoke { subject: String, role: String, built_in: bool },
}

/// What came of a change.
#[derive(Debug, PartialEq, Eq)]
pub struct Changed {
    /// Only then did the version move.
    pub anything: bool,
    /// Of `PutRole`: what the role permitted before, nothing if there was none, and how many grants name it.
    pub role: Option<(Vec<String>, i64)>,
}

/// Every server holds all of them and reads them again after each change, and the answer that lists them has to fit
/// into a message of the usual 4 MiB.
const MOST_ROLES: i64 = 1_000;
const MOST_GRANTS: i64 = 10_000;

/// Of a transaction that was given up, maybe with the commit under way.
fn unknown_if_late(error: StoreError) -> StoreError {
    match error {
        StoreError::Database(sqlx::Error::Io(late)) if late.kind() == io::ErrorKind::TimedOut => {
            StoreError::Unknown(late.into())
        }
        error => error,
    }
}

const GRANTS: &str = "select count(*) from access_grant where shard = $1 and role = $2";
const VERSION: &str = "select coalesce((select version from access_version where shard = $1), 0)";

impl Store {
    pub async fn access(&self) -> Result<Access, StoreError> {
        // Nothing asks who calls where the journal is in memory.
        let Journal::Postgres(pool) = &self.journal else { return Ok(Access::default()) };
        pool.run(async |c| self.read_access(c).await).await
    }

    async fn read_access(&self, connection: &mut PgConnection) -> Result<Access, StoreError> {
        // All three as of one moment: a role from before a change and a grant from after it could give what nobody
        // gave.
        let mut read = connection.begin_with("begin isolation level repeatable read read only").await?;
        let version = sqlx::query_scalar(VERSION).bind(self.shard).fetch_one(&mut *read).await?;
        let sql = "select name, permissions from access_role where shard = $1 order by name";
        let roles = sqlx::query_as(sql).bind(self.shard).fetch_all(&mut *read).await?;
        let sql = "select subject, role from access_grant where shard = $1 order by subject, role";
        let grants = sqlx::query_as(sql).bind(self.shard).fetch_all(&mut *read).await?;
        Ok(Access { version, roles, grants })
    }

    /// [`Access::version`] alone.
    pub async fn access_version(&self) -> Result<i64, StoreError> {
        let Journal::Postgres(pool) = &self.journal else { return Ok(0) };
        Ok(pool.run(async |c| sqlx::query_scalar(VERSION).bind(self.shard).fetch_one(c).await).await?)
    }

    /// Makes the change if the lease is still of `epoch`, and records in the same transaction that `by` asked for it. One
    /// that changes nothing leaves no row. Not for a store from [`Store::connect_as`], whose one
    /// connection is for the journal.
    pub async fn change_access(&self, epoch: i64, change: &AccessChange, by: &Actor) -> Result<Changed, StoreError> {
        let Journal::Postgres(pool) = &self.journal else { return Err(StoreError::NoRoles) };
        pool.run(async |c| self.write_access(c, epoch, change, by).await).await.map_err(unknown_if_late)
    }

    /// Records that `by` asked to remove what is older than the ages in `details`. The row stands alone, before anything is
    /// removed, and only if the lease is still of `epoch`.
    pub async fn record_cleanup(&self, epoch: i64, by: &Actor, details: Json) -> Result<(), StoreError> {
        let Journal::Postgres(pool) = &self.journal else { return Ok(()) };
        pool.run(async |c| {
            let mut writes = self.fence(c, epoch).await?;
            audit::add(&mut writes, (self.shard, epoch), by, ("Cleanup", "data", details.clone())).await?;
            writes.commit().await.map_err(StoreError::Unknown)
        })
        .await
        .map_err(unknown_if_late)
    }

    /// A transaction that holds the lease row, which is still of `epoch`.
    async fn fence<'c>(
        &self,
        connection: &'c mut PgConnection,
        epoch: i64,
    ) -> Result<Transaction<'c, Postgres>, StoreError> {
        let mut writes = connection.begin().await?;
        // The leader's batches wait for the row that is locked next, and so does the next takeover, which does not know
        // this session: one whose other end is gone must not keep it. The first is as for a batch.
        let limits = "set local synchronous_commit = on; set local statement_timeout = '5s';
                      set local lock_timeout = '1s'; set local idle_in_transaction_session_timeout = '1s'";
        sqlx::raw_sql(limits).execute(&mut *writes).await?;
        // Invariant 3. It also makes the changes come one after another, so what is looked up after it still holds at
        // the commit.
        let sql = "select from core_lease where shard = $1 and epoch = $2 for update";
        if sqlx::query(sql).bind(self.shard).bind(epoch).fetch_optional(&mut *writes).await?.is_none() {
            return Err(StoreError::Fenced(epoch));
        }
        Ok(writes)
    }

    async fn write_access(
        &self,
        connection: &mut PgConnection,
        epoch: i64,
        change: &AccessChange,
        by: &Actor,
    ) -> Result<Changed, StoreError> {
        let mut writes = self.fence(connection, epoch).await?;
        let there = "select exists (select from access_role where shard = $1 and name = $2)";
        // What there can be too many of after this change, and what `PutRole` replaced.
        let (mut more, mut replaced) = (None, None);
        // Whether anything is changed, and the row about it.
        let (anything, row) = match change {
            AccessChange::PutRole { name, permissions } => {
                let sql = "select permissions from access_role where shard = $1 and name = $2";
                let before: Option<Vec<String>> =
                    sqlx::query_scalar(sql).bind(self.shard).bind(name).fetch_optional(&mut *writes).await?;
                if before.is_none() {
                    more = Some(("roles", "select count(*) from access_role where shard = $1", MOST_ROLES));
                }
                let grants = sqlx::query_scalar(GRANTS).bind(self.shard).bind(name).fetch_one(&mut *writes).await?;
                // No `before` is a role that was not there.
                let details = json!({"before": before, "after": permissions, "grants": grants});
                replaced = Some((before.unwrap_or_default(), grants));
                let sql = "insert into access_role as r (shard, name, permissions) values ($1, $2, $3)
                           on conflict (shard, name) do update set permissions = excluded.permissions
                           where r.permissions <> excluded.permissions";
                let done = sqlx::query(sql).bind(self.shard).bind(name).bind(permissions).execute(&mut *writes).await?;
                (done.rows_affected() > 0, ("PutRole", name, details))
            }
            AccessChange::DeleteRole { name } => {
                let grants = sqlx::query_scalar(GRANTS).bind(self.shard).bind(name).fetch_one(&mut *writes).await?;
                if grants > 0 {
                    return Err(StoreError::Granted { role: name.clone(), grants });
                }
                let sql = "delete from access_role where shard = $1 and name = $2 returning permissions";
                let before: Option<Vec<String>> =
                    sqlx::query_scalar(sql).bind(self.shard).bind(name).fetch_optional(&mut *writes).await?;
                (before.is_some(), ("DeleteRole", name, json!({"before": before})))
            }
            AccessChange::Grant { subject, role, built_in } => {
                if !built_in && !sqlx::query_scalar(there).bind(self.shard).bind(role).fetch_one(&mut *writes).await? {
                    return Err(StoreError::NoRole(role.clone()));
                }
                more = Some(("grants", "select count(*) from access_grant where shard = $1", MOST_GRANTS));
                let sql = "insert into access_grant (shard, subject, role) values ($1, $2, $3) on conflict do nothing";
                let done = sqlx::query(sql).bind(self.shard).bind(subject).bind(role).execute(&mut *writes).await?;
                (done.rows_affected() > 0, ("Grant", subject, json!({"role": role})))
            }
            AccessChange::Revoke { subject, role, built_in } => {
                let sql = "delete from access_grant where shard = $1 and subject = $2 and role = $3";
                let done = sqlx::query(sql).bind(self.shard).bind(subject).bind(role).execute(&mut *writes).await?;
                if done.rows_affected() == 0
                    && !built_in
                    && !sqlx::query_scalar(there).bind(self.shard).bind(role).fetch_one(&mut *writes).await?
                {
                    return Err(StoreError::NoRole(role.clone()));
                }
                (done.rows_affected() > 0, ("Revoke", subject, json!({"role": role})))
            }
        };
        let changed = Changed { anything, role: replaced };
        if !changed.anything {
            return Ok(changed);
        }
        if let Some((what, sql, most)) = more
            && sqlx::query_scalar::<_, i64>(sql).bind(self.shard).fetch_one(&mut *writes).await? > most
        {
            return Err(StoreError::Full { what, most });
        }
        let sql = "insert into access_version as v (shard, version) values ($1, 1)
                   on conflict (shard) do update set version = v.version + 1";
        sqlx::query(sql).bind(self.shard).execute(&mut *writes).await?;
        let (action, target, details) = row;
        audit::add(&mut writes, (self.shard, epoch), by, (action, target, details)).await?;
        writes.commit().await.map_err(StoreError::Unknown)?;
        Ok(changed)
    }
}
