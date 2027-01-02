//! How long data is kept, and the one pass that removes what is past that: days of the journal and of the audit record,
//! and runs of the history. The leader runs it beside its work, and whoever may call `Cleanup` runs it now. Nothing of it
//! goes through the core, and no fact tells of it. `docs/adr/0035-how-long-data-is-kept.md` says what is kept and why.

use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, ensure};
use ostro_core::model::{Ms, RunId};
use ostro_proto::v2::CleanupRequest;
use ostro_store::{History, MOST_REMOVED_RUNS, OldDays, Store, StoreError};
use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio::time::Instant;
use tracing::{info, warn};

use crate::clock;
use crate::leader::UPKEEP;

/// How many days of the journal may be kept. Never fewer: nothing archives a day before it goes, and history is written
/// from the journal, so what is gone before history read it is missing there for good.
pub const JOURNAL_DAYS: RangeInclusive<u32> = 30..=3650;
pub const OTHER_DAYS: RangeInclusive<u32> = 1..=3650;
/// A pass ends with the transaction that is under way after this, for each kind, and the next one goes on.
const PASS: Duration = Duration::from_secs(10);
/// How far the clock that says what is old may be from this server's.
const APART: Ms = 86_400_000;

// Why a kind stopped before it was done.
const NO_HISTORY: &str = "this server has no history database";
const REPLACED: &str = "this server no longer leads";
const CLOCKS: &str =
    "the clock of its database and that of this server are more than a day apart: set the wrong one right";
const TOO_LARGE: &str = "alone takes too long to remove, most likely for the size of its outputs or the number of its \
                         tasks and attempts, and the runs that ended after it wait for it";
const HELD: &str = "somebody reads it in a transaction that stays open, or has another lock on it: try again later";
/// The same in YugabyteDB, where a lock may take longer than it is waited for with nobody in the way.
const HELD_OR_SLOW: &str = "its tables could not be locked in time: somebody reads it in a transaction that stays \
                            open, or has another lock on it, or its database was slow to answer: try again later";
const SILENT: &str = "its database did not answer as it should, and the log of this server says how";

/// How many days each kind is kept after the day, or the end of the run. `None`: for ever.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ages {
    pub journal: u32,
    pub history: Option<u32>,
    pub audit: Option<u32>,
}

impl Default for Ages {
    fn default() -> Self {
        Self { journal: *JOURNAL_DAYS.start(), history: None, audit: None }
    }
}

impl Ages {
    /// These, but for the numbers that one call asks for.
    pub fn or(self, asked: &CleanupRequest) -> Result<Self, String> {
        let days = |field: &str, asked: Option<u32>, range: &RangeInclusive<u32>| match asked {
            Some(days) if !range.contains(&days) => {
                Err(format!("{field}: must be {} to {}", range.start(), range.end()))
            }
            asked => Ok(asked),
        };
        Ok(Self {
            journal: days("journal_days", asked.journal_days, &JOURNAL_DAYS)?.unwrap_or(self.journal),
            history: days("history_days", asked.history_days, &OTHER_DAYS)?.or(self.history),
            audit: days("audit_days", asked.audit_days, &OTHER_DAYS)?.or(self.audit),
        })
    }

    /// Why a call that removes something may not go by the age it asks for. Whoever may call could otherwise remove what
    /// they did from the record of who did what. That is for whoever sets what the servers go by.
    pub fn refuses(self, asked: &CleanupRequest) -> Option<String> {
        let days = asked.audit_days.filter(|_| !asked.dry_run)?;
        let set = match self.audit {
            Some(least) if days >= least => return None,
            Some(least) => format!("is {least} days at this server"),
            None => "is not set at this server, so the record is kept for ever".into(),
        };
        Some(format!(
            "audit_days: a call cannot remove the record of who did what sooner than the deployment has set by \
             OSTRO_KEEP_AUDIT_DAYS, which {set}. Nothing was removed. A dry run may ask with any age"
        ))
    }

    pub fn from(given: impl Fn(&str) -> Option<String>) -> anyhow::Result<Self> {
        let days = |name: &str, range: &RangeInclusive<u32>| {
            let Some(text) = given(name) else { return Ok(None) };
            let wanted = || format!("{name} is a whole number of days, {} to {}", range.start(), range.end());
            let days = text.parse().with_context(wanted)?;
            ensure!(range.contains(&days), wanted());
            anyhow::Ok(Some(days))
        };
        Ok(Self {
            journal: days("OSTRO_KEEP_JOURNAL_DAYS", &JOURNAL_DAYS)?.unwrap_or(Self::default().journal),
            history: days("OSTRO_KEEP_HISTORY_DAYS", &OTHER_DAYS)?,
            audit: days("OSTRO_KEEP_AUDIT_DAYS", &OTHER_DAYS)?,
        })
    }
}

/// What became of one kind.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Went {
    /// `None`: it is kept for ever, and was left alone.
    pub days: Option<u32>,
    /// Days, or runs of the history: removed, or what would be.
    pub gone: u64,
    /// Days of the journal that are old enough and wait for a snapshot or an archive.
    pub waiting: u64,
    /// The next pass can remove more.
    pub more: bool,
    /// Why it stopped before it was done, for whoever asked.
    pub stopped: Option<&'static str>,
    /// The run that cannot go, and its flow, if that is why.
    pub large: Option<(RunId, String)>,
}

impl Went {
    /// Empty if it was done. What a flow's name has that nobody sees is written out: this is a line of a log too.
    pub fn why(&self) -> String {
        let why = self.stopped.unwrap_or_default();
        self.large.as_ref().map_or(why.into(), |(run, flow)| format!("run {run} of the flow {flow:?} {why}"))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Pass {
    pub journal: Went,
    pub history: Went,
    pub audit: Went,
}

/// The journal, and the epoch in whose name something is removed. `None`: of a standby, which needs none for the days of
/// the journal that its snapshots cover.
type Lease<'a> = (&'a Store, Option<i64>);

#[derive(Debug, Clone, Copy)]
enum Days {
    Journal,
    Audit,
}

/// What this server goes by.
#[derive(Debug, Clone)]
pub struct Keep {
    pub ages: Ages,
    pub history: Option<History>,
    /// How long a pass goes on with each kind.
    pub pass: Duration,
    /// This server's clock.
    pub wall: fn() -> Ms,
    /// Whoever removes has this: one pass at a time on a server. Until the time in it the leader's own passes leave the
    /// history alone, as a run there cannot go: to find that out again holds up whoever writes history for 20 s.
    turn: Arc<Mutex<Option<Instant>>>,
}

impl Default for Keep {
    fn default() -> Self {
        Self { ages: Ages::default(), history: None, pass: PASS, wall: clock::wall, turn: Arc::default() }
    }
}

impl Keep {
    pub fn new(ages: Ages, history: Option<History>) -> Self {
        Self { ages, history, ..Self::default() }
    }

    /// `None` while a pass is under way. Many at once would take every connection that the rest of the server needs.
    pub fn turn(&self) -> Option<OwnedMutexGuard<Option<Instant>>> {
        self.turn.clone().try_lock_owned().ok()
    }

    /// Removes what is older than it is kept, for the leader of this epoch, and says in the log what that was. `true`: to
    /// be called again soon.
    pub async fn upkeep(&self, store: &Store, epoch: i64) -> bool {
        let Some(mut turn) = self.turn() else { return true };
        // Without a history there is none to come back for.
        let now = self.history.is_some() && turn.is_none_or(|until| Instant::now() >= until);
        let ages = Ages { history: self.ages.history.filter(|_| now), ..self.ages };
        let Pass { journal, history, audit } = self.pass((store, Some(epoch)), &ages, false).await;
        let all = [journal, history, audit];
        warn_of_clocks(&all);
        if all.iter().any(|went| went.large.is_some()) {
            *turn = Some(Instant::now() + UPKEEP);
        }
        all.into_iter().any(|went| went.large.is_none() && (went.more || went.stopped.is_some()))
    }

    /// What a standby lets go of once its snapshot is written: a few days of the journal, by its own age. Nothing in
    /// YugabyteDB: servers do not know of each other's drops, and a batch that is behind those of all three in a row
    /// waits for longer than its lease. There the leader alone lets go of them, by its age and within the hour, unless
    /// something stops it. While its clock and the database's are more than a day apart no day goes at all, and it warns
    /// of that at each pass.
    pub async fn after_snapshot(&self, store: &Store) {
        if store.database().is_some_and(|database| database.yugabyte) {
            return;
        }
        let once = Self { pass: Duration::ZERO, ..self.clone() };
        warn_of_clocks(&[once.days((store, None), Days::Journal, Some(self.ages.journal), false).await]);
    }

    /// Goes by `ages`, for as long as the lease has this epoch. With `dry` it only says what would be removed if it were
    /// called until nothing is left.
    pub async fn pass(&self, lease: Lease<'_>, ages: &Ages, dry: bool) -> Pass {
        Pass {
            journal: self.days(lease, Days::Journal, Some(ages.journal), dry).await,
            audit: self.days(lease, Days::Audit, ages.audit, dry).await,
            history: self.runs(lease, ages.history, dry).await,
        }
    }

    /// Why nothing may go now. Asked before each transaction that removes something, so only the one that is under way
    /// can outlive the term. The clock is that of `history`, or else of the journal.
    async fn barred(
        &self,
        (store, epoch): Lease<'_>,
        history: Option<&History>,
    ) -> Result<Option<&'static str>, StoreError> {
        let Some((current, mut time)) = store.epoch_and_time().await? else { return Ok(Some(REPLACED)) };
        if epoch.is_some_and(|epoch| epoch != current) {
            return Ok(Some(REPLACED));
        }
        if let Some(history) = history {
            time = history.time().await?;
        }
        Ok((time.abs_diff((self.wall)()) > APART.unsigned_abs()).then_some(CLOCKS))
    }

    async fn runs(&self, lease: Lease<'_>, age: Option<u32>, dry: bool) -> Went {
        let Some(days) = age else { return Went::default() };
        let mut went = Went { days: age, ..Went::default() };
        let Some(history) = &self.history else {
            went.stopped = Some(NO_HISTORY);
            return went;
        };
        let (mut until, mut up_to, mut most) = (Instant::now() + self.pass, None, MOST_REMOVED_RUNS);
        loop {
            let removed = match self.barred(lease, Some(history)).await {
                Ok(Some(why)) => {
                    went.stopped = Some(why);
                    break;
                }
                Ok(None) if dry => history.old_runs(days.cast_signed()).await,
                Ok(None) => history.remove_old_runs(days.cast_signed(), most).await,
                Err(error) => Err(error),
            };
            match removed {
                Ok(removed) => {
                    went.gone += removed.gone.cast_unsigned();
                    went.more = removed.more;
                    up_to = removed.up_to.or(up_to);
                }
                // Whoever writes history has its row in turn with this, and takes longer than usual now.
                Err(error) if error.locked() => went.more = true,
                // The same runs would take as long again, so the oldest of them go by themselves.
                Err(error) if error.cancelled() && !dry && most > 1 => {
                    (most, went.more) = (most / 2, true);
                    // To find how many can go takes longer than a pass. One that ended before that would begin again
                    // with too many each time, and remove nothing for ever.
                    if went.gone == 0 {
                        until = Instant::now() + self.pass;
                        continue;
                    }
                }
                Err(StoreError::LargeRun { run, flow }) => {
                    (went.stopped, went.large) = (Some(TOO_LARGE), Some((run, flow)));
                    warn!("cannot remove old runs from the history: {}", went.why());
                    break;
                }
                Err(error) => {
                    warn!(runs = most, "cannot remove old runs from the history: {error}");
                    went.stopped = Some(SILENT);
                    break;
                }
            }
            if !went.more || Instant::now() >= until {
                break;
            }
        }
        if dry {
            return went;
        }
        if let Some(up_to) = up_to {
            info!(runs = went.gone, up_to, days, more = went.more, "removed old runs from the history");
        }
        if !went.more && went.stopped.is_none() {
            let removed = match self.barred(lease, Some(history)).await {
                Ok(None) => history.remove_unused_versions().await,
                barred => barred.map(|_| 0),
            };
            match removed {
                Ok(0) => {}
                Ok(versions) => info!(versions, "removed versions of flows that no run of the history uses"),
                Err(error) => warn!("cannot remove unused versions of flows from the history: {error}"),
            }
        }
        went
    }

    /// A few days in each transaction, whose locks are gone with it: the leader's next batch need not wait for the next
    /// one, and has [`Store::room`] before it, of this kind or another.
    async fn days(&self, lease: Lease<'_>, kind: Days, age: Option<u32>, dry: bool) -> Went {
        let Some(days) = age else { return Went::default() };
        let mut went = Went { days: age, ..Went::default() };
        let (until, mut up_to, mut tries) = (Instant::now() + self.pass, None, lease.0.tries());
        loop {
            let old = match self.barred(lease, None).await {
                Ok(Some(why)) => {
                    went.stopped = Some(why);
                    break;
                }
                Ok(None) => step(lease.0, kind, days.cast_signed(), dry).await,
                Err(error) => Err(error),
            };
            match old {
                Ok(old) => {
                    went.gone += u64::from(old.gone.cast_unsigned());
                    went.waiting = old.waiting.cast_unsigned().into();
                    went.more = old.more > 0;
                    up_to = old.up_to.or(up_to);
                    tries = lease.0.tries();
                }
                Err(error) => {
                    // Nothing of it was done. Who leads is asked again before the next try, too.
                    let Err(error) = tries.again(error).await else { continue };
                    warn!("cannot drop old days of {}: {error}", kind.name());
                    went.stopped = Some(match lease.0.database() {
                        _ if !error.locked() => SILENT,
                        Some(database) if database.yugabyte => HELD_OR_SLOW,
                        _ => HELD,
                    });
                }
            }
            if !dry {
                lease.0.room().await;
            }
            if !went.more || went.stopped.is_some() || Instant::now() >= until {
                break;
            }
        }
        if let Some(up_to) = up_to.filter(|_| !dry) {
            info!(gone = went.gone, up_to, days, more = went.more, "dropped old days of {}", kind.name());
        }
        went
    }
}

/// Once for all kinds: there is one clock to set right.
fn warn_of_clocks(went: &[Went]) {
    if went.iter().any(|went| went.stopped == Some(CLOCKS)) {
        warn!("old data stays where it is. Of at least one kind: {CLOCKS}");
    }
}

async fn step(store: &Store, kind: Days, days: i32, dry: bool) -> Result<OldDays, StoreError> {
    match (kind, dry) {
        (Days::Journal, true) => store.old_fact_partitions(days).await,
        (Days::Journal, false) => store.drop_old_fact_partitions(days).await,
        (Days::Audit, true) => store.old_audit_partitions(days).await,
        (Days::Audit, false) => store.drop_old_audit_partitions(days).await,
    }
}

impl Days {
    fn name(self) -> &'static str {
        match self {
            Self::Journal => "the journal",
            Self::Audit => "the audit record",
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use ostro_proto::v2::control_server::Control as _;
    use ostro_proto::v2::{CleanupReply, CleanupRequest};
    use ostro_store::{Actor, AuditFilter, NewAudit, NewFact};
    use sqlx::PgPool;
    use tokio::sync::mpsc;
    use tonic::{Code, Status};

    use super::*;
    use crate::gateway::Gateway;
    use crate::hub::Hub;
    use crate::identity::{self, Principal, Proven};
    use crate::leader::LEASE;
    use crate::node::tests::Scratch;

    fn ages(of: &str, value: &str) -> anyhow::Result<Ages> {
        Ages::from(|name| (name == of).then(|| value.to_owned()))
    }

    #[test]
    fn an_age_is_a_whole_number_of_days_in_its_range() {
        let unset = Ages::from(|_| None).unwrap();
        assert_eq!(unset, Ages { journal: 30, history: None, audit: None });
        assert_eq!(ages("OSTRO_KEEP_JOURNAL_DAYS", "3650").unwrap(), Ages { journal: 3650, ..unset });
        assert_eq!(ages("OSTRO_KEEP_JOURNAL_DAYS", "30").unwrap(), unset);
        assert_eq!(ages("OSTRO_KEEP_HISTORY_DAYS", "1").unwrap(), Ages { history: Some(1), ..unset });
        assert_eq!(ages("OSTRO_KEEP_AUDIT_DAYS", "3650").unwrap(), Ages { audit: Some(3650), ..unset });
        for (name, least) in
            [("OSTRO_KEEP_JOURNAL_DAYS", 30), ("OSTRO_KEEP_HISTORY_DAYS", 1), ("OSTRO_KEEP_AUDIT_DAYS", 1)]
        {
            let below = (least - 1).to_string();
            for wrong in [&*below, "3651", "-40", "40.5", "40d", "", " 40", "for ever", "99999999999"] {
                let said = format!("{:#}", ages(name, wrong).unwrap_err());
                assert!(said.contains(name) && said.contains(&format!("{least} to 3650")), "{wrong:?}: {said}");
            }
        }
    }

    /// A node that believes it leads in epoch 1, and a journal and a history each with something old.
    struct Old {
        journal: Scratch,
        history: Scratch,
        gateway: Gateway,
        pool: PgPool,
        past: PgPool,
        _inbox: mpsc::Receiver<crate::hub::Command>,
        _reads: mpsc::Receiver<crate::hub::Read>,
    }

    async fn call(gateway: &Gateway, request: CleanupRequest) -> Result<CleanupReply, Status> {
        let caller = Principal { name: "alice".into(), groups: vec![], proven: Proven::Token };
        Ok(gateway.cleanup(identity::from(&caller, request)).await?.into_inner())
    }

    impl Old {
        async fn new(name: &str) -> Option<Self> {
            let journal = Scratch::new(name).await?;
            let history = Scratch::new(&format!("{name}_history")).await?;
            let store = journal.store().await;
            store.keep_partitions().await.unwrap();
            let own = Store::connect_as(&journal.url, 0, "holder").await.unwrap();
            own.take_over("holder", "http://node.test", Duration::from_secs(300)).await.unwrap().unwrap();
            let past = History::new(&history.url, 0).unwrap();
            drop(past.projector().await.unwrap());
            let keep = Keep { history: Some(past), ..Keep::default() };
            let (reads, _reads) = mpsc::channel(1);
            let hub = Arc::new(Hub::new(reads));
            let (inbox, _inbox) = mpsc::channel(1);
            hub.set_leader(Some((1, inbox)));
            let (pool, past) =
                (PgPool::connect(&journal.url).await.unwrap(), PgPool::connect(&history.url).await.unwrap());
            let old = Self { journal, history, gateway: Gateway { store, hub, keep }, pool, past, _inbox, _reads };
            let days =
                "create table fact_20200101 partition of fact for values from ('2020-01-01Z') to ('2020-01-02Z');
                        create table audit_20200101 partition of audit for values from ('2020-01-01Z')
                            to ('2020-01-02Z')";
            sqlx::raw_sql(days).execute(&old.pool).await.unwrap();
            let run = "insert into history.run (shard, run, flow, version, key, generation, trigger, params_json,
                                                created_at_ms, ended_at_ms, state, tasks)
                       values (0, 1, 'f', '1', 'k', 1, 'manual', '{}', 1, 2, 'succeeded', 0)";
            sqlx::raw_sql(run).execute(&old.past).await.unwrap();
            Some(old)
        }

        /// Whether there still are the old day of the journal, that of the record, and the run.
        async fn left(&self) -> (bool, bool, bool) {
            let sql = "select to_regclass('fact_20200101') is not null, to_regclass('audit_20200101') is not null";
            let (fact, audit) = sqlx::query_as(sql).fetch_one(&self.pool).await.unwrap();
            let sql = "select exists (select from history.run)";
            (fact, audit, sqlx::query_scalar(sql).fetch_one(&self.past).await.unwrap())
        }

        async fn asked(&self, dry_run: bool) -> Result<CleanupReply, Status> {
            let request = CleanupRequest { dry_run, history_days: Some(1), audit_days: Some(1), journal_days: None };
            // At a server that keeps the record for as long as that. Its upkeep goes by what the test has set.
            let mut gateway = self.gateway.clone();
            gateway.keep.ages.audit = Some(1);
            call(&gateway, request).await
        }

        async fn drop(self) {
            self.journal.drop().await;
            self.history.drop().await;
        }
    }

    #[tokio::test]
    async fn inv3_an_old_leaders_cleanup_writes_no_row_and_removes_nothing() {
        let Some(old) = Old::new("cleanup_fenced").await else { return };
        sqlx::raw_sql("update core_lease set epoch = 2").execute(&old.pool).await.unwrap();
        let refused = old.asked(false).await.unwrap_err();
        assert!(ostro_proto::is_standby(&refused), "{refused:?}");
        assert_eq!(old.left().await, (true, true, true));
        assert!(old.gateway.store.audit(&AuditFilter::default(), 10).await.unwrap().rows.is_empty());
        sqlx::raw_sql("update core_lease set epoch = 1").execute(&old.pool).await.unwrap();
        old.asked(false).await.unwrap();
        assert_eq!(old.left().await, (false, false, false));
        old.drop().await;
    }

    /// Without an age the history and the record are kept for ever: only the journal has one by default.
    #[tokio::test]
    async fn without_an_age_only_the_journals_old_days_go() {
        let Some(old) = Old::new("cleanup_unset").await else { return };
        assert!(!old.gateway.keep.upkeep(&old.gateway.store, 1).await);
        assert_eq!(old.left().await, (false, true, true));
        old.drop().await;
    }

    #[tokio::test]
    async fn a_call_cannot_remove_the_record_sooner_than_it_is_kept() {
        let Some(mut old) = Old::new("cleanup_record").await else { return };
        let asked = |dry_run, audit_days| CleanupRequest { dry_run, audit_days, ..CleanupRequest::default() };
        let store = old.gateway.store.clone();
        let rows = async || store.audit(&AuditFilter::default(), 10).await.unwrap().rows.len();
        let all = CleanupRequest { journal_days: Some(30), history_days: Some(1), ..asked(false, Some(1)) };
        for (set, short, said) in [
            (None, [1, 2000], "is not set at this server, so the record is kept for ever"),
            (Some(90), [1, 89], "is 90 days at this server"),
        ] {
            old.gateway.keep.ages.audit = set;
            for request in [all, asked(false, Some(short[0])), asked(false, Some(short[1]))] {
                let refusal = call(&old.gateway, request).await.unwrap_err();
                let why = format!(
                    "audit_days: a call cannot remove the record of who did what sooner than the deployment has set by \
                     OSTRO_KEEP_AUDIT_DAYS, which {said}. Nothing was removed. A dry run may ask with any age"
                );
                assert_eq!((refusal.code(), refusal.message()), (Code::FailedPrecondition, why.as_str()));
            }
            for days in short {
                let told = call(&old.gateway, asked(true, Some(days))).await.unwrap().audit.unwrap();
                assert_eq!((told.days, told.removed), (Some(days), 1));
            }
            assert_eq!((old.left().await, rows().await), ((true, true, true), 0));
        }
        // Another server leads: that is said first, as its setting is what counts.
        old.gateway.hub.set_leader(None);
        assert!(ostro_proto::is_standby(&call(&old.gateway, all).await.unwrap_err()));
        let (inbox, _inbox) = mpsc::channel(1);
        old.gateway.hub.set_leader(Some((1, inbox)));

        for (number, days) in [90, 91].into_iter().enumerate() {
            let gone = call(&old.gateway, asked(false, Some(days))).await.unwrap().audit.unwrap();
            assert_eq!((gone.days, gone.removed), (Some(days), 1));
            assert_eq!((old.left().await.1, rows().await), (false, number + 1));
            let day =
                "create table audit_20200101 partition of audit for values from ('2020-01-01Z') to ('2020-01-02Z')";
            sqlx::raw_sql(day).execute(&old.pool).await.unwrap();
        }
        // Without a number the setting goes, or nothing.
        assert_eq!(call(&old.gateway, asked(false, None)).await.unwrap().audit.unwrap().removed, 1);
        old.gateway.keep.ages.audit = None;
        assert_eq!(call(&old.gateway, asked(false, None)).await.unwrap().audit.unwrap().days, None);
        old.drop().await;
    }

    /// Nor is anything removed for a caller whose row the database refuses.
    #[tokio::test]
    async fn without_its_row_nothing_goes() {
        let Some(old) = Old::new("cleanup_unrecorded").await else { return };
        let refuse = "create function refuse() returns trigger language plpgsql as $$
                      begin raise exception 'refused for the test'; end $$;
                      create trigger refuse before insert on audit for each row execute function refuse()";
        sqlx::raw_sql(refuse).execute(&old.pool).await.unwrap();
        let refused = old.asked(false).await.unwrap_err();
        assert!(refused.code() == Code::Unavailable && refused.message().contains("nothing was removed"), "{refused}");
        assert_eq!(old.left().await, (true, true, true));
        // To ask needs no row.
        let told = old.asked(true).await.unwrap();
        assert_eq!([told.journal, told.history, told.audit].map(|kind| kind.unwrap().removed), [1, 1, 1]);
        assert_eq!(old.left().await, (true, true, true));
        old.drop().await;
    }

    /// A table that somebody reads in a transaction that stays open, and a history that does not answer, are said and
    /// keep nothing else from going. The next pass comes soon.
    #[tokio::test]
    async fn what_cannot_go_now_is_said_and_the_rest_goes() {
        let Some(old) = Old::new("cleanup_held").await else { return };
        let mut dump = old.pool.begin().await.unwrap();
        sqlx::query("select from audit").execute(&mut *dump).await.unwrap();
        let CleanupReply { journal, history, audit } = old.asked(false).await.unwrap();
        let audit = audit.unwrap();
        assert!(audit.removed == 0 && audit.stopped.contains("somebody reads it"), "{audit:?}");
        for gone in [journal.unwrap(), history.unwrap()] {
            assert_eq!((gone.removed, gone.stopped.as_str(), gone.more), (1, "", false));
        }
        assert_eq!(old.left().await, (false, true, false));

        let store = &old.gateway.store;
        let audit_only = Ages { audit: Some(1), ..Ages::default() };
        let with = |ages, history| Keep { ages, history, ..Keep::default() };
        assert!(with(audit_only, None).upkeep(store, 1).await, "it comes back soon");
        let nowhere = History::new("postgres://127.0.0.1:1/none", 0).unwrap();
        let runs_too = Ages { history: Some(1), ..Ages::default() };
        assert!(with(runs_too, Some(nowhere)).upkeep(store, 1).await);
        assert!(!with(runs_too, None).upkeep(store, 1).await, "without a history there is nothing to come back for");
        dump.rollback().await.unwrap();
        assert!(!with(audit_only, None).upkeep(store, 1).await);
        assert_eq!(old.left().await, (false, false, false));
        old.drop().await;
    }

    /// Somebody reads both tables in a transaction that stays open, as a dump does, and the leader's batches have a row
    /// for each. Its lease counts from when it sent the last batch that was written. In YugabyteDB each drop keeps a
    /// batch for about two seconds, so two in a row would cost an idle leader its term.
    #[tokio::test]
    async fn a_pass_leaves_the_leader_room_to_renew_its_lease() {
        let Some(old) = Old::new("cleanup_room").await else { return };
        let own = Store::connect_as(&old.journal.url, 0, "holder").await.unwrap();
        let store = old.gateway.store.clone();
        let mut dump = old.pool.begin().await.unwrap();
        sqlx::raw_sql("lock table only fact, only audit in access share mode").execute(&mut *dump).await.unwrap();
        let mut seq = 0;
        for (batches, pause) in [("one after the other", Duration::ZERO), ("one a second", Duration::from_secs(1))] {
            let pass = tokio::spawn({
                let (store, keep) = (store.clone(), old.gateway.keep.clone());
                let ages = Ages { audit: Some(1), ..Ages::default() };
                async move { keep.pass((&store, Some(1)), &ages, false).await }
            });
            // The two other servers have written their snapshots just now.
            let standbys = [old.journal.store().await, old.journal.store().await].map(|store| {
                let keep = old.gateway.keep.clone();
                tokio::spawn(async move { keep.after_snapshot(&store).await })
            });
            let (mut renewed, mut longest) = (Instant::now(), Duration::ZERO);
            while !pass.is_finished() {
                let at = clock::wall();
                let fact = [NewFact { at, kind: "test", payload: b"{}" }];
                let by = Actor { name: "a".into(), ..Actor::default() };
                let row = [NewAudit { at, by, action: "Trigger", target: "t".into(), details: serde_json::json!({}) }];
                let sent = loop {
                    let sent = Instant::now();
                    match own.append(1, seq, &fact, &[], &row, Duration::from_secs(300)).await {
                        Ok(_) => break sent,
                        // As the leader does.
                        Err(refused) => assert!(refused.locked(), "{refused}"),
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                };
                seq += 1;
                longest = longest.max(renewed.elapsed());
                renewed = sent;
                tokio::time::sleep(pause).await;
            }
            for standby in standbys {
                standby.await.unwrap();
            }
            let Pass { journal, audit, .. } = pass.await.unwrap();
            println!("{batches}: {longest:?} at most from sending a batch until the next one was written");
            assert!(journal.why().contains("somebody reads it") && audit.why().contains("somebody reads it"));
            assert!(longest < LEASE, "{batches}: {longest:?}");
        }
        dump.rollback().await.unwrap();
        old.drop().await;
    }

    /// In YugabyteDB a drop is tried a few times, as its locks may be late with nobody in the way. Each time the epoch
    /// is looked at again. In Postgres there is one try.
    #[tokio::test]
    async fn inv3_a_drop_is_not_tried_again_for_a_leader_that_was_replaced() {
        let Some(old) = Old::new("cleanup_tries").await else { return };
        let (store, keep) = (old.gateway.store.clone(), old.gateway.keep.clone());
        let yugabyte = store.database().unwrap().yugabyte;
        // (whether another leads when the first try is over, what became of it in YugabyteDB)
        for (replaced, gone, stopped) in [(true, 0, Some(REPLACED)), (false, 1, None)] {
            let mut dump = old.pool.begin().await.unwrap();
            sqlx::query("select from audit").execute(&mut *dump).await.unwrap();
            let pass = tokio::spawn({
                let (store, keep) = (store.clone(), keep.clone());
                async move { keep.days((&store, Some(1)), Days::Audit, Some(1), false).await }
            });
            let under_way = "select exists (select from pg_stat_activity where datname = current_database()
                                            and state = 'active' and query like 'select dropped%')";
            // The one try of Postgres may be over before it is seen.
            let seen = async || sqlx::query_scalar::<_, bool>(under_way).fetch_one(&old.pool).await.unwrap();
            while !pass.is_finished() && !seen().await {}
            if replaced {
                sqlx::raw_sql("update core_lease set epoch = 2").execute(&old.pool).await.unwrap();
            }
            // Until the first try is over. Of the others only the last has to find the reader gone.
            while !pass.is_finished() && seen().await {}
            dump.rollback().await.unwrap();
            let went = pass.await.unwrap();
            if yugabyte {
                assert_eq!((went.gone, went.stopped), (gone, stopped));
            } else {
                assert_eq!((went.gone, went.stopped), (0, Some(HELD)));
            }
            sqlx::raw_sql("update core_lease set epoch = 1").execute(&old.pool).await.unwrap();
        }
        old.drop().await;
    }

    /// What one pass has no time for, the next one goes on with, and who asked is told that there is more.
    #[tokio::test]
    async fn a_pass_ends_when_its_time_is_over_and_the_next_one_goes_on() {
        let Some(mut old) = Old::new("cleanup_passes").await else { return };
        let days = "do $$ declare day date; part text; begin
                        for day in select generate_series(date '2020-01-02', '2020-01-10', '1 day')::date loop
                            foreach part in array array['fact', 'audit'] loop
                                execute format('create table %I partition of %I for values from (%L) to (%L)',
                                    part || '_' || to_char(day, 'YYYYMMDD'), part, day || 'Z', day + 1 || 'Z');
                            end loop;
                        end loop;
                    end $$";
        sqlx::raw_sql(days).execute(&old.pool).await.unwrap();
        let runs = "insert into history.run (shard, run, flow, version, key, generation, trigger, params_json,
                                             created_at_ms, ended_at_ms, state, tasks)
                    select 0, n, 'f', '1', 'k' || n, 1, 'manual', '{}', 1, n, 'failed', 0 from generate_series(2, $1) n";
        let runs = sqlx::query(runs).bind(2 * MOST_REMOVED_RUNS + 1).execute(&old.past).await.unwrap();
        assert_eq!(runs.rows_affected() as i64, 2 * MOST_REMOVED_RUNS);
        old.gateway.keep.pass = Duration::ZERO;
        let whole = MOST_REMOVED_RUNS as u64;
        for (days, runs, more) in [(8, whole, (true, true)), (2, whole, (false, true)), (0, 1, (false, false))] {
            let CleanupReply { journal, history, audit } = old.asked(false).await.unwrap();
            for (kind, removed, more) in [(journal, days, more.0), (audit, days, more.0), (history, runs, more.1)] {
                let kind = kind.unwrap();
                assert_eq!((kind.removed, kind.more, &*kind.stopped), (removed, more, ""));
            }
        }
        assert_eq!(old.left().await, (false, false, false));
        old.drop().await;
    }

    /// Lets every removal from this table of the history fail as one that takes too long, if it is of more rows than
    /// `of`. It stands for outputs so large that so many do not go in time.
    async fn too_slow_for(old: &Old, of: i32) {
        let sql = format!(
            "create sequence if not exists tries;
             create or replace function too_slow() returns trigger language plpgsql as $$ begin
                 perform nextval('public.tries');
                 if (select count(*) from going) > {of} then
                     raise exception 'canceling statement due to statement timeout' using errcode = '57014';
                 end if;
                 return null;
             end $$;
             create or replace trigger too_slow after delete on history.run referencing old table as going
                 for each statement execute function too_slow();
             alter sequence tries restart"
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&old.past).await.unwrap();
    }

    #[tokio::test]
    async fn runs_that_take_too_long_together_go_fewer_at_a_time() {
        let Some(mut old) = Old::new("cleanup_slow").await else { return };
        let more = "insert into history.run (shard, run, flow, version, key, generation, trigger, params_json,
                                             created_at_ms, ended_at_ms, state, tasks)
                    select 0, n, 'f', '1', 'k' || n, 1, 'manual', '{}', 1, n, 'failed', 0 from generate_series(2, 8) n";
        sqlx::raw_sql(more).execute(&old.past).await.unwrap();
        sqlx::raw_sql("update history.run set flow = e'f\\nx' where run = 1").execute(&old.past).await.unwrap();
        let tries = "select last_value from tries";
        let (store, ages) = (old.gateway.store.clone(), Ages { history: Some(1), ..Ages::default() });

        // Not one goes: 1,000 at a time, and then half as many down to 1. The time of a pass does not end the search.
        old.gateway.keep.pass = Duration::ZERO;
        too_slow_for(&old, 0).await;
        let went = old.gateway.keep.pass((&store, Some(1)), &ages, false).await.history;
        let why = "run 1 of the flow \"f\\nx\" alone takes too long to remove, most likely for the size of its outputs or the \
                   number of its tasks and attempts, and the runs that ended after it wait for it";
        assert_eq!((went.gone, went.why().as_str()), (0, why));
        assert_eq!(sqlx::query_scalar::<_, i64>(tries).fetch_one(&old.past).await.unwrap(), 10);

        // What the leader does by itself leaves the history alone for an hour then, also if another kind has it come back
        // after a minute. Whoever calls has it tried at once.
        let sized = async || sqlx::query_scalar::<_, i64>(tries).fetch_one(&old.past).await.unwrap();
        let mut keep = Keep { ages, ..old.gateway.keep.clone() };
        assert!(!keep.upkeep(&store, 1).await, "nothing to come back for before the hour");
        assert_eq!(sized().await, 20);
        let mut dump = old.pool.begin().await.unwrap();
        sqlx::query("select from audit").execute(&mut *dump).await.unwrap();
        keep.ages.audit = Some(1);
        assert!(keep.upkeep(&store, 1).await, "the record is read");
        dump.rollback().await.unwrap();
        assert_eq!(sized().await, 20);
        assert_eq!(old.asked(false).await.unwrap().history.unwrap().stopped, why);
        assert_eq!(sized().await, 30);
        assert!(keep.turn().unwrap().unwrap() > Instant::now() + UPKEEP - Duration::from_secs(60));
        *keep.turn().unwrap() = Some(Instant::now());
        assert!(!keep.upkeep(&store, 1).await);
        assert_eq!(sized().await, 40, "the hour is over");

        // Three at a time do: what took the search is no part of the pass, which ends with its first success here.
        too_slow_for(&old, 3).await;
        let went = old.gateway.keep.pass((&store, Some(1)), &ages, false).await.history;
        assert_eq!((went.gone, went.more, went.stopped), (3, true, None));
        assert_eq!(sqlx::query_scalar::<_, i64>(tries).fetch_one(&old.past).await.unwrap(), 9);

        // The next pass begins with as many as ever.
        too_slow_for(&old, 5).await;
        let went = old.gateway.keep.pass((&store, Some(1)), &ages, false).await.history;
        assert_eq!((went.gone, went.more, went.stopped), (5, false, None));
        assert_eq!(sqlx::query_scalar::<_, i64>(tries).fetch_one(&old.past).await.unwrap(), 1);
        old.drop().await;
    }

    /// The database's clock cannot be moved for a test, so it is this server's that is a month behind it, or ahead.
    #[tokio::test]
    async fn nothing_goes_while_the_clocks_are_far_apart() {
        const HOUR: Ms = 3_600_000;
        let Some(mut old) = Old::new("cleanup_clocks").await else { return };
        let all = Ages { history: Some(1), audit: Some(1), ..Ages::default() };
        let store = old.gateway.store.clone();
        for wall in [|| clock::wall() - 30 * 24 * HOUR, || clock::wall() + 30 * 24 * HOUR, || clock::wall() - 25 * HOUR]
        {
            old.gateway.keep.wall = wall;
            old.gateway.keep.ages = all;
            assert!(old.gateway.keep.upkeep(&store, 1).await, "it comes back soon");
            old.gateway.keep.after_snapshot(&store).await;
            for dry_run in [true, false] {
                let CleanupReply { journal, history, audit } = old.asked(dry_run).await.unwrap();
                for kind in [journal, history, audit].map(Option::unwrap) {
                    assert_eq!((kind.removed, &*kind.stopped), (0, CLOCKS));
                }
            }
            assert_eq!(old.left().await, (true, true, true));
        }
        old.gateway.keep.wall = || clock::wall() - HOUR;
        old.gateway.keep.ages = Ages::default();
        old.gateway.keep.after_snapshot(&store).await;
        let yugabyte = store.database().unwrap().yugabyte;
        assert_eq!(old.left().await, (yugabyte, true, true), "a standby lets go of the journal alone, if at all");
        old.gateway.keep.ages = all;
        assert!(!old.gateway.keep.upkeep(&store, 1).await);
        assert_eq!(old.left().await, (false, false, false));
        old.drop().await;
    }

    /// Both databases are on one server here, with one clock. So this shows that the history's is asked for the time, and
    /// not that it may differ from the journal's.
    #[tokio::test]
    async fn the_history_is_asked_for_its_own_time() {
        let Some(old) = Old::new("cleanup_time").await else { return };
        let (keep, lease) = (&old.gateway.keep, (&old.gateway.store, Some(1)));
        assert_eq!(keep.barred(lease, keep.history.as_ref()).await.unwrap(), None);
        let nowhere = History::new("postgres://127.0.0.1:1/none", 0).unwrap();
        assert!(keep.barred(lease, Some(&nowhere)).await.is_err());
        old.drop().await;
    }

    /// Another server takes over while the first days go: with the same transaction, so that nothing is left to chance.
    #[tokio::test]
    async fn inv3_a_leader_that_is_replaced_in_a_cleanup_removes_nothing_more() {
        let Some(old) = Old::new("cleanup_replaced").await else { return };
        let more = "do $$ declare day date; begin
                        for day in select generate_series(date '2020-01-02', '2020-01-10', '1 day')::date loop
                            execute format('create table %I partition of fact for values from (%L) to (%L)',
                                           'fact_' || to_char(day, 'YYYYMMDD'), day || 'Z', day + 1 || 'Z');
                        end loop;
                    end $$;
                    create function replaced() returns event_trigger language plpgsql as $$ begin
                        update core_lease set epoch = 2;
                    end $$;
                    create event trigger replaced on sql_drop execute function replaced()";
        sqlx::raw_sql(more).execute(&old.pool).await.unwrap();
        let CleanupReply { journal, history, audit } = old.asked(false).await.unwrap();
        let journal = journal.unwrap();
        assert_eq!((journal.removed, &*journal.stopped), (8, REPLACED), "the transaction under way, and not the next");
        for kind in [history, audit].map(Option::unwrap) {
            assert_eq!((kind.removed, &*kind.stopped), (0, REPLACED));
        }
        assert_eq!(old.left().await, (false, true, true));
        // What the leader does by itself goes by the same check.
        let keep =
            Keep { ages: Ages { history: Some(1), audit: Some(1), ..Ages::default() }, ..old.gateway.keep.clone() };
        assert!(keep.upkeep(&old.gateway.store, 1).await);
        assert_eq!(old.left().await, (false, true, true));
        old.drop().await;
    }

    #[tokio::test]
    async fn one_cleanup_goes_at_a_time() {
        let Some(old) = Old::new("cleanup_twice").await else { return };
        let (store, keep) = (&old.gateway.store, &old.gateway.keep);
        let rows = async || store.audit(&AuditFilter::default(), 10).await.unwrap().rows.len();
        let refused = async |dry_run| {
            let refusal = old.asked(dry_run).await.unwrap_err();
            assert_eq!((refusal.code(), refusal.message()), (Code::Aborted, "a cleanup is under way"));
        };
        // A late batch in the old day, for which the first one waits.
        let held = async || {
            let mut batch = old.pool.begin().await.unwrap();
            sqlx::raw_sql("lock table fact_20200101 in row exclusive mode").execute(&mut *batch).await.unwrap();
            batch
        };
        let under_way = async || {
            let deadline = Instant::now() + Duration::from_secs(10);
            while keep.turn().is_some() {
                assert!(Instant::now() < deadline, "none is under way");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };

        let batch = held().await;
        let others = async {
            under_way().await;
            refused(true).await;
            assert!(keep.upkeep(store, 1).await, "the leader comes back soon");
            batch.rollback().await.unwrap();
        };
        let (by_itself, ()) = tokio::join!(keep.upkeep(store, 1), others);
        assert!(!by_itself);
        assert_eq!((old.left().await, rows().await), ((false, true, true), 0));

        sqlx::raw_sql(
            "create table fact_20200101 partition of fact for values from ('2020-01-01Z') to ('2020-01-02Z')",
        )
        .execute(&old.pool)
        .await
        .unwrap();
        let batch = held().await;
        let others = async {
            under_way().await;
            refused(false).await;
            refused(true).await;
            batch.rollback().await.unwrap();
        };
        let (first, ()) = tokio::join!(old.asked(false), others);
        assert_eq!(first.unwrap().journal.unwrap().removed, 1);
        assert_eq!(rows().await, 1, "of the one that was made");
        old.asked(false).await.unwrap();
        assert_eq!((old.left().await, rows().await), ((false, false, false), 2));
        old.drop().await;
    }
}
