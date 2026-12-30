-- Which days of the journal are archived, and what each holds. Nothing reads or writes it yet.
-- Read `docs/adr/0024-schema-changes.md` before adding a file here: a change only adds, because older builds go on
-- leading and following with it in place.

-- Longer than this the leader's writes must not queue behind a change that waits for a lock. It is tried again.
set local lock_timeout = '200ms';

create table fact_archive (
    shard smallint,
    day date,
    first_seq bigint not null,
    last_seq bigint not null,
    archived_at timestamptz not null default now(),
    primary key (shard, day)
);
