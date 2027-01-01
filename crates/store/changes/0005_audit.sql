-- Who did what: a row for each change that a caller asked for, written in the transaction of the change itself. It is
-- no fact of the journal, and nothing folds it. No statement of the system updates or deletes a row.
-- `docs/adr/0034-who-did-what.md` says what is recorded, `docs/adr/0024-schema-changes.md` how a file here is written.

set local lock_timeout = '200ms';

-- Cut by the days of UTC as `fact` is, so that old days can leave whole. `id` comes from one sequence, and whoever
-- writes holds the lease row of its shard first: within a shard a later commit has a higher one. `at` has whole
-- milliseconds, which a reader's place in the list is given in.
--
-- There is no check on what a row holds: a leader's batch that Postgres refuses is tried again until the lease is lost.
create table audit (
    shard smallint not null,
    at timestamptz not null,
    id bigserial not null,
    epoch bigint not null,
    actor text not null,
    proven text not null,
    groups text[] not null,
    via text not null,
    action text not null,
    target text not null,
    details jsonb not null,
    primary key (shard, at, id)
) partition by range (at);

-- One for each filter, in the order of the list. Of two texts only the start: an entry of an index has room for about
-- 2,700 bytes, and a longer name must not stop the change that it stands beside.
create index audit_actor on audit (shard, left(actor, 256), at, id);
create index audit_target on audit (shard, left(target, 256), at, id);
create index audit_action on audit (shard, action, at, id);

-- As `keep_fact_partitions`, and called with it.
create function keep_audit_partitions(days_ahead integer) returns void language plpgsql as $$
declare
    day date;
begin
    perform set_config('lock_timeout', '200ms', true);
    for day in select generate_series(current_date, current_date + days_ahead, interval '1 day')::date loop
        execute format('create table if not exists %I partition of audit for values from (%L) to (%L)',
                       'audit_' || to_char(day, 'YYYYMMDD'), day::timestamp at time zone 'utc',
                       (day + 1)::timestamp at time zone 'utc');
    end loop;
end $$;
