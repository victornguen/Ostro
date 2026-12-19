-- The journal of facts. The leader appends a batch in one fenced transaction; standbys and readers fold what they
-- read. The tables of the older journal stay until the server no longer uses them.

-- `last_seq` makes every batch name the journal it extends, so no gap and no repeat can be committed.
alter table core_lease
    add column address text not null default '',
    add column last_seq bigint not null default 0;

-- Partitions are made ahead and dropped whole, so old facts leave without vacuum. The key must hold `at` because it
-- is the partition key; `seq` alone stays unique because the lease row fences every batch.
create table fact (
    shard smallint not null,
    seq bigint not null,
    at timestamptz not null,
    kind text not null,
    payload bytea not null,
    primary key (shard, seq, at)
) partition by range (at);

-- The backstop that a scheduled run is never created twice. Rows are never deleted.
create table run_key (
    shard smallint not null,
    flow_id text not null,
    run_key text not null,
    run_id bigint not null,
    generation integer not null,
    primary key (shard, flow_id, run_key)
);

-- ponytail: bodies live here until the object store exists; then this row keeps only a pointer to the object.
create table snapshot (
    shard smallint not null,
    seq bigint not null,
    body bytea not null,
    created_at timestamptz not null default now(),
    primary key (shard, seq)
);

-- Creating a partition locks `fact`, which the leader writes every few milliseconds: rather fail and try again at the
-- next upkeep than queue the leader behind a lock long enough to cost its lease.
create function keep_fact_partitions(days_ahead integer) returns void language plpgsql as $$
declare
    day date;
begin
    perform set_config('lock_timeout', '200ms', true);
    for day in select generate_series(current_date, current_date + days_ahead, interval '1 day')::date loop
        execute format('create table if not exists %I partition of fact for values from (%L) to (%L)',
                       'fact_' || to_char(day, 'YYYYMMDD'), day::timestamp at time zone 'utc',
                       (day + 1)::timestamp at time zone 'utc');
    end loop;
end $$;

-- A partition goes only when every shard's latest snapshot covers all of its facts: recovery replays the journal
-- after the snapshot, so nothing it needs may be gone. A shard writes facts only while it has a lease row.
create function drop_old_fact_partitions(days_kept integer) returns void language plpgsql as $$
declare
    old record;
    covered boolean;
begin
    perform set_config('lock_timeout', '200ms', true);
    for old in select c.oid::regclass as name from pg_inherits i join pg_class c on c.oid = i.inhrelid
               where i.inhparent = 'fact'::regclass
                 -- `case`, because `and` does not promise to test the name before `to_date` reads it
                 and case when c.relname ~ '^fact_[0-9]{8}$'
                          then to_date(right(c.relname, 8), 'YYYYMMDD') < current_date - days_kept end loop
        execute format('select not exists (select from core_lease l where exists (
                            select from %s f where f.shard = l.shard and f.seq > coalesce(
                                (select max(s.seq) from snapshot s where s.shard = l.shard), 0)))', old.name)
            into covered;
        if covered then
            execute format('drop table %s', old.name);
        end if;
    end loop;
end $$;
