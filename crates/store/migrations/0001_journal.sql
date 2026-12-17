-- The journal of the control plane. The active core writes it in batches and reads it only when it takes over.
-- Every key starts with the shard, so DAGs can be split between several cores later without moving data.

create function to_ms(t timestamptz) returns bigint
    language sql immutable strict parallel safe
    return (extract(epoch from t) * 1000)::bigint;

create function from_ms(ms bigint) returns timestamptz
    language sql immutable strict parallel safe
    return timestamptz '1970-01-01 00:00:00+00' + ms * interval '1 millisecond';

-- Which core is active. Every batch checks the epoch, so a core that lost its lease can write nothing.
create table core_lease (
    shard smallint primary key,
    epoch bigint not null,
    holder text not null,
    expires_at timestamptz not null
);

create table dag_version (
    shard smallint not null,
    dag_id text not null,
    version text not null,
    graph jsonb not null,
    created_at timestamptz not null default now(),
    primary key (shard, dag_id, version)
);

create table dag (
    shard smallint not null,
    dag_id text not null,
    version text not null,
    paused boolean not null,
    next_run_at timestamptz,
    primary key (shard, dag_id),
    foreign key (shard, dag_id, version) references dag_version
);

create table pool (
    shard smallint not null,
    name text not null,
    slots bigint not null check (slots >= 0),
    primary key (shard, name)
);

create table run (
    shard smallint not null,
    id bigint not null,
    dag_id text not null,
    version text not null,
    run_key text not null,
    kind text not null check (kind in ('scheduled', 'manual')),
    state text not null check (state in ('queued', 'running', 'success', 'failed')),
    logical_at timestamptz,
    interval_start timestamptz,
    interval_end timestamptz,
    run_after timestamptz not null,
    created_at timestamptz not null,
    started_at timestamptz,
    finished_at timestamptz,
    conf jsonb not null,
    primary key (shard, id),
    unique (shard, dag_id, run_key),
    foreign key (shard, dag_id, version) references dag_version
);

create index run_active on run (shard, id) where state in ('queued', 'running');

create table task (
    shard smallint not null,
    run bigint not null,
    task integer not null,
    map integer not null,
    state text not null check (state in (
        'waiting', 'ready', 'running', 'sleeping', 'success', 'failed', 'skipped', 'upstream_failed', 'expanded')),
    try_number bigint not null,
    losses bigint not null,
    attempt bigint,
    worker text,
    accepted bigint,
    ready_at timestamptz,
    started_at timestamptz,
    try_started_at timestamptz,
    reschedules bigint not null,
    wake_at timestamptz,
    finished_at timestamptz,
    length bigint,
    primary key (shard, run, task, map),
    foreign key (shard, run) references run on delete cascade,
    check ((state = 'running') = (attempt is not null and worker is not null))
) with (fillfactor = 70); -- no indexed column ever changes, so updates can stay in the same page

-- What tasks returned or pushed. A value counts only while `attempt` is the one the task's result was accepted from:
-- as in Airflow, a new attempt starts without the values of the last one. Larger values belong in object storage,
-- which is not built yet.
create table xcom (
    shard smallint not null,
    run bigint not null,
    task integer not null,
    map integer not null,
    key text not null,
    attempt bigint not null,
    value text not null check (octet_length(value) <= 65536),
    primary key (shard, run, task, key, map),
    foreign key (shard, run) references run on delete cascade
);

-- Every transition, for people and for the history database. Partitions are made ahead of time and dropped whole.
create table event (
    at timestamptz not null default now(),
    shard smallint not null,
    epoch bigint not null,
    run bigint not null,
    task integer,
    map integer,
    state text not null,
    try_number bigint,
    attempt bigint,
    worker text
) partition by range (at);

create index event_run on event (shard, run);

create function keep_event_partitions(days_ahead integer, days_kept integer) returns void language plpgsql as $$
declare
    day date;
    old record;
begin
    for day in select generate_series(current_date, current_date + days_ahead, interval '1 day')::date loop
        execute format('create table if not exists %I partition of event for values from (%L) to (%L)',
                       'event_' || to_char(day, 'YYYYMMDD'), day::timestamp at time zone 'utc',
                       (day + 1)::timestamp at time zone 'utc');
    end loop;
    for old in select inhrelid::regclass as name from pg_inherits
               where inhparent = 'event'::regclass
                 and to_date(right(inhrelid::regclass::text, 8), 'YYYYMMDD') < current_date - days_kept loop
        execute format('drop table %s', old.name);
    end loop;
end $$;
