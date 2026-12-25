-- Run history: a read model of the journal, one row per run, task and attempt. A projector writes it from committed
-- facts, one node at a time per shard; nothing here decides anything, and all of it can be built again from the facts.
-- Every session has `search_path=history`, so these are the tables of that schema, with a table of migrations of its
-- own: the journal's may live in the same database.
-- Times are the journal's own milliseconds, so nothing is converted. The words for states are those of the journal.

-- How far history has got.
create table projected (
    shard smallint primary key,
    seq bigint not null default 0,
    -- Of the latest fact that was read; 0: none yet.
    time_ms bigint not null default 0,
    -- As of `seq` the journal tells who caused a failure.
    tells_causes boolean not null default false,
    moved_at timestamptz not null default now()
);

-- Facts that were gone before they were read.
create table gap (
    shard smallint not null,
    from_seq bigint not null,
    to_seq bigint not null,
    -- Of the last fact read before it, null if there was none, and of the first after it.
    from_ms bigint,
    to_ms bigint not null,
    seen_at timestamptz not null default now(),
    primary key (shard, from_seq)
);

-- `graph_json`, as `run.params_json`, is text: nothing searches it, and jsonb refuses an escaped zero character.
create table flow_version (
    shard smallint not null,
    flow text not null,
    version text not null,
    -- Null: known from a snapshot, after a gap.
    registered_at_ms bigint,
    -- By position.
    task_ids text[] not null,
    graph_json text not null,
    primary key (shard, flow, version)
);

create table run (
    shard smallint not null,
    run bigint not null,
    flow text not null,
    version text not null,
    -- "C", so that an index finds the keys with a given start.
    key text collate "C" not null,
    partition text,
    generation integer not null,
    trigger text not null,
    params_json text not null,
    created_at_ms bigint not null,
    -- Null for good: cancelled while queued.
    started_at_ms bigint,
    ended_at_ms bigint,
    state text not null,
    tasks bigint not null,
    tasks_done bigint not null default 0,
    primary key (shard, run)
);
-- `key` last, so that a key's start is decided in the index, without fetching the rows that do not match.
create index run_by_end on run (shard, state, ended_at_ms desc, run desc, key);
create index run_of_flow on run (shard, flow, state, ended_at_ms desc, run desc, key);
create index run_by_key on run (shard, key);

-- A task without a row is pending.
create table task (
    shard smallint not null,
    run bigint not null,
    position integer not null,
    id text not null,
    state text not null,
    attempts bigint not null,
    user_failures bigint not null,
    infra_failures bigint not null,
    ready_at_ms bigint,
    ended_at_ms bigint,
    primary key (shard, run, position)
);

create table attempt (
    shard smallint not null,
    run bigint not null,
    position integer not null,
    number bigint not null,
    agent text not null,
    assigned_at_ms bigint not null,
    -- Null for good: never accepted.
    started_at_ms bigint,
    ended_at_ms bigint,
    -- succeeded, failed, cancelled or abandoned. Null: under way.
    outcome text,
    -- task, platform or lost. Null: it did not fail, or the journal did not tell yet.
    failed_by text,
    reason text,
    primary key (shard, run, position, number)
);
