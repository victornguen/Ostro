with lease as materialized (
    select shard, epoch from core_lease where shard = $1 and epoch = $2 for share
), versions as (
    insert into dag_version (shard, dag_id, version, graph)
    select l.shard, n.dag_id, n.version, n.graph
    from lease l, json_to_recordset($3::json) as n (dag_id text, version text, graph jsonb)
    on conflict (shard, dag_id, version) do nothing
), dags as (
    insert into dag as d (shard, dag_id, version, paused, next_run_at)
    select l.shard, n.dag_id, n.version, n.paused, from_ms(n.next_run_at)
    from lease l, json_to_recordset($4::json) as n (dag_id text, version text, paused boolean, next_run_at bigint)
    on conflict (shard, dag_id) do update
    set version = excluded.version, paused = excluded.paused, next_run_at = excluded.next_run_at
), pools as (
    insert into pool (shard, name, slots)
    select l.shard, n.name, n.slots from lease l, json_to_recordset($5::json) as n (name text, slots bigint)
    on conflict (shard, name) do update set slots = excluded.slots
), runs as (
    insert into run (shard, id, dag_id, version, run_key, kind, state, logical_at, interval_start, interval_end,
                     run_after, created_at, started_at, finished_at, conf)
    select l.shard, n.id, n.dag_id, n.version, n.run_key, n.kind, n.state, from_ms(n.logical_at),
           from_ms(n.interval_start), from_ms(n.interval_end), from_ms(n.run_after), from_ms(n.created_at),
           from_ms(n.started_at), from_ms(n.finished_at), n.conf
    from lease l, json_to_recordset($6::json) as n (
        id bigint, dag_id text, version text, run_key text, kind text, state text, logical_at bigint,
        interval_start bigint, interval_end bigint, run_after bigint, created_at bigint, started_at bigint,
        finished_at bigint, conf jsonb)
    on conflict (shard, id) do update
    set state = excluded.state, started_at = excluded.started_at, finished_at = excluded.finished_at
), tasks as (
    insert into task (shard, run, task, map, state, try_number, losses, attempt, worker, accepted, ready_at,
                      started_at, try_started_at, reschedules, wake_at, finished_at, length)
    select l.shard, n.run, n.task, n.map, n.state, n.try_number, n.losses, n.attempt, n.worker, n.accepted,
           from_ms(n.ready_at), from_ms(n.started_at), from_ms(n.try_started_at), n.reschedules, from_ms(n.wake_at),
           from_ms(n.finished_at), n.length
    from lease l, json_to_recordset($7::json) as n (
        run bigint, task integer, map integer, state text, try_number bigint, losses bigint, attempt bigint,
        worker text, accepted bigint, ready_at bigint, started_at bigint, try_started_at bigint, reschedules bigint,
        wake_at bigint, finished_at bigint, length bigint)
    on conflict (shard, run, task, map) do update
    set state = excluded.state, try_number = excluded.try_number, losses = excluded.losses,
        attempt = excluded.attempt, worker = excluded.worker, accepted = excluded.accepted,
        ready_at = excluded.ready_at, started_at = excluded.started_at, try_started_at = excluded.try_started_at,
        reschedules = excluded.reschedules, wake_at = excluded.wake_at, finished_at = excluded.finished_at,
        length = excluded.length
), events as (
    insert into event (shard, epoch, run, task, map, state, try_number, attempt, worker)
    select l.shard, l.epoch, n.run, n.task, n.map, n.state, n.try_number, n.attempt, n.worker
    from lease l, json_to_recordset($8::json) as n (
        run bigint, task integer, map integer, state text, try_number bigint, attempt bigint, worker text)
), xcoms as (
    insert into xcom (shard, run, task, map, key, attempt, value)
    select l.shard, n.run, n.task, n.map, n.key, n.attempt, n.value
    from lease l, json_to_recordset($9::json) as n (
        run bigint, task integer, map integer, key text, attempt bigint, value text)
    on conflict (shard, run, task, key, map) do update set attempt = excluded.attempt, value = excluded.value
)
select count(*) from lease
