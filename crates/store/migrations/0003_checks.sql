-- Both bodies are stable (`extract` from a timestamptz, `timestamptz + interval`). Declared immutable, they were never
-- inlined: every row of a batch made several SQL function calls.
create or replace function to_ms(t timestamptz) returns bigint
    language sql stable strict parallel safe
    return (extract(epoch from t) * 1000)::bigint;

create or replace function from_ms(ms bigint) returns timestamptz
    language sql stable strict parallel safe
    return timestamptz '1970-01-01 00:00:00+00' + ms * interval '1 millisecond';

-- Leaves partitions that it did not name alone, such as a default one: before, their names made it fail, and with it
-- every core at its start. Without `days_kept` it drops nothing: dropping locks `event`, which a takeover must not wait for.
create or replace function keep_event_partitions(days_ahead integer, days_kept integer) returns void
language plpgsql as $$
declare
    day date;
    old record;
begin
    for day in select generate_series(current_date, current_date + days_ahead, interval '1 day')::date loop
        execute format('create table if not exists %I partition of event for values from (%L) to (%L)',
                       'event_' || to_char(day, 'YYYYMMDD'), day::timestamp at time zone 'utc',
                       (day + 1)::timestamp at time zone 'utc');
    end loop;
    for old in select c.oid::regclass as name from pg_inherits i join pg_class c on c.oid = i.inhrelid
               where i.inhparent = 'event'::regclass and days_kept is not null
                 -- `case`, because `and` does not promise to test the name before `to_date` reads it
                 and case when c.relname ~ '^event_[0-9]{8}$'
                          then to_date(right(c.relname, 8), 'YYYYMMDD') < current_date - days_kept end loop
        execute format('drop table %s', old.name);
    end loop;
end $$;

-- The core keeps these in u16 and u32. A row out of range would fail every core at its start. Validated in the next
-- migration, which does not keep writes out while it reads the tables.
alter table task
    add constraint task_task_range check (task between 0 and 65535) not valid,
    add constraint task_try_number_range check (try_number between 0 and 4294967295) not valid,
    add constraint task_losses_range check (losses between 0 and 4294967295) not valid,
    add constraint task_reschedules_range check (reschedules between 0 and 4294967295) not valid,
    add constraint task_length_range check (length between 0 and 4294967295) not valid;
alter table xcom add constraint xcom_task_range check (task between 0 and 65535) not valid;
alter table pool add constraint pool_slots_range check (slots <= 4294967295) not valid;
