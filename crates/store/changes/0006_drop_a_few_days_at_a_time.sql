-- Old days leave the journal and the audit record a few at a time, and whoever asks is told how many went and how many
-- are left. What a drop would take is said by a function that only reads, `old_fact_days` or `old_audit_days`, and the
-- drop goes by the same one: so what is announced and what is done cannot differ.
-- This file replaces the body of `drop_old_fact_partitions` that 0003 gave it: a later change of the rule goes into a
-- later file. What the header of 0005 says holds for rows one by one: since this file they leave by whole days.
-- `docs/adr/0035-how-long-data-is-kept.md` says what is kept for how long, `docs/adr/0024-schema-changes.md` how a file
-- here is written.

set local lock_timeout = '200ms';

-- The days of the journal that ended more than so many days ago, the oldest first, and what keeps each. `waits_for` is
-- null for one that is free to go: no shard that archives has a fact there which is not archived, and every shard's
-- oldest kept snapshot covers all of its facts.
create function old_fact_days(days_kept integer, out part regclass, out day date, out waits_for text)
returns setof record language plpgsql as $$
begin
    for part, day in select c.oid::regclass, to_date(right(c.relname, 8), 'YYYYMMDD')
                     from pg_inherits i join pg_class c on c.oid = i.inhrelid
                     where i.inhparent = 'fact'::regclass
                       -- `case` for the reason given in 0001
                       and case when c.relname ~ '^fact_[0-9]{8}$'
                                then to_date(right(c.relname, 8), 'YYYYMMDD') < current_date - days_kept end
                     order by c.relname loop
        if exists (select from fact_archiving a where fact_day_unarchived(part, day, a.shard)) then
            waits_for := 'archive';
        else
            execute format('select case when exists (select from core_lease l where exists (
                                select from %s f where f.shard = l.shard and f.seq > coalesce(
                                    (select min(s.seq) from snapshot s where s.shard = l.shard), 0)))
                            then ''snapshot'' end', part)
                into waits_for;
        end if;
        return next;
    end loop;
end $$;

-- At most 8 days a call. A drop locks `fact`, which the leader writes every few milliseconds, until its transaction
-- ends, and after an age was shortened there may be hundreds. `free` counts those that the next call can take.
create function drop_old_fact_days(
    days_kept integer, out dropped integer, out free integer, out waiting integer, out up_to date
) language plpgsql as $$
declare
    old record;
    locked regclass[] := '{}';
    going regclass[] := '{}';
    part regclass;
    unarchived integer := 0;
    oldest date;
begin
    -- At any other level the second look below would not see what a batch committed while its partition's lock was
    -- waited for.
    if current_setting('transaction_isolation') <> 'read committed' then
        raise exception 'old days of the journal are dropped only at the isolation level read committed, not %',
            current_setting('transaction_isolation');
    end if;
    -- Of a partition this old, a lock that waits is in nobody's way but a late batch's, which is behind the same commit
    -- anyway. 200 ms, as below, was at times shorter than one commit on a busy disk, and then nothing was dropped.
    perform set_config('lock_timeout', '2s', true);
    -- A shard whose first archiver comes now has to wait until this is done, or it would be given a day that is going. Other
    -- drops wait too: two that had both locked a partition below would each wait for the other to let go of it.
    lock table fact_archiving in share row exclusive mode;
    for old in select o.part from old_fact_days(days_kept) o where o.waits_for is null order by o.day limit 8 loop
        -- Waits for batches that are writing into the partition and keeps new ones out until the drop commits.
        execute format('lock table %s in share mode', old.part);
        locked := locked || old.part;
    end loop;
    -- So this second look sees every fact that the drop would remove.
    dropped := 0;
    free := 0;
    waiting := 0;
    for old in select * from old_fact_days(days_kept) o order by o.day loop
        if old.waits_for is not null then
            waiting := waiting + 1;
            if old.waits_for = 'archive' then
                unarchived := unarchived + 1;
                oldest := coalesce(oldest, old.day);
            end if;
        elsif old.part = any (locked) then
            going := going || old.part;
            dropped := dropped + 1;
            up_to := old.day;
        else
            free := free + 1;
        end if;
    end loop;
    -- All that may wait or take time is behind us, and we rather fail and try again than queue the leader for long.
    perform set_config('lock_timeout', '200ms', true);
    foreach part in array going loop
        execute format('drop table %s', part);
    end loop;
    if unarchived > 0 then
        raise warning 'days of the journal that are older than % days and wait for their archive: %, the oldest is %',
            days_kept, unarchived, to_char(oldest, 'YYYY-MM-DD');
    end if;
end $$;

-- What builds from before this file call. It goes on giving nothing: a session that has the statement prepared, as
-- theirs do, would be refused for ever once the function's result had another type.
create or replace function drop_old_fact_partitions(days_kept integer) returns void language plpgsql as $$
begin
    perform drop_old_fact_days(days_kept);
end $$;

-- The same for the audit record, where nothing keeps an old day. It reads the catalog alone and locks no day.
create function old_audit_days(days_kept integer, out part regclass, out day date)
returns setof record language plpgsql as $$
begin
    return query
        select c.oid::regclass, to_date(right(c.relname, 8), 'YYYYMMDD')
        from pg_inherits i join pg_class c on c.oid = i.inhrelid
        where i.inhparent = 'audit'::regclass
          and case when c.relname ~ '^audit_[0-9]{8}$'
                   then to_date(right(c.relname, 8), 'YYYYMMDD') < current_date - days_kept end
        order by c.relname;
end $$;

create function drop_old_audit_days(days_kept integer, out dropped integer, out free integer, out up_to date)
language plpgsql as $$
declare
    old record;
begin
    dropped := 0;
    free := 0;
    if not exists (select from old_audit_days(days_kept)) then
        return;
    end if;
    -- Whoever changes something writes here, so the lock is not waited for long. The first drop would take it anyway:
    -- taken before the days are looked at, no other drop is in the way of this one.
    perform set_config('lock_timeout', '200ms', true);
    lock table only audit in access exclusive mode;
    for old in select * from old_audit_days(days_kept) o order by o.day loop
        if dropped < 8 then
            execute format('drop table %s', old.part);
            dropped := dropped + 1;
            up_to := old.day;
        else
            free := free + 1;
        end if;
    end loop;
end $$;
