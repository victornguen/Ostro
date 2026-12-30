-- No day of the journal is dropped before it is archived, once a shard has begun to archive. From here on
-- `fact_archive`, which 0002 made, is written by the archiver and read by the drop.
-- `migrations/0001_journal.sql` still holds the body that `drop_old_fact_partitions` had before. The rule now lives
-- here, and a later change of it goes into a later file. To run 0001 again by hand would bring the old body back.
-- `docs/adr/0024-schema-changes.md` says how a file here is written.

set local lock_timeout = '200ms';

-- The shards that archive, from their first archiver on. The system never removes a row: a node that does not archive,
-- by its settings or because it is of an older build, must not drop what the others have yet to archive.
create table fact_archiving (
    shard smallint primary key,
    since timestamptz not null default now()
);

-- Does this partition hold a fact of the shard that the day's record does not cover? Facts between the ends of a record
-- were all read by who made it, and no seq is ever written twice: so the two ends are enough, and each is one look into
-- the primary key.
create function fact_day_unarchived(part regclass, day date, of_shard smallint) returns boolean language plpgsql as $$
declare
    recorded record;
    unarchived boolean;
begin
    select a.first_seq, a.last_seq into recorded
        from fact_archive a where a.shard = of_shard and a.day = fact_day_unarchived.day;
    -- Without a record every seq is before the first one.
    execute format('select exists (select from %1$s f where f.shard = $1 and f.seq < $2)
                        or exists (select from %1$s f where f.shard = $1 and f.seq > $3)', part)
        into unarchived
        using of_shard, coalesce(recorded.first_seq, 9223372036854775807),
              coalesce(recorded.last_seq, 9223372036854775807);
    return unarchived;
end $$;

-- The oldest day that ended at least a full day ago and is not archived whole. Partitions are cut on the days of UTC, so
-- today is asked for in UTC too, whatever the session's zone.
create function next_unarchived_fact_day(of_shard smallint) returns date language plpgsql as $$
declare
    past record;
begin
    for past in select c.oid::regclass as name, to_date(right(c.relname, 8), 'YYYYMMDD') as day
                from pg_inherits i join pg_class c on c.oid = i.inhrelid
                where i.inhparent = 'fact'::regclass
                  -- `case` for the reason given in 0001
                  and case when c.relname ~ '^fact_[0-9]{8}$'
                           then to_date(right(c.relname, 8), 'YYYYMMDD') < (now() at time zone 'utc')::date - 1 end
                order by c.relname loop
        if fact_day_unarchived(past.name, past.day, of_shard) then
            return past.day;
        end if;
    end loop;
    return null;
end $$;

-- As in 0001, a partition goes only when every shard's oldest kept snapshot covers all of its facts. And now only when
-- no shard that archives has a fact there which is not archived.
create or replace function drop_old_fact_partitions(days_kept integer) returns void language plpgsql as $$
declare
    old record;
    covered boolean;
    waiting integer := 0;
    oldest date;
    free regclass[] := '{}';
    part regclass;
begin
    -- At any other level the checks below would not see what a batch committed while its partition's lock was waited for.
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
    for old in select c.oid::regclass as name, to_date(right(c.relname, 8), 'YYYYMMDD') as day
               from pg_inherits i join pg_class c on c.oid = i.inhrelid
               where i.inhparent = 'fact'::regclass
                 and case when c.relname ~ '^fact_[0-9]{8}$'
                          then to_date(right(c.relname, 8), 'YYYYMMDD') < current_date - days_kept end
               order by c.relname loop
        -- Waits for batches that are writing into the partition and keeps new ones out until the drop commits, so both
        -- checks below see every fact that the drop would remove.
        execute format('lock table %s in share mode', old.name);
        if exists (select from fact_archiving a where fact_day_unarchived(old.name, old.day, a.shard)) then
            waiting := waiting + 1;
            oldest := coalesce(oldest, old.day);
            continue;
        end if;
        execute format('select not exists (select from core_lease l where exists (
                            select from %s f where f.shard = l.shard and f.seq > coalesce(
                                (select min(s.seq) from snapshot s where s.shard = l.shard), 0)))', old.name)
            into covered;
        if covered then
            free := free || old.name;
        end if;
    end loop;
    -- A drop locks `fact`, which the leader writes every few milliseconds, until this function is done. So all that may
    -- wait or take time is behind us, and we rather fail and try again at the next upkeep than queue the leader for long.
    perform set_config('lock_timeout', '200ms', true);
    foreach part in array free loop
        execute format('drop table %s', part);
    end loop;
    if waiting > 0 then
        raise warning 'days of the journal that are older than % days and wait for their archive: %, the oldest is %',
            days_kept, waiting, to_char(oldest, 'YYYY-MM-DD');
    end if;
end $$;
