-- Two holes in dropping old fact partitions. A batch still writing into a partition was invisible to the check, and
-- committed while the drop waited for its lock: its facts went with the partition. And only the latest snapshot was
-- protected, so the older ones that are kept in case the latest is bad were useless after a drop.
create or replace function drop_old_fact_partitions(days_kept integer) returns void language plpgsql as $$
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
        -- Waits for batches that are writing into the partition and keeps new ones out until the drop commits, so the
        -- check below sees every fact that the drop would remove.
        execute format('lock table %s in share mode', old.name);
        execute format('select not exists (select from core_lease l where exists (
                            select from %s f where f.shard = l.shard and f.seq > coalesce(
                                (select min(s.seq) from snapshot s where s.shard = l.shard), 0)))', old.name)
            into covered;
        if covered then
            execute format('drop table %s', old.name);
        end if;
    end loop;
end $$;
