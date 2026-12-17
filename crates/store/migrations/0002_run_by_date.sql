-- Tasks ask for the previous run of their DAG and for runs of others on the same date.
create index run_by_date on run (shard, dag_id, logical_at desc nulls last);
