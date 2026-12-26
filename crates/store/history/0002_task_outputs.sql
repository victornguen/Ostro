-- What a task that succeeded returned: the outputs of its fact, as JSON. An empty list is a task that returned nothing.
-- Null: not recorded. The task did not succeed, or it did before this column was there.
-- Text for the reason `flow_version.graph_json` is. Only the read of one task's data asks for it.

-- The table is locked for a moment, and what reads it queues behind the wait for that. So it is not waited for long, as
-- while the database is dumped: the server that migrates tries again. sqlx runs this file in one transaction.
set local lock_timeout = '2s';
alter table task add column outputs_json text;
