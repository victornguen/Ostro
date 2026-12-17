-- Read-only. Start delays in the Airflow 3 metadata database, per hour, over the last :days days.
--   psql "$AIRFLOW_REPLICA_DSN" -X -q -v ON_ERROR_STOP=1 -v days=7 --csv -f start_delays.sql > start_delays.csv
-- `excluded` counts attempts whose timestamps are out of order: a deferred task that resumes keeps its
-- first start_date but gets a new queued_dttm, so its delay cannot be read from these columns.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '5min';
\ir attempts.psql

WITH attempt AS (
    SELECT * FROM :attempts AS a
     WHERE scheduled_dttm >= now() - make_interval(days => :days) AND queued_dttm IS NOT NULL
), delay AS (
    SELECT date_trunc('hour', scheduled_dttm) AS hour, 'scheduled -> queued' AS step,
           extract(epoch FROM queued_dttm - scheduled_dttm) AS seconds
      FROM attempt
    UNION ALL
    SELECT date_trunc('hour', queued_dttm), 'queued -> running',
           extract(epoch FROM start_date - queued_dttm)
      FROM attempt WHERE start_date IS NOT NULL
)
SELECT hour, step,
       count(*) FILTER (WHERE seconds >= 0) AS attempts,
       round((percentile_cont(0.50) WITHIN GROUP (ORDER BY seconds) FILTER (WHERE seconds >= 0))::numeric, 3) AS p50_s,
       round((percentile_cont(0.95) WITHIN GROUP (ORDER BY seconds) FILTER (WHERE seconds >= 0))::numeric, 3) AS p95_s,
       round((percentile_cont(0.99) WITHIN GROUP (ORDER BY seconds) FILTER (WHERE seconds >= 0))::numeric, 3) AS p99_s,
       count(*) FILTER (WHERE seconds < 0) AS excluded
  FROM delay
 GROUP BY hour, step
 ORDER BY hour, step DESC;

ROLLBACK;
