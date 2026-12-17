-- Read-only. Task starts per day and the busiest second of each day, over the last :days days.
--   psql "$AIRFLOW_REPLICA_DSN" -X -q -v ON_ERROR_STOP=1 -v days=7 --csv -f load.sql > load.csv
BEGIN READ ONLY;
SET LOCAL statement_timeout = '5min';
\ir attempts.psql

WITH per_second AS (
    SELECT date_trunc('second', start_date) AS second, count(*) AS starts FROM :attempts AS a
     WHERE start_date >= now() - make_interval(days => :days)
     GROUP BY 1
)
SELECT date_trunc('day', second) AS day, sum(starts) AS starts, max(starts) AS peak_per_second
  FROM per_second GROUP BY 1 ORDER BY 1;

ROLLBACK;
