#!/usr/bin/env bash
# Repeats the whole measurement of Airflow's side. One command, from anywhere in the repository:
#   scripts/bench/run_airflow.sh               every configuration: default, tuned, workers4 (bursts only)
#   scripts/bench/run_airflow.sh default       or some of them
# Needs the image apache/airflow:3.4.1. Writes docs/evidence/raw/airflow-speed-airflow.txt.
# To repeat some aspects and add them to that file without losing what is in it:
#   BENCH_APPEND=1 BENCH_ASPECTS="B probe F D" scripts/bench/run_airflow.sh default
set -euo pipefail
SIDE=airflow
PROJECT=airflow-bench
SERVICES="postgres api-server scheduler dag-processor"
# shellcheck source=scripts/bench/lib.sh
source "$(dirname "$0")/lib.sh"

TUNED=""
dc() {
  # shellcheck disable=SC2086 # empty, or two words
  docker compose -p "$PROJECT" -f compose-airflow.yaml $TUNED "$@"
}

KEYS="core.executor core.parallelism core.max_active_tasks_per_dag core.max_active_runs_per_dag
core.load_examples core.dags_are_paused_at_creation core.mp_start_method core.execute_tasks_new_python_interpreter
scheduler.scheduler_heartbeat_sec scheduler.job_heartbeat_sec scheduler.scheduler_idle_sleep_time
scheduler.max_tis_per_query scheduler.max_dagruns_to_create_per_loop scheduler.max_dagruns_per_loop_to_schedule
scheduler.create_cron_data_intervals dag_processor.refresh_interval dag_processor.min_file_process_interval
dag_processor.bundle_refresh_check_interval dag_processor.parsing_processes"

effective_config() {
  section "Airflow $1: effective configuration (\`airflow config get-value\` in the scheduler's container)"
  in_service scheduler sh -c "python --version; airflow version 2>/dev/null | tail -1
    python -c 'import multiprocessing as m; print(\"multiprocessing start method:\", m.get_start_method())'
    for key in $(echo $KEYS); do
      value=\$(airflow config get-value \${key%%.*} \${key#*.} 2>/dev/null | grep -v '\\[warning' | tail -1)
      echo \"\$key = \${value:-(not set)}\"
    done"
  # The one setting that only the api-server's container is given.
  echo "api.workers (in the api-server's container) =" \
    "$(in_service api-server airflow config get-value api workers 2>/dev/null | tail -1)"
}

system_record() {
  section "Airflow $1: the system's own record (its database)"
  # A run is closed a moment after its last task; give the last ones that long.
  local waited=0
  while [ "$(sql airflow "select count(*) from dag_run where state in ('queued', 'running')")" != 0 ] &&
    [ "$waited" -lt 60 ]; do
    sleep 2
    waited=$((waited + 2))
  done
  sql airflow "select 'runs: dag=' || dag_id || ' state=' || state || ' count=' || count(*)
    from dag_run group by dag_id, state order by 1"
  sql airflow "select 'task instances: dag=' || dag_id || ' count=' || count(*) || ' highest_try_number=' || max(try_number)
      || ' not_success=' || count(*) filter (where state is distinct from 'success')
    from task_instance group by dag_id order by 1"
  local rep from
  for rep in 1 2 3; do
    for from in queued_dttm start_date; do
      echo "burst $rep, from $from to end_date: $(most_at_once airflow "select $from s, end_date e
        from task_instance where dag_id = 'burst' and run_id like 'b-$1-$rep-%'")"
    done
  done
}

aspect_A() {
  section "Airflow $1: A, the gap between dependent tasks"
  around A
  drive a "$1"
}

aspect_B() {
  section "Airflow $1: B and C, bursts"
  bursts "$1"
}

aspect_probe() {
  section "Airflow $1: tasks that stay 2 s, to see how many run at once"
  drive probe "$1"
}

aspect_F() {
  section "Airflow $1: F, idle footprint"
  footprint
}

# Asked of the default configuration; the tuned one is an extra, as it looks for new files more often.
aspect_E() {
  section "Airflow $1: E, changed flow to runnable (refresh_interval $2 s)"
  around "E changed flow to runnable"
  drive e "fresh_$1_" "$2"
}

aspect_D() {
  section "Airflow $1: D, scheduled start"
  around D
  drive d
}

run_config() {
  local config=$1 spread=300 aspects="A B probe F E D" aspect
  local files="compose-airflow-tuned.yaml"
  case $config in
  default) files="" ;;
  tuned) spread=5 ;;
  workers4) files="$files compose-airflow-workers4.yaml" spread=5 aspects="B" ;;
  *)
    echo "no configuration called $config" >&2
    exit 1
    ;;
  esac
  TUNED=""
  for aspect in $files; do TUNED="$TUNED -f $aspect"; done
  aspects=${BENCH_ASPECTS:-$aspects}
  section "Airflow, configuration: $config (aspects: $aspects)"
  quiet dc down -v --remove-orphans
  quiet dc up -d --wait --wait-timeout 600
  drive ready
  echo "containers: api-server, scheduler (LocalExecutor's tasks run in it), dag-processor, postgres; no triggerer"
  # shellcheck disable=SC2086 # one file per word
  [ -z "$files" ] || grep -hE '^ +AIRFLOW__' $files | sed 's/^ */set: /'
  effective_config "$config"
  sleep 30
  for aspect in $aspects; do "aspect_$aspect" "$config" "$spread"; done
  system_record "$config"
  dc logs --no-color >"$WORK/$SIDE-services-$config.log" 2>&1
}

main() {
  local config
  host_facts
  image_facts apache/airflow:3.4.1
  image_facts postgres:17-alpine
  image_facts python:3.12-slim
  for config in "${@:-default tuned workers4}"; do
    for one in $config; do run_config "$one"; done
  done
  section "finished $(date -u +%Y-%m-%dT%H:%M:%SZ)"
}

main "$@" 2>&1 | tee ${BENCH_APPEND:+-a} "$OUT"
