#!/usr/bin/env bash
# Repeats the whole measurement of Ostro's side. One command, from anywhere in the repository:
#   scripts/bench/run_ostro.sh                 both configurations
#   scripts/bench/run_ostro.sh default         or one of them: default, tuned
# Needs the image `ostro-play:local` (`docker compose build`). Writes docs/evidence/raw/airflow-speed-ostro.txt.
set -euo pipefail
SIDE=ostro
PROJECT=ostro-bench
SERVICES="postgres server-1 server-2 server-3 agent-1 agent-2"
# shellcheck source=scripts/bench/lib.sh
source "$(dirname "$0")/lib.sh"

dc() { docker compose -p "$PROJECT" -f compose-ostro.yaml "$@"; }

system_record() {
  section "Ostro $1: the system's own record (its history database)"
  sql history "select 'runs: flow=' || flow || ' state=' || state || ' count=' || count(*)
    from history.run group by flow, state order by 1"
  sql history "select 'attempts: flow=' || r.flow || ' count=' || count(*) || ' highest_attempt_number=' || max(a.number)
      || ' not_succeeded=' || count(*) filter (where a.outcome is distinct from 'succeeded')
    from history.run r join history.attempt a using (shard, run) group by r.flow order by 1"
  local rep from
  for rep in 1 2 3; do
    for from in assigned_at_ms started_at_ms; do
      echo "burst $rep, from $from to ended_at_ms: $(most_at_once history "select a.$from s, a.ended_at_ms e
        from history.run r join history.attempt a using (shard, run)
        where r.flow = 'burst' and r.key like 'b-$1-$rep-%'")"
    done
  done
}

new_flows() {
  local rep first second
  around "E changed flow to runnable"
  first=$(drive now)
  second=$(drive now)
  echo "two driver commands in a row were $(echo "$second - $first" | bc) s apart: the host's cost of one step"
  for rep in 1 2 3; do
    drive e-publish "fresh_$rep"
    first=$(drive now)
    quiet dc restart agent-1 agent-2
    second=$(drive now)
    echo "fresh_$rep: \`docker compose restart\` of the two agents, one step included: $(echo "$second - $first" | bc) s"
    drive e-trigger "fresh_$rep"
  done
  drive e-summary fresh_
}

run_config() {
  local config=$1 tuned=""
  [ "$config" = default ] || tuned="-e BENCH_TUNED=1"
  section "Ostro, configuration: $config"
  quiet dc down -v --remove-orphans
  quiet dc up -d --wait --wait-timeout 180
  # shellcheck disable=SC2086 # empty, or two words
  docker exec $tuned "$PROJECT-driver-1" python /bench/drive_ostro.py setup
  echo "3 servers (one leads), 2 agents with OSTRO_CAPACITY=16, features failure-cause and attempt-times,"
  echo "history database on, console listening, no object store"
  sleep 10
  section "Ostro $config: A, the gap between dependent tasks"
  around A
  drive a "$config"
  drive latency
  section "Ostro $config: B and C, bursts"
  bursts "$config"
  section "Ostro $config: tasks that stay 2 s, to see how many run at once"
  drive probe "$config"
  section "Ostro $config: F, idle footprint"
  footprint
  # E is asked of the default configuration only, and nothing in the tuned one differs for it.
  if [ "$config" = default ]; then
    section "Ostro $config: E, changed flow to runnable"
    new_flows
  fi
  section "Ostro $config: D, scheduled start"
  around D
  drive d
  system_record "$config"
  dc logs --no-color >"$WORK/$SIDE-services-$config.log" 2>&1
}

main() {
  local config
  host_facts
  image_facts ostro-play:local
  image_facts postgres:17-alpine
  for config in "${@:-default tuned}"; do
    for one in $config; do run_config "$one"; done
  done
  section "finished $(date -u +%Y-%m-%dT%H:%M:%SZ)"
}

main "$@" 2>&1 | tee "$OUT"
