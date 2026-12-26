# shellcheck shell=bash
# What run_ostro.sh and run_airflow.sh share. The caller sets SIDE, PROJECT, SERVICES and a function `dc`.

cd "$(dirname "${BASH_SOURCE[0]}")" || exit 1
ROOT=$(git rev-parse --show-toplevel)
OUT="$ROOT/docs/evidence/raw/airflow-speed-$SIDE.txt"
WORK="$ROOT/target/bench"
LOG="$WORK/$SIDE.log"
mkdir -p "$WORK"
: >"$LOG"
# A Mac that sleeps in the middle stretches the waits and disturbs the samples. Ends with this script.
if command -v caffeinate >/dev/null; then caffeinate -i -w $$ & fi

quiet() { "$@" >>"$LOG" 2>&1; }
section() { printf '\n=== %s ===\n' "$*"; }
in_service() { docker exec "$PROJECT-$1-1" "${@:2}"; }
drive() { in_service driver python "/bench/drive_$SIDE.py" "$@"; }
pipe() { docker exec -i "$PROJECT-driver-1" python "/bench/drive_$SIDE.py" "$@"; }
sql() { in_service postgres psql -U postgres -d "$1" -Atc "$2"; }

cleanup() {
  local status=$?
  docker compose -p "$PROJECT" logs --no-color >"$WORK/$SIDE-services-at-exit.log" 2>&1 || true
  docker compose -p "$PROJECT" down -v --remove-orphans >>"$LOG" 2>&1 || true
  exit "$status"
}
trap cleanup EXIT

image_facts() {
  docker image inspect "$1" \
    --format "image $1: id={{.Id}} created={{.Created}} size_bytes={{.Size}} arch={{.Architecture}}"
}

host_facts() {
  section "host"
  echo "date (UTC): $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "repository at $(git rev-parse --short HEAD), committed $(git log -1 --format=%cI)"
  echo "chip: $(sysctl -n machdep.cpu.brand_string)"
  echo "cores: $(sysctl -n hw.ncpu) ($(sysctl -n hw.perflevel0.physicalcpu) performance," \
    "$(sysctl -n hw.perflevel1.physicalcpu) efficiency)"
  echo "memory: $(($(sysctl -n hw.memsize) / 1073741824)) GiB, macOS $(sw_vers -productVersion)"
  docker info --format 'Docker {{.ServerVersion}} virtual machine: CPUs={{.NCPU}} memory_bytes={{.MemTotal}} kernel={{.KernelVersion}} arch={{.Architecture}}'
}

# Of the whole virtual machine: memory left, pages swapped so far, and time stalled on memory so far.
vm_memory() {
  in_service driver sh -c 'echo VM: $(grep -E "^(MemAvailable|SwapFree):" /proc/meminfo) \
    $(grep -E "^pswp(in|out) " /proc/vmstat) memory_pressure: $(grep ^some /proc/pressure/memory)'
}

# Said before each aspect: what else ran on the machine.
around() {
  echo "-- before $1: $(date -u +%H:%M:%SZ), host $(uptime | sed 's/.*load average[s]*: /load averages /')"
  docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' | pipe noise "$PROJECT-"
  vm_memory
}

cpu_now() {
  local service
  for service in $SERVICES driver; do
    echo "$service $(in_service "$service" cat /sys/fs/cgroup/cpu.stat | awk '$1 == "usage_usec" {print $2}')"
  done
}

containers_after_burst() {
  local service
  for service in $SERVICES; do
    echo "after the burst, $service:" \
      "$(docker inspect --format 'status={{.State.Status}} OOMKilled={{.State.OOMKilled}} restarts={{.RestartCount}}' "$PROJECT-$service-1")" \
      "oom_kill=$(in_service "$service" cat /sys/fs/cgroup/memory.events | awk '$1 == "oom_kill" {print $2}')" \
      "memory_peak_bytes=$(in_service "$service" cat /sys/fs/cgroup/memory.peak)"
  done
}

# B and C: three bursts of 1,000 tasks, with the CPU time of every container around each.
bursts() {
  local config=$1 rep before after start cpu="$WORK/$SIDE-cpu-$1.txt"
  : >"$cpu"
  for rep in 1 2 3; do
    around "B burst $rep"
    before=$(cpu_now)
    start=$(date +%s)
    drive b "$config" "$rep"
    sleep 5 # so that the runs' ends are written before the CPU time is read
    after=$(cpu_now)
    echo "CPU window of this burst: $(($(date +%s) - start)) s, with 5 s after its last task"
    join <(echo "$before" | sort) <(echo "$after" | sort) | sed "s/^/$config-$rep /" |
      tee -a "$cpu" | sed 's/^/cpu (repetition service usec_before usec_after): /'
    vm_memory
    containers_after_burst
    drive b-verify "$config" "$rep"
    sleep 10
  done
  drive b-summary "$config"
  pipe cpu <"$cpu"
}

# F: five samples, 10 s apart, after 3 minutes without a run.
footprint() {
  local sample
  around "F idle footprint"
  echo "waiting 180 s with no runs"
  sleep 180
  for sample in 1 2 3 4 5; do
    # shellcheck disable=SC2046 # one id per word
    docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' \
      $(docker ps -q --filter "label=com.docker.compose.project=$PROJECT") | sed "s/^/$sample /"
    sleep 10
  done | pipe footprint "$PROJECT-"
}

# The most tasks of a burst that held a slot at once, by the system's own record of their attempts.
# Arguments: database, then a query that gives the columns s (from) and e (to).
most_at_once() {
  sql "$1" "with i as ($2), steps as (select s t, 1 d from i union all select e, -1 from i)
    select 'attempts=' || count(*) / 2 || ' most_at_once=' || max(c)
    from (select sum(d) over (order by t, d) c from steps) x"
}
