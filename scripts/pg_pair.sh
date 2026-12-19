#!/bin/sh
# A Postgres primary and one streaming standby in Docker, for the failover campaign of the server tests.
#
#   scripts/pg_pair.sh up sync|async      fresh pair: a is the primary, b its standby (synchronous or not)
#   scripts/pg_pair.sh kill NODE          docker kill: no shutdown, no checkpoint; returns once it has stopped
#   scripts/pg_pair.sh cut|join NODE      takes NODE off the pair's network, or puts it back
#   scripts/pg_pair.sh promote NODE       the standby becomes a primary that waits for no standby
#   scripts/pg_pair.sh rebuild NODE FROM  NODE is made anew, by pg_basebackup, as a streaming standby of FROM
#   scripts/pg_pair.sh sync PRIMARY NODE  NODE becomes the synchronous standby of PRIMARY, and is seen to be one
#   scripts/pg_pair.sh check PRIMARY NODE sync|async   fails unless NODE streams to PRIMARY in that mode
#   scripts/pg_pair.sh status PRIMARY     the replication view and settings of PRIMARY
#   scripts/pg_pair.sh waits NODE         counts the lines of NODE's log that say a commit's wait for its synchronous
#                                         standby was cut short: such a commit is visible before the standby has it
#   scripts/pg_pair.sh down               removes everything named ostro-gate-*
#
# Nodes are `a` (127.0.0.1:55441) and `b` (127.0.0.1:55442). Only the local image postgres:17-alpine is used.
# OSTRO_GATE_LOGS, if set, is a directory: a container's log is saved there before it is removed.
set -eu

IMAGE=postgres:17-alpine
NETWORK=ostro-gate-net
PGDATA=/var/lib/postgresql/data/pgdata
# Small, for a VM with about 4 GB shared by two nodes. synchronous_standby_names is never set here: a setting on the
# command line could not be changed by ALTER SYSTEM later.
SETTINGS="-c wal_level=replica -c max_wal_senders=5 -c wal_keep_size=256MB -c hot_standby=on
  -c synchronous_commit=on -c shared_buffers=64MB -c max_connections=100 -c wal_sender_timeout=5s
  -c wal_receiver_status_interval=1s -c fsync=on -c full_page_writes=on"

container() { echo "ostro-gate-pg-$1"; }
volume() { echo "ostro-gate-pg-$1-data"; }
port() {
	case $1 in
	a) echo 55441 ;;
	b) echo 55442 ;;
	*) echo "no node $1" >&2 && exit 2 ;;
	esac
}
psql_on() {
	on=$(container "$1") && shift && docker exec "$on" psql -X -q -v ON_ERROR_STOP=1 -U postgres -AtF ' ' "$@"
}

save_logs() {
	if [ -n "${OSTRO_GATE_LOGS:-}" ] && docker inspect "$(container "$1")" >/dev/null 2>&1; then
		mkdir -p "$OSTRO_GATE_LOGS"
		docker logs "$(container "$1")" >>"$OSTRO_GATE_LOGS/$(container "$1").log" 2>&1 || true
	fi
}

# Up and answering on TCP: the image's first start also runs a temporary server on the socket only.
wait_ready() {
	for _ in $(seq 1 300); do
		if docker exec "$(container "$1")" pg_isready -q -h 127.0.0.1 -U postgres 2>/dev/null; then return 0; fi
		sleep 0.1
	done
	echo "$(container "$1") does not start" >&2
	docker logs --tail 30 "$(container "$1")" >&2
	exit 1
}

remove_node() {
	save_logs "$1"
	docker rm -f "$(container "$1")" >/dev/null 2>&1 || true
	docker volume rm -f "$(volume "$1")" >/dev/null 2>&1 || true
}

down() {
	for node in a b; do remove_node "$node"; done
	docker network rm "$NETWORK" >/dev/null 2>&1 || true
}

replication() { # PRIMARY NODE: "state sync_state" of NODE's walsender, if any
	psql_on "$1" -c "select state, sync_state from pg_stat_replication where application_name = '$2'"
}

check() { # PRIMARY NODE MODE
	row=$(replication "$1" "$2")
	case "$3:$row" in
	"sync:streaming sync" | "sync:streaming quorum" | "async:streaming async") echo "$2 -> $1: $row" ;;
	*)
		echo "$2 is not a $3 standby of $1: '$row'" >&2
		return 1
		;;
	esac
}

rebuild() { # NODE FROM
	remove_node "$1"
	docker volume create "$(volume "$1")" >/dev/null
	conninfo="host=$(container "$2") user=postgres password=postgres application_name=$1"
	# The copy carries the source's postgresql.auto.conf; a standby that inherited synchronous_standby_names would,
	# once promoted, wait for a standby that does not exist.
	# shellcheck disable=SC2086
	docker run -d --name "$(container "$1")" --network "$NETWORK" -p "127.0.0.1:$(port "$1"):5432" \
		-v "$(volume "$1"):/var/lib/postgresql/data" --user postgres -e PGPASSWORD=postgres --entrypoint sh "$IMAGE" -c "
			pg_basebackup -h $(container "$2") -U postgres -D $PGDATA -X stream -R -c fast &&
			sed -i '/synchronous_standby_names/d' $PGDATA/postgresql.auto.conf &&
			echo \"primary_conninfo = '$conninfo'\" >> $PGDATA/postgresql.auto.conf &&
			exec postgres -D $PGDATA $(echo $SETTINGS)" >/dev/null
	wait_ready "$1"
	for _ in $(seq 1 300); do
		if [ "$(psql_on "$1" -c 'select pg_is_in_recovery()')" = t ] &&
			[ "$(replication "$2" "$1" | cut -d' ' -f1)" = streaming ]; then
			echo "$1 streams from $2"
			return 0
		fi
		sleep 0.1
	done
	echo "$1 does not stream from $2" >&2
	exit 1
}

case ${1:-} in
up)
	mode=${2:?sync or async}
	down
	docker network create "$NETWORK" >/dev/null
	docker volume create "$(volume a)" >/dev/null
	# shellcheck disable=SC2086
	docker run -d --name "$(container a)" --network "$NETWORK" -p "127.0.0.1:$(port a):5432" \
		-v "$(volume a):/var/lib/postgresql/data" -e POSTGRES_PASSWORD=postgres -e PGDATA="$PGDATA" \
		"$IMAGE" $SETTINGS >/dev/null
	wait_ready a
	# The image allows plain connections from anywhere, but replication only locally.
	docker exec "$(container a)" sh -c "echo 'host replication all all scram-sha-256' >> $PGDATA/pg_hba.conf"
	psql_on a -c "select pg_reload_conf()" >/dev/null
	rebuild b a
	if [ "$mode" = sync ]; then "$0" sync a b; else check a b async; fi
	;;
kill)
	docker kill "$(container "${2:?node}")" >/dev/null
	docker wait "$(container "$2")" >/dev/null
	[ "$(docker inspect -f '{{.State.Running}}' "$(container "$2")")" = false ]
	;;
cut)
	docker network disconnect "$NETWORK" "$(container "${2:?node}")"
	;;
join)
	docker network connect "$NETWORK" "$(container "${2:?node}")"
	;;
promote)
	node=${2:?node}
	[ "$(psql_on "$node" -c 'select pg_promote(true, 60)')" = t ]
	[ "$(psql_on "$node" -c 'select pg_is_in_recovery()')" = f ]
	[ -z "$(psql_on "$node" -c 'show synchronous_standby_names')" ]
	# Writes are accepted, and do not wait for a standby.
	psql_on "$node" -c "create table if not exists ostro_gate_probe (at timestamptz);
		insert into ostro_gate_probe values (clock_timestamp())"
	echo "$node is a primary and accepts writes"
	;;
rebuild)
	rebuild "${2:?node}" "${3:?from}"
	;;
sync)
	primary=${2:?primary} node=${3:?node}
	psql_on "$primary" -c "alter system set synchronous_standby_names = '$node'" -c "select pg_reload_conf()" >/dev/null
	for _ in $(seq 1 300); do
		if check "$primary" "$node" sync 2>/dev/null; then exit 0; fi
		sleep 0.1
	done
	check "$primary" "$node" sync
	;;
check)
	check "${2:?primary}" "${3:?node}" "${4:?sync or async}"
	;;
status)
	node=${2:?node}
	psql_on "$node" -c "select version()"
	psql_on "$node" -c "select name, current_setting(name) from pg_settings where name in ('synchronous_commit',
		'synchronous_standby_names', 'wal_level', 'max_wal_senders', 'wal_keep_size', 'hot_standby', 'fsync',
		'full_page_writes', 'shared_buffers', 'max_connections', 'wal_sender_timeout',
		'wal_receiver_status_interval', 'wal_sync_method') order by name"
	psql_on "$node" -c "select application_name, state, sync_state, sent_lsn, flush_lsn, replay_lsn
		from pg_stat_replication"
	;;
waits)
	pattern='wait for synchronous replication'
	count=$(docker logs "$(container "${2:?node}")" 2>&1 | grep -c "$pattern" || true)
	echo "$count lines of the log of $(container "$2") match '$pattern'"
	;;
down)
	down
	;;
*)
	sed -n '2,17p' "$0"
	exit 2
	;;
esac
