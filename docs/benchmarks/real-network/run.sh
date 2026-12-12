#!/usr/bin/env bash
# The real-network runs of docs/benchmarks.md ("Real network"), as run on the
# client machine. It reaches the database and broker machines as root over ssh
# on the private network.
#
# usage: run.sh <series>...
#   env          machine records, PostgreSQL settings, round trips, pg_test_fsync
#   pgbench      the enqueue statement under pgbench, on db and from broker
#   e1-1broker   E1 with one broker, three runs (and the wide range if needed)
#   e1-3brokers  E1 with three brokers, three runs (and the wide range if needed)
#   e3-fifo      E3 under FIFO, three runs
#   e3-drr       E3 under DRR, three runs
#
# Environment: DB_HOST and BROKER_HOST, the private addresses of the other two
# machines; BIN, the directory of jobqueue-bench, jobqueue-server and
# jobqueuectl on client and broker (default /root/bin); OUT, where the results
# go (default /root/out). Every run appends to $OUT/run-log.txt, and $OUT/progress
# has one line per step.
set -euo pipefail

: "${DB_HOST:?set DB_HOST to the private address of the database machine}"
: "${BROKER_HOST:?set BROKER_HOST to the private address of the broker machine}"
BIN="${BIN:-/root/bin}"
OUT="${OUT:-/root/out}"
DB=jobqueue_bench
DBURL="postgres://postgres@$DB_HOST:5432/$DB?sslmode=disable"
RUNS=3
QUIET_LOAD=1.00 # of 4 vCPUs, on every machine
QUIET_WAIT=300  # seconds, at most
E1=(throughput --find-max --lo 500 --hi 8000 --steps 5 --duration 30s --payload-bytes 64 --concurrency 64)
E1_WIDE=(throughput --find-max --lo 500 --hi 16000 --steps 6 --duration 30s --payload-bytes 64 --concurrency 64)
mkdir -p "$OUT"

ssh_opts=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new)
# The commands are built here, with this machine's variables, on purpose.
# shellcheck disable=SC2029
on_db() { ssh "${ssh_opts[@]}" "root@$DB_HOST" "$@"; }
# shellcheck disable=SC2029
on_broker() { ssh "${ssh_opts[@]}" "root@$BROKER_HOST" "$@"; }
log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" | tee -a "$OUT/progress" >&2; }

loadavg() { cut -d' ' -f1 /proc/loadavg; }
# remote_load <on_broker|on_db> prints the 1-minute load average of that
# machine. The field is cut on this side: ssh joins its arguments into one
# string, so the quotes of a remote cut -d' ' would be lost.
remote_load() { "$1" cat /proc/loadavg | cut -d' ' -f1; }
loads() {
  printf 'client %s, broker %s, db %s' "$(loadavg)" "$(remote_load on_broker)" "$(remote_load on_db)"
}

# wait_quiet waits until the 1-minute load average of every machine is at most
# QUIET_LOAD, for at most QUIET_WAIT seconds, and prints what it waited. A load
# it cannot read counts as not quiet, since an empty one would pass the
# comparison; if one is still unreadable at the end, it stops the runs.
wait_quiet() {
  local waited=0 c b d num='^[0-9]+[.][0-9]+$' read_all
  while :; do
    c=$(loadavg)
    b=$(remote_load on_broker)
    d=$(remote_load on_db)
    read_all=0
    [[ $c =~ $num && $b =~ $num && $d =~ $num ]] && read_all=1
    if [ "$read_all" -eq 1 ] &&
      awk -v c="$c" -v b="$b" -v d="$d" -v q="$QUIET_LOAD" 'BEGIN { exit !(c <= q && b <= q && d <= q) }'; then
      echo "$waited s"
      return
    fi
    if [ "$waited" -ge "$QUIET_WAIT" ]; then
      if [ "$read_all" -eq 0 ]; then
        log "could not read every 1-minute load: client '$c', broker '$b', db '$d'"
        exit 1
      fi
      echo "$waited s, and gave up: client $c, broker $b, db $d"
      return
    fi
    sleep 5
    waited=$((waited + 5))
  done
}

# snap prints the first line of /proc/stat of every machine, after its name.
snap() {
  printf 'client %s\nbroker %s\ndb %s\n' "$(head -1 /proc/stat)" "$(on_broker head -1 /proc/stat)" "$(on_db head -1 /proc/stat)"
}

# usage_between prints, for every machine, the share of CPU time between two
# snaps that was busy (not idle or iowait) and that was stolen.
usage_between() {
  awk 'NR == FNR { for (i = 3; i <= 10; i++) a[$1, i] = $i; next }
       { t = 0; for (i = 3; i <= 10; i++) { d[i] = $i - a[$1, i]; t += d[i] }
         printf "%s busy %.1f%% steal %.2f%%; ", $1, 100 * (t - d[6] - d[7]) / t, 100 * d[10] / t }' "$1" "$2"
}

# fresh_db drops and creates the database of the runs and migrates it.
fresh_db() {
  on_db "sudo -u postgres dropdb --if-exists $DB && sudo -u postgres createdb $DB"
  on_broker "$BIN/jobqueuectl migrate --database-url '$DBURL'" >/dev/null
}

# start_brokers starts n brokers with the scheduler on the broker machine, on
# gRPC ports 7070, 7072, ..., waits until each is ready, and sets ADDRS.
start_brokers() {
  local n=$1 scheduler=$2 i addrs=()
  for ((i = 0; i < n; i++)); do
    on_broker "nohup $BIN/jobqueue-server --insecure --grpc-addr $BROKER_HOST:$((7070 + 2 * i)) \
      --http-addr 127.0.0.1:$((7071 + 2 * i)) --database-url '$DBURL' --scheduler $scheduler --log-level error \
      >>/root/broker-$i.log 2>&1 </dev/null & echo \$! >/root/broker-$i.pid"
    addrs+=("$BROKER_HOST:$((7070 + 2 * i))")
  done
  for ((i = 0; i < n; i++)); do
    on_broker "for t in \$(seq 200); do curl -fsS -o /dev/null http://127.0.0.1:$((7071 + 2 * i))/readyz && exit 0; sleep 0.1; done; exit 1" ||
      { log "broker $i was not ready within 20 s"; exit 1; }
  done
  ADDRS=$(IFS=,; echo "${addrs[*]}")
}

# stop_brokers stops every broker gracefully and waits for it to end. The
# script runs on the broker machine, so its variables are that shell's.
stop_brokers() {
  # shellcheck disable=SC2016
  on_broker 'for f in /root/broker-*.pid; do [ -e "$f" ] && kill -TERM "$(cat "$f")" || true; done
             for f in /root/broker-*.pid; do [ -e "$f" ] || continue
               while kill -0 "$(cat "$f")" 2>/dev/null; do sleep 0.2; done; rm -f "$f"; done'
}

# run_one <name> <k> <brokers> <scheduler> <jobqueue-bench arguments>...
run_one() {
  local name=$1 k=$2 n=$3 scheduler=$4
  shift 4
  local file="$name-run$k.json" waited before after started t0 took status=0 ps_out
  log "$name run $k: waiting for quiet machines"
  waited=$(wait_quiet)
  before=$(loads)
  fresh_db
  start_brokers "$n" "$scheduler"
  ps_out=$(on_broker "ps -o args= -C jobqueue-server")
  snap >"$OUT/.stat-before"
  started=$(date -u +%FT%TZ)
  t0=$(date +%s)
  log "$name run $k: started"
  JOBQUEUE_DATABASE_URL="$DBURL" "$BIN/jobqueue-bench" "$@" --broker-addrs "$ADDRS" --out "$OUT/$file" \
    >/dev/null 2>>"$OUT/$name-run$k.stderr" || status=$?
  took=$(($(date +%s) - t0))
  snap >"$OUT/.stat-after"
  after=$(loads)
  stop_brokers
  {
    printf '%s run %d\n' "$name" "$k"
    printf '  started %s; waited %s for every 1-minute load to be %s or lower; loads before: %s\n' "$started" "$waited" "$QUIET_LOAD" "$before"
    printf '  database: %s, created and migrated for this run\n' "$DB"
    while IFS= read -r line; do printf '  broker: %s\n' "$line"; done <<<"$ps_out"
    printf '  command: jobqueue-bench %s --broker-addrs %s --out %s\n' "$*" "$ADDRS" "$file"
    printf '  exit status %d; took %d s; loads after: %s\n' "$status" "$took" "$after"
    printf '  CPU over the run: %s\n\n' "$(usage_between "$OUT/.stat-before" "$OUT/.stat-after")"
  } >>"$OUT/run-log.txt"
  log "$name run $k: exit status $status, ${took} s"
}

# e1 runs a configuration of E1 three times, and three times more on the wide
# range if any run found no rate that failed.
e1() {
  local name=$1 n=$2 k
  for ((k = 1; k <= RUNS; k++)); do run_one "$name" "$k" "$n" drr "${E1[@]}"; done
  if grep -h '"max_is_lower_bound":1' "$OUT/$name"-run*.json >/dev/null 2>&1; then
    log "$name: a maximum was only a lower bound; running the wide range"
    for ((k = 1; k <= RUNS; k++)); do run_one "$name-wide" "$k" "$n" drr "${E1_WIDE[@]}"; done
  fi
}

e3() {
  local scheduler=$1 k
  for ((k = 1; k <= RUNS; k++)); do run_one "e3-$scheduler" "$k" 1 "$scheduler" noisy --scheduler "$scheduler"; done
}

env_record() {
  local cmd='uname -a; echo; lscpu; echo; grep -E "MemTotal|MemAvailable" /proc/meminfo; echo; lsblk -d -o NAME,SIZE,ROTA,MODEL; echo; head -2 /etc/os-release'
  bash -c "$cmd" >"$OUT/machine-client.txt"
  on_broker "$cmd" >"$OUT/machine-broker.txt"
  on_db "$cmd" >"$OUT/machine-db.txt"
  {
    echo "# Machine and server state of the real-network runs ($(date -u +%F))"
    echo "# pg_config --version (db)"
    on_db /usr/lib/postgresql/17/bin/pg_config --version
    echo "# SELECT name, setting FROM pg_settings WHERE source <> 'default' ORDER BY name"
    on_db "sudo -u postgres psql -At -F'|' -c \"SELECT name, setting FROM pg_settings WHERE source <> 'default' ORDER BY name\""
    echo "# Settings that decide durability and memory, whether default or not (current_setting)"
    on_db "sudo -u postgres psql -At -F'|' -c \"SELECT name, current_setting(name) FROM unnest(ARRAY['synchronous_commit','fsync','full_page_writes','wal_sync_method','wal_level','shared_buffers','effective_cache_size','work_mem','max_wal_size','checkpoint_timeout','max_connections','autovacuum','autovacuum_naptime']) AS name\""
  } >"$OUT/postgresql-settings.txt"
  {
    echo "# ping -c 100 -i 0.2 -q, over the private network"
    echo "## client to broker"; ping -c 100 -i 0.2 -q "$BROKER_HOST" | tail -2
    echo "## client to db"; ping -c 100 -i 0.2 -q "$DB_HOST" | tail -2
    echo "## broker to db"; on_broker "ping -c 100 -i 0.2 -q $DB_HOST" | tail -2
  } >"$OUT/round-trips.txt"
  on_db "sudo -u postgres /usr/lib/postgresql/17/bin/pg_test_fsync -s 2 -f /var/lib/postgresql/pg_test_fsync.tmp" >"$OUT/pg-test-fsync.txt"
  log "env recorded"
}

pgbench_series() {
  local bench_db=jobqueue_pgbench c j
  on_db "sudo -u postgres dropdb --if-exists $bench_db && sudo -u postgres createdb $bench_db"
  on_broker "$BIN/jobqueuectl migrate --database-url 'postgres://postgres@$DB_HOST:5432/$bench_db?sslmode=disable'" >/dev/null
  scp "${ssh_opts[@]}" -q "$BIN/enq-notify.sql" "root@$DB_HOST:/tmp/enq-notify.sql"
  scp "${ssh_opts[@]}" -q "$BIN/enq-notify.sql" "root@$BROKER_HOST:/tmp/enq-notify.sql"
  {
    echo "# pgbench -n -c <clients> -j <min(clients, 4)> -T 10 -f profile/enq-notify.sql, on a migrated database"
    for c in 1 4 16; do
      j=$((c < 4 ? c : 4))
      echo "## $c clients, on db (local socket)"
      on_db "sudo -u postgres /usr/lib/postgresql/17/bin/pgbench -n -c $c -j $j -T 10 -f /tmp/enq-notify.sql $bench_db" | grep -E '^(tps|latency average)'
      echo "## $c clients, from broker over the network"
      on_broker "/usr/lib/postgresql/17/bin/pgbench -h $DB_HOST -U postgres -n -c $c -j $j -T 10 -f /tmp/enq-notify.sql $bench_db" | grep -E '^(tps|latency average)'
    done
  } >"$OUT/pgbench-enqueue.txt"
  on_db "sudo -u postgres dropdb $bench_db"
  log "pgbench done"
}

[ "$#" -gt 0 ] || { sed -n '2,20p' "$0" >&2; exit 2; }
for series in "$@"; do
  case "$series" in
  env) env_record ;;
  pgbench) pgbench_series ;;
  e1-1broker) e1 e1-1broker 1 ;;
  e1-3brokers) e1 e1-3brokers 3 ;;
  e3-fifo) e3 fifo ;;
  e3-drr) e3 drr ;;
  *) echo "run.sh: unknown series $series" >&2; exit 2 ;;
  esac
done
log "all done: $*"
