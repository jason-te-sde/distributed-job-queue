#!/usr/bin/env bash
# The runs of docs/benchmarks.md ("Kubernetes again: the KEDA fixes on DOKS,
# with managed PostgreSQL"), as run from a Linux machine in the cluster's
# region. Run it from the root of the repository.
#
# usage: run.sh <step>...
#   env      the versions of the clients, the cluster, its nodes and the
#            database server, and the server's settings
#   keda     install KEDA 2.21.0 into the namespace keda
#   image    build the image of this commit with Docker and import it into the
#            containerd of every node, so that no registry is involved
#   e2e-K    run 1, 2 or 3 of TestE2E in the namespace jobqueue-doks2-K, against
#            an empty database djq_runK, with the samplers below; then delete
#            the namespace and drop the database
#   explain  run docs/benchmarks/scaler-backlog/explain.sql against an empty
#            database of the same server, then drop it
#
# Environment: KUBECONFIG and CONTEXT, the kubeconfig of the cluster and its
# context, which every kubectl and helm command names. PGHOST, PGPORT and
# PGUSER, the database server's private address and its admin user, and
# PGPASSWORD_FILE, a file that holds the user's password; the password reaches
# psql and the suite through the environment, never a command line. OUT is
# where the results go (default docs/benchmarks/doks-managed-pg). Every step
# appends a line to $OUT/progress.txt, and a run of the suite writes
# $OUT/done-K with its exit status when it ends.
set -euo pipefail

: "${KUBECONFIG:?set KUBECONFIG to the kubeconfig of the cluster}"
: "${CONTEXT:?set CONTEXT to the kubectl context of the cluster}"
: "${PGHOST:?set PGHOST to the private host of the database server}"
: "${PGPORT:?set PGPORT}"
: "${PGUSER:?set PGUSER}"
: "${PGPASSWORD_FILE:?set PGPASSWORD_FILE to a file that holds the password}"
PGPASSWORD="$(cat "$PGPASSWORD_FILE")"
export PGPASSWORD PGSSLMODE=require
OUT="${OUT:-docs/benchmarks/doks-managed-pg}"
COMMIT="$(git rev-parse HEAD)"
IMAGE="jq:${COMMIT:0:12}"
KEDA_VERSION=2.21.0
BROKERS=5
MAX_WORKERS=8
BACKLOG=1000000
# The cap of the scaler's count with these values: 2 x maxReplicaCount x
# targetBacklog (10, the chart's default).
COUNT_CAP=160
WORKER=jobqueue-example-worker
mkdir -p "$OUT"

log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" | tee -a "$OUT/progress.txt" >&2; }
k() { kubectl --context "$CONTEXT" "$@"; }
q() { local db=$1; shift; psql -X -v ON_ERROR_STOP=1 --dbname="$db" "$@"; }
stamp() { while IFS= read -r line; do printf '%s %s\n' "$(date -u +%FT%T.%3NZ)" "$line"; done; }

env_record() {
  {
    echo "# $(date -u +%FT%TZ), commit $COMMIT"
    echo "## runner"; uname -a; nproc; grep -m1 'model name' /proc/cpuinfo; free -m
    echo "## go version"; go version
    echo "## docker version"; docker version --format '{{.Server.Version}}'
    echo "## kubectl version"; k version 2>&1
    echo "## helm version"; helm version --short
    echo "## psql version"; psql --version
    echo "## nodes"; k get nodes --output wide
    echo "## allocatable"
    k get nodes --output 'custom-columns=NAME:.metadata.name,CPU:.status.allocatable.cpu,MEMORY:.status.allocatable.memory,TYPE:.metadata.labels.node\.kubernetes\.io/instance-type'
  } >"$OUT/env.txt"
  q defaultdb --echo-queries -c 'SELECT version()' \
    -c "SELECT name, setting, unit FROM pg_settings WHERE name IN ('max_connections', 'shared_buffers', 'effective_cache_size', 'work_mem', 'maintenance_work_mem', 'synchronous_commit', 'fsync', 'full_page_writes', 'wal_sync_method', 'wal_level', 'max_wal_size', 'checkpoint_timeout', 'autovacuum', 'autovacuum_naptime', 'autovacuum_vacuum_cost_delay', 'superuser_reserved_connections', 'reserved_connections') ORDER BY name" \
    >"$OUT/database-settings.txt"
  log "env recorded"
}

keda_install() {
  helm repo add kedacore https://kedacore.github.io/charts >/dev/null 2>&1 || true
  helm repo update kedacore >/dev/null
  helm --kube-context "$CONTEXT" install keda kedacore/keda --version "$KEDA_VERSION" \
    --namespace keda --create-namespace --wait --timeout 10m >/dev/null
  k get pods --namespace keda --output wide >"$OUT/keda-pods.txt"
  log "keda $KEDA_VERSION installed"
}

# image_import builds the image and loads it into every node's containerd with
# the node's own ctr, from a privileged pod per node that enters the node's
# mount namespace. The chart's pods then find it on the node: the tag is not
# latest, so Kubernetes does not try to pull it.
image_import() {
  local tar=/tmp/jq-image.tar ns=jq-image-import
  # kubectl cp and exec go through konnectivity, which a new cluster may not
  # have rolled out yet when its nodes are Ready.
  k --namespace kube-system rollout status deployment/konnectivity-agent --timeout 5m 2>/dev/null ||
    k --namespace kube-system rollout status daemonset/konnectivity-agent --timeout 5m
  docker build --quiet --build-arg VERSION="${COMMIT:0:12}" -t "$IMAGE" . >/dev/null
  docker save "$IMAGE" -o "$tar"
  {
    echo "# $(date -u +%FT%TZ)"
    echo "image $IMAGE, built from $COMMIT"
    echo "image id $(docker image inspect --format '{{.Id}}' "$IMAGE")"
    echo "archive sha256 $(sha256sum "$tar" | cut -d' ' -f1)"
  } >"$OUT/image.txt"
  k create namespace "$ns"
  k apply --namespace "$ns" --filename - <<'YAML'
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: importer
spec:
  selector:
    matchLabels: {app: importer}
  template:
    metadata:
      labels: {app: importer}
    spec:
      hostPID: true
      terminationGracePeriodSeconds: 1
      containers:
        - name: importer
          image: debian:trixie-slim
          command: ["sleep", "infinity"]
          securityContext: {privileged: true}
          volumeMounts:
            - {name: hosttmp, mountPath: /host-tmp}
      volumes:
        - name: hosttmp
          hostPath: {path: /var/tmp, type: Directory}
YAML
  k rollout status --namespace "$ns" daemonset/importer --timeout 5m
  local pod node
  for pod in $(k get pods --namespace "$ns" --output name); do
    node="$(k get --namespace "$ns" "$pod" --output 'jsonpath={.spec.nodeName}')"
    k cp "$tar" "$ns/${pod#pod/}:/host-tmp/jq-image.tar"
    {
      echo "## $node"
      k exec --namespace "$ns" "$pod" -- nsenter --target 1 --mount -- ctr --namespace k8s.io images import /var/tmp/jq-image.tar
      k exec --namespace "$ns" "$pod" -- nsenter --target 1 --mount -- ctr --namespace k8s.io images ls "name==docker.io/library/$IMAGE"
      k exec --namespace "$ns" "$pod" -- rm /host-tmp/jq-image.tar
    } >>"$OUT/image.txt" 2>&1
  done
  k delete namespace "$ns" --wait=true --timeout 5m >/dev/null
  rm -f "$tar"
  log "image $IMAGE imported into every node"
}

# The samplers of a run, from this machine, until the file $stop exists:
# - every change of the worker's replicas, asked for and ready, from a watch of
#   its Deployment, with the time this machine saw it;
# - the events of the namespace, as they come;
# - every 10 s, against the run's database: its sessions by state and wait
#   event, the due jobs counted without a cap, which is the backlog, and the
#   plan and time of the scaler's count at the cap of these runs.
# A watch ends after 60 s and starts again, so that a sampler notices $stop
# within a minute and leaves no kubectl behind. Each start lists the object
# first, so a change made while no watch ran still shows, as the state the next
# watch begins with. Before the namespace and the Deployment exist, a watch
# fails at once and is retried 2 s later.
sample_replicas() {
  local ns=$1 stop=$2 rc
  while [ ! -e "$stop" ]; do
    rc=0
    timeout 60 kubectl --context "$CONTEXT" --namespace "$ns" get deployment "$WORKER" --watch \
      --output 'jsonpath={.metadata.resourceVersion} {.spec.replicas} {.status.readyReplicas}{"\n"}' 2>/dev/null | stamp || rc=$?
    [ "$rc" -eq 124 ] || sleep 2
  done
}
sample_events() {
  local ns=$1 stop=$2 rc
  while [ ! -e "$stop" ]; do
    rc=0
    timeout 60 kubectl --context "$CONTEXT" --namespace "$ns" get events --watch \
      --output 'jsonpath={.lastTimestamp} {.count} {.type} {.reason} {.involvedObject.kind}/{.involvedObject.name}: {.message}{"\n"}' 2>/dev/null | stamp || rc=$?
    [ "$rc" -eq 124 ] || sleep 2
  done
}
sample_database() {
  local db=$1 stop=$2
  while [ ! -e "$stop" ]; do
    echo "# $(date -u +%FT%T.%3NZ)"
    q "$db" --no-align --tuples-only --field-separator ' ' 2>&1 <<SQL || true
SELECT 'sessions', state, coalesce(wait_event_type, '-'), coalesce(wait_event, '-'), count(*)
FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()
GROUP BY 2, 3, 4 ORDER BY 2, 3, 4;
SELECT 'backlog', count(*) FROM jobqueue.jobs
WHERE queue = 'thumbnails' AND state = 'ready' AND run_at <= jobqueue.now();
EXPLAIN (ANALYZE, BUFFERS)
WITH clock AS MATERIALIZED (SELECT jobqueue.now() AS now)
SELECT
    (SELECT count(*) FROM (
        SELECT 1 FROM jobqueue.jobs j
        WHERE j.queue = 'thumbnails' AND j.state = 'ready' AND j.run_at <= (SELECT now FROM clock)
        ORDER BY j.run_at, j.id
        LIMIT $COUNT_CAP) due),
    (SELECT count(*) FROM (
        SELECT 1 FROM jobqueue.jobs j
        WHERE j.queue = 'thumbnails' AND j.state = 'leased'
        ORDER BY j.lease_expires_at, j.id
        LIMIT $COUNT_CAP) leased);
SQL
    sleep 10
  done
}

# e2e_run K runs the suite once, in a namespace of its own, against a database
# of its own, and removes both afterwards, once their files are written.
e2e_run() {
  local k=$1 ns="jobqueue-doks2-$1" db="djq_run$1" status=0 stop="$OUT/.stop-$1" pids=() started
  rm -f "$stop"
  q defaultdb -c "CREATE DATABASE $db" >/dev/null
  started="$(date -u +%FT%TZ)"
  log "e2e run $k: started in $ns against database $db"
  sample_replicas "$ns" "$stop" >"$OUT/replicas-run$k.txt" & pids+=($!)
  sample_events "$ns" "$stop" >"$OUT/events-watch-run$k.txt" & pids+=($!)
  sample_database "$db" "$stop" >"$OUT/database-run$k.txt" & pids+=($!)
  JOBQUEUE_E2E_DATABASE_URL="postgresql://$PGUSER:$PGPASSWORD@$PGHOST:$PGPORT/$db?sslmode=require" \
    JOBQUEUE_E2E_CONTEXT="$CONTEXT" JOBQUEUE_E2E_NAMESPACE="$ns" JOBQUEUE_E2E_IMAGE="$IMAGE" \
    JOBQUEUE_E2E_BROKERS="$BROKERS" JOBQUEUE_E2E_MAX_WORKERS="$MAX_WORKERS" JOBQUEUE_E2E_BACKLOG="$BACKLOG" \
    go test -tags e2e -count=1 -timeout 150m -json -run '^TestE2E$' ./test/e2e/ \
    >"$OUT/e2e-run$k.json" 2>"$OUT/e2e-run$k.stderr" || status=$?
  touch "$stop"
  k --namespace "$ns" get pods --output wide >"$OUT/pods-run$k.txt" 2>&1 || true
  k --namespace "$ns" get events --sort-by .lastTimestamp >"$OUT/events-run$k.txt" 2>&1 || true
  k --namespace "$ns" logs --selector app.kubernetes.io/component=broker --all-containers --prefix --tail=-1 \
    >"$OUT/broker-logs-run$k.txt" 2>&1 || true
  k --namespace keda logs deployment/keda-operator --all-containers --since-time="$started" \
    >"$OUT/keda-operator-run$k.txt" 2>&1 || true
  local pod
  : >"$OUT/broker-metrics-run$k.txt"
  for pod in $(k --namespace "$ns" get pods --selector app.kubernetes.io/component=broker --output name 2>/dev/null); do
    { echo "## ${pod#pod/}"; k get --raw "/api/v1/namespaces/$ns/pods/${pod#pod/}:7071/proxy/metrics" | grep -E '^jobqueue_(store_call_seconds|scaler)' || true; } \
      >>"$OUT/broker-metrics-run$k.txt" 2>&1
  done
  q "$db" --echo-queries -c 'SELECT state, count(*) FROM jobqueue.jobs GROUP BY state ORDER BY state' \
    -c 'SELECT count(*) AS thumbnails FROM thumbnails' >"$OUT/final-counts-run$k.txt" 2>&1 || true
  wait "${pids[@]}" || true
  echo "$status" >"$OUT/done-$k"
  log "e2e run $k: exit status $status"
  k delete namespace "$ns" --wait=true --timeout 10m >/dev/null || true
  q defaultdb -c "DROP DATABASE IF EXISTS $db WITH (FORCE)" >/dev/null || true
  log "e2e run $k: namespace $ns deleted and database $db dropped"
}

explain_run() {
  q defaultdb -c 'CREATE DATABASE djq_explain' >/dev/null
  psql -X -e -v ON_ERROR_STOP=1 --dbname=djq_explain -f docs/benchmarks/scaler-backlog/explain.sql >"$OUT/explain.txt" 2>&1
  q defaultdb -c 'DROP DATABASE djq_explain WITH (FORCE)' >/dev/null
  log "explain.sql done on the managed server"
}

[ "$#" -gt 0 ] || { sed -n '2,27p' "$0" >&2; exit 2; }
for step in "$@"; do
  case "$step" in
  env) env_record ;;
  keda) keda_install ;;
  image) image_import ;;
  e2e-1 | e2e-2 | e2e-3) e2e_run "${step#e2e-}" ;;
  explain) explain_run ;;
  *) echo "run.sh: unknown step $step" >&2; exit 2 ;;
  esac
done
log "all done: $*"
