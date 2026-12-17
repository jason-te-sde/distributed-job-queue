#!/usr/bin/env bash
# The runs of docs/benchmarks.md ("Kubernetes: the chart and KEDA on DOKS"),
# as run from a workstation against the cluster. Run it from the root of the
# repository.
#
# usage: run.sh <step>...
#   env    the client versions, the cluster's version and nodes, and the
#          allocatable resources of each node
#   keda   install KEDA 2.21.0 into the namespace keda
#   e2e-K  run 1, 2 or 3 of TestE2E in the namespace jobqueue-doks-K
#
# Environment: KUBECONFIG, the kubeconfig of the cluster, and CONTEXT, its
# context. The script passes CONTEXT to every kubectl and helm command, and to
# the suite as JOBQUEUE_E2E_CONTEXT. OUT is where the results go (default
# docs/benchmarks/doks). Every step appends a line to $OUT/progress.txt, and
# a run of the suite writes $OUT/done-K with its exit status when it ends.
set -euo pipefail

: "${KUBECONFIG:?set KUBECONFIG to the kubeconfig of the cluster}"
: "${CONTEXT:?set CONTEXT to the kubectl context of the cluster}"
OUT="${OUT:-docs/benchmarks/doks}"
IMAGE=ghcr.io/jason-te-sde/distributed-job-queue:v0.1.1
KEDA_VERSION=2.21.0
BROKERS=5
MAX_WORKERS=8
BACKLOG=1000000
mkdir -p "$OUT"

log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" | tee -a "$OUT/progress.txt" >&2; }
k() { kubectl --context "$CONTEXT" "$@"; }

env_record() {
  {
    echo "# $(date -u +%FT%TZ)"
    echo "## go version"; go version
    echo "## kubectl version"; k version 2>&1
    echo "## helm version"; helm version --short
    echo "## nodes"; k get nodes --output wide
    echo "## allocatable"
    k get nodes --output 'custom-columns=NAME:.metadata.name,CPU:.status.allocatable.cpu,MEMORY:.status.allocatable.memory,TYPE:.metadata.labels.node\.kubernetes\.io/instance-type'
  } >"$OUT/env.txt"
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

# e2e_run K runs the suite once, in a namespace of its own. The workstation is
# kept awake for as long as it runs (caffeinate, on macOS), since the suite
# drives the cluster through kubectl port-forward from here.
e2e_run() {
  local k=$1 ns="jobqueue-doks-$1" status=0 awake=()
  command -v caffeinate >/dev/null && awake=(caffeinate -i)
  log "e2e run $k: started in $ns"
  JOBQUEUE_E2E_CONTEXT="$CONTEXT" JOBQUEUE_E2E_NAMESPACE="$ns" JOBQUEUE_E2E_IMAGE="$IMAGE" \
    JOBQUEUE_E2E_BROKERS="$BROKERS" JOBQUEUE_E2E_MAX_WORKERS="$MAX_WORKERS" JOBQUEUE_E2E_BACKLOG="$BACKLOG" \
    ${awake[@]+"${awake[@]}"} go test -tags e2e -count=1 -timeout 150m -json -run '^TestE2E$' ./test/e2e/ \
    >"$OUT/e2e-run$k.json" 2>"$OUT/e2e-run$k.stderr" || status=$?
  k --namespace "$ns" get pods --output wide >"$OUT/pods-run$k.txt" 2>&1 || true
  k --namespace "$ns" get events --sort-by .lastTimestamp >"$OUT/events-run$k.txt" 2>&1 || true
  echo "$status" >"$OUT/done-$k"
  log "e2e run $k: exit status $status"
}

[ "$#" -gt 0 ] || { sed -n '2,17p' "$0" >&2; exit 2; }
for step in "$@"; do
  case "$step" in
  env) env_record ;;
  keda) keda_install ;;
  e2e-1 | e2e-2 | e2e-3) e2e_run "${step#e2e-}" ;;
  *) echo "run.sh: unknown step $step" >&2; exit 2 ;;
  esac
done
log "all done: $*"
