#!/usr/bin/env bash
# Global Retry Budget Benchmark
# File: run.sh
# Description: Is the one script of the benchmark: it sets up the cluster and
# runs the basis and the scarcity experiment.
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)

set -euo pipefail
cd "$(dirname "$0")"

CLUSTER_NAME=${RB_CLUSTER:-retry-budget}
KUBERNETES_CONTEXT=kind-$CLUSTER_NAME
NAMESPACE=retry-budget
PYTHON_EXECUTABLE=${PYTHON:-python3}
export RB_CLUSTER=$CLUSTER_NAME PYTHONDONTWRITEBYTECODE=1
BENCHMARK_IMAGES=(rb-frontend:benchmark rb-checkoutservice:benchmark rb-shippingservice:benchmark
        rb-recommendation:benchmark rb-coordinator:benchmark rb-k6:1.3.0)

print_usage() {
  echo "usage: ./run.sh all|basis|scarcity|setup|check|summary RESULTS_DIR|stop [options]"
  echo "The commands and options are described in README.md."
}

log_message() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $*"; }
fail() { echo "run.sh: $*" >&2; exit 2; }

check_requirements() {
  for tool in docker kind kubectl "$PYTHON_EXECUTABLE"; do
    command -v "$tool" >/dev/null || fail "$tool is required (see README.md)"
  done
  "$PYTHON_EXECUTABLE" -c 'import sys; sys.exit(sys.version_info < (3, 11))' || fail "Python 3.11 or newer is required"
  docker info >/dev/null 2>&1 || fail "Docker is not running"
}

setup() {
  check_requirements
  if ! kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
    log_message "creating kind cluster $CLUSTER_NAME"
    kind create cluster --name "$CLUSTER_NAME" --config kind-cluster.yaml
  fi
  log_message "building the images"
  docker build -q -t rb-frontend:benchmark        -f services/frontend/Dockerfile        services
  docker build -q -t rb-checkoutservice:benchmark -f services/checkoutservice/Dockerfile services
  docker build -q -t rb-shippingservice:benchmark -f services/shippingservice/Dockerfile services
  docker build -q -t rb-coordinator:benchmark     -f services/rb-coordinator/Dockerfile  services
  docker build -q -t rb-recommendation:benchmark  services/recommendationservice
  docker build -q -t rb-k6:1.3.0                  workload
  log_message "loading the images into the cluster"
  kind load docker-image "${BENCHMARK_IMAGES[@]}" --name "$CLUSTER_NAME"
  log_message "deploying (namespace $NAMESPACE)"
  kubectl --context "$KUBERNETES_CONTEXT" apply -k deploy >/dev/null
  kubectl --context "$KUBERNETES_CONTEXT" -n "$NAMESPACE" scale deploy --all --replicas=1 >/dev/null
  kubectl --context "$KUBERNETES_CONTEXT" -n "$NAMESPACE" rollout restart deploy >/dev/null
  for d in $(kubectl --context "$KUBERNETES_CONTEXT" -n "$NAMESPACE" get deploy -o name); do
    kubectl --context "$KUBERNETES_CONTEXT" -n "$NAMESPACE" rollout status "$d" --timeout=900s >/dev/null || fail "$d did not become ready"
  done
  log_message "ready: every deployment has one fresh pod"
}

stop() {
  kubectl --context "$KUBERNETES_CONTEXT" -n "$NAMESPACE" scale deploy --all --replicas=0 >/dev/null && log_message "benchmark scaled to zero"
}

run_experiment() {
  local name=$1; shift
  log_message "starting the $name experiment"
  "$PYTHON_EXECUTABLE" benchmark/experiments.py run "experiments/$name.toml" "$@"
}

keep_computer_awake() {
  if command -v caffeinate >/dev/null; then caffeinate -ims -w $$ & fi
}

command=${1:-help}
[ $# -gt 0 ] && shift
case $command in
  setup) setup ;;
  basis|scarcity)
    setup; keep_computer_awake
    code=0; run_experiment "$command" "$@" || code=$?
    [ $code -eq 130 ] || stop
    exit $code ;;
  all)
    for a in "$@"; do [ "$a" = --out ] && fail "--out works with basis or scarcity, not all"; done
    setup; keep_computer_awake
    code=0; run_experiment basis "$@" || code=$?
    [ $code -eq 130 ] && exit 130
    run_experiment scarcity "$@" || code=$?
    [ $code -eq 130 ] || stop
    exit $code ;;
  check)
    "$PYTHON_EXECUTABLE" benchmark/experiments.py check experiments/basis.toml "$@"
    "$PYTHON_EXECUTABLE" benchmark/experiments.py check experiments/scarcity.toml "$@" ;;
  summary)
    [ $# -ge 1 ] || fail "usage: ./run.sh summary RESULTS_DIR"
    "$PYTHON_EXECUTABLE" benchmark/summarize.py "$@" ;;
  stop) stop ;;
  *) print_usage; [ "$command" = help ] ;;
esac
