#!/usr/bin/env bash
# End-to-end test of kmsql on a real Kubernetes cluster.
#
# Starts a three node k0s cluster in Docker, deploys the todo example as a
# StatefulSet and exercises the situations kmsql exists for: scaling up and
# down, rolling restarts, a pod killed while being scaled away, scaling to
# zero, and pod 0 losing its volume.
#
# Requirements: docker with the compose plugin. Nothing is installed on the
# host; kubectl runs inside the k0s controller container.
#
# Usage: e2e/run.sh [--keep]
#   --keep  leave the cluster running afterwards for inspection

set -euo pipefail

cd "$(dirname "$0")"
ROOT=$(cd .. && pwd)
PROJECT=${KMSQL_E2E_PROJECT:-kmsql-e2e}
IMAGE=kmsql-todo:latest
PROVISIONER=https://raw.githubusercontent.com/rancher/local-path-provisioner/v0.0.30/deploy/local-path-storage.yaml
NODES="controller worker1 worker2"
PODS=/api/v1/namespaces/default/pods
KEEP=0
[ "${1:-}" = "--keep" ] && KEEP=1

compose() { docker compose -p "$PROJECT" "$@"; }
k() { compose exec -T controller k0s kubectl "$@"; }
log() { printf '\n=== %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

cleanup() {
	if [ "$KEEP" = 1 ]; then
		echo "cluster left running; remove it with: docker compose -p $PROJECT down -v"
	else
		compose down -v >/dev/null 2>&1 || true
	fi
}
trap cleanup EXIT

# wait_for <seconds> <description> <command...>: retry until the command
# succeeds.
wait_for() {
	local timeout=$1 what=$2
	shift 2
	local deadline=$((SECONDS + timeout))
	until "$@" >/dev/null 2>&1; do
		[ $SECONDS -lt $deadline ] || fail "timed out waiting for $what"
		sleep 2
	done
}

api() { k get --raw "$PODS/$1:8080/proxy$2"; }
create_todo() { echo "{\"title\": \"$2\"}" | k create --raw "$PODS/$1:8080/proxy/todos" -f - >/dev/null; }
members() { api "$1" /cluster | grep -o '"ID"' | wc -l; }
todos() { api "$1" '/todos?consistent=1' | grep -o '"id"' | wc -l; }
members_is() { [ "$(members "$1")" = "$2" ]; }
todos_is() { [ "$(todos "$1")" = "$2" ]; }
ready_pods_is() { [ "$(k get pods -l app=todo --no-headers 2>/dev/null | grep -c '1/1 *Running')" = "$1" ]; }
nodes_ready_is() { [ "$(k get nodes --no-headers 2>/dev/null | grep -c ' Ready')" = "$1" ]; }

expect_members() { wait_for "${3:-120}" "$1 to see $2 members" members_is "$1" "$2"; echo "ok: $1 sees $2 members"; }
expect_todos() { wait_for 60 "$1 to see $2 todos" todos_is "$1" "$2"; echo "ok: $1 sees $2 todos"; }
expect_ready() { wait_for "${2:-240}" "$1 ready pods" ready_pods_is "$1"; echo "ok: $1 pods ready"; }

scale() { k scale statefulset todo --replicas="$1" >/dev/null; }

# pid_of <pod>: prints "<node> <pid>" of the pod's container process.
pid_of() {
	local node id
	node=$(k get pod "$1" -o jsonpath='{.spec.nodeName}')
	id=$(k get pod "$1" -o jsonpath='{.status.containerStatuses[0].containerID}')
	id=${id#containerd://}
	echo "$node $(compose exec -T "$node" k0s ctr -n k8s.io task ls | awk -v id="$id" '$1 == id {print $2}')"
}

log "building the example image"
docker build -q -f "$ROOT/examples/todo/Dockerfile" -t "$IMAGE" "$ROOT" >/dev/null

log "starting k0s (1 controller + 2 workers)"
compose down -v >/dev/null 2>&1 || true
compose up -d controller >/dev/null 2>&1
wait_for 240 "the controller node" nodes_ready_is 1
K0S_TOKEN=$(compose exec -T controller k0s token create --role=worker) compose up -d worker1 worker2 >/dev/null 2>&1
wait_for 240 "all three nodes" nodes_ready_is 3
k get nodes

log "installing a storage provisioner and loading the image"
k apply -f "$PROVISIONER" >/dev/null
k patch storageclass local-path -p '{"metadata":{"annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}' >/dev/null
for node in $NODES; do
	docker save "$IMAGE" | compose exec -T "$node" k0s ctr -n k8s.io images import - >/dev/null
done

log "1. three pods form one cluster"
k apply -f - <"$ROOT/examples/todo/k8s/todo.yaml" >/dev/null
expect_ready 3
for pod in todo-0 todo-1 todo-2; do expect_members $pod 3; done
create_todo todo-1 "written through pod 1"
create_todo todo-2 "written through pod 2"
expect_todos todo-0 2

log "2. scale up 3 -> 5: new pods join and receive the data"
scale 5
expect_ready 5
expect_members todo-0 5
expect_todos todo-4 2

log "3. scale down 5 -> 3: scaled away pods leave the cluster"
scale 3
k wait --for=delete pod/todo-3 pod/todo-4 --timeout=120s >/dev/null
# Well inside the reconcile interval: the pods left by themselves.
expect_members todo-0 3 20
k logs todo-0 --tail=-1 2>/dev/null | grep -q 'removed a member' && fail "members were removed by the reconciler, not by leaving"
create_todo todo-0 "written after scale down"
expect_todos todo-2 3

log "4. rolling restart: membership and data survive"
k rollout restart statefulset/todo >/dev/null
k rollout status statefulset/todo --timeout=300s >/dev/null
expect_ready 3
for pod in todo-0 todo-1 todo-2; do expect_members $pod 3; done
expect_todos todo-1 3

log "5. a pod killed while being scaled away is removed by the reconciler"
scale 4
expect_ready 4
expect_members todo-0 4
read -r node pid < <(pid_of todo-3)
[ -n "$pid" ] || fail "could not find the process of todo-3"
# A frozen process cannot react to SIGTERM, so it never leaves and is
# killed when the grace period ends.
compose exec -T "$node" kill -STOP "$pid"
scale 3
k wait --for=delete pod/todo-3 --timeout=120s >/dev/null
expect_members todo-0 3 120
wait_for 30 "the removal to be logged" sh -c "for p in todo-0 todo-1 todo-2; do docker compose -p $PROJECT exec -T controller k0s kubectl logs \$p --tail=-1; done 2>/dev/null | grep -q 'removed a member'"
echo "ok: the reconciler removed the stale member"
create_todo todo-1 "written after the kill"
expect_todos todo-0 4

log "6. scale to zero and back: the cluster resumes with its data"
scale 0
k wait --for=delete pod/todo-0 pod/todo-1 pod/todo-2 --timeout=120s >/dev/null
scale 3
expect_ready 3
for pod in todo-0 todo-1 todo-2; do expect_members $pod 3; done
expect_todos todo-2 4

log "7. pod 0 loses its volume: it rejoins instead of creating a second cluster"
k delete pvc data-todo-0 --wait=false >/dev/null
k delete pod todo-0 >/dev/null
expect_ready 3
# Only an actual bootstrap logs this; the guard's retry messages do not.
pod0_log=$(k logs todo-0 --tail=-1 2>/dev/null | grep -v 'component=raft' || true)
if grep -q 'no existing cluster found' <<<"$pod0_log"; then
	echo "$pod0_log"
	fail "pod 0 created a new cluster"
fi
expect_members todo-0 3
expect_members todo-1 3
expect_todos todo-0 4
create_todo todo-0 "written after volume loss"
expect_todos todo-1 5

log "all scenarios passed"
