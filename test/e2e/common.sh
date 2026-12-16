#!/usr/bin/env bash

init_context() {
    work= admission_pid= cluster_create_attempted=
    kustomize=$(realpath -e "${1:?Pass the path to kustomize}")
    work=$(mktemp -d)
    cluster="knm-e2e-$(basename "$work" | tr '[:upper:]' '[:lower:]' | tr -cd 'a-z0-9')"
    export KUBECONFIG="$work/kubeconfig" KUBECTL_KUBERC=false
    worker="$cluster-worker"
    held_nodes=("$worker" "$cluster-worker2" "$cluster-worker3" "$cluster-worker4")
    fifth="$cluster-worker5"
    ns=kube-node-maintenance-system
    manager=deployment/kube-node-maintenance-controller-manager
    manager_selector='control-plane=controller-manager,app.kubernetes.io/name=kube-node-maintenance'
    leader_lease=lease/eb164861.zjp2000.github.io
    worker_log='Starting workers.*"controller": *"nodemaintenance".*"worker count": *4[,}]'
    kind=${KIND:-kind}
    control_plane="$cluster-control-plane"
    image=${IMG:-kube-node-maintenance:$cluster}
    baseline_nm="nodemaintenances.nodemaintenance.zjp2000.github.io/$worker"
    drain_key=nodemaintenance.zjp2000.github.io/drain
    drain_taint_path="{.spec.taints[?(@.key==\"$drain_key\")].effect}"
    other_taint_path='{.spec.taints[?(@.key=="maintenance-smoke")].value}'
}

cleanup() {
    local status=$?
    if [[ -n ${admission_pid:-} ]]; then
        stop_admission_monitor || { (( status != 0 )) || status=1; }
    fi
    if [[ -n ${cluster_create_attempted:-} ]]; then
        if (( status != 0 )) && [[ -s $KUBECONFIG ]]; then
            kubectl --request-timeout=10s -n "$ns" get "$leader_lease" -o yaml || true
            kubectl --request-timeout=10s -n "$ns" logs -l "$manager_selector" --prefix --tail=100 || true
            kubectl --request-timeout=10s get nodes,pods -A -o wide || true
            kubectl --request-timeout=10s get nm -o yaml || true
            kubectl --request-timeout=10s -n node-coordination get leases -o yaml || true
        fi
        "$kind" delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG" || { (( status != 0 )) || status=1; }
    fi
    if [[ -n ${work:-} ]]; then
        rm -rf -- "$work" || { (( status != 0 )) || status=1; }
    fi
    exit "$status"
}

eventually() {
    local deadline=$((SECONDS + $1))
    shift
    until "$@"; do
        if (( SECONDS >= deadline )); then
            printf 'Timed out waiting for: %s\n' "$*" >&2
            return 1
        fi
        sleep 1
    done
}

leader_holder() {
    kubectl --request-timeout=5s -n "$ns" get "$leader_lease" -o 'jsonpath={.spec.holderIdentity}'
}

leader_started() {
    local holder logs
    holder=$(leader_holder) || return 1
    [[ -n $holder && $holder != "$1" ]] || return 1
    # client-go uses <pod hostname>_<UUID> as its identity.
    logs=$(kubectl --request-timeout=5s -n "$ns" logs "${holder%_*}") || return 1
    grep -Eq "$worker_log" <<< "$logs"
}

run_direct_pod() {
    local name=$1 target=$2
    shift 2
    kubectl run "$name" --image=busybox:1.37 --restart=Never "$@" \
        --overrides="{\"spec\":{\"nodeName\":\"$target\",\"terminationGracePeriodSeconds\":0}}" \
        --command -- sleep 600
}

maintenance_manifest() {
    cat <<YAML
apiVersion: nodemaintenance.zjp2000.github.io/v1beta1
kind: NodeMaintenance
metadata:
  name: $1
spec:
  nodeName: ${2:-$worker}
YAML
}

expect_rejected() {
    local message=$1 output
    shift
    if output=$("$@" 2>&1) || [[ $output != *"$message"* ]]; then
        printf 'Expected admission rejection containing %s; got:\n%s\n' "$message" "$output" >&2
        return 1
    fi
}

wait_maintenance_ready() {
    local resource=$1 timeout=$2 pod_status
    kubectl wait "$resource" --for=condition=Ready --timeout="$timeout"
    test "$(kubectl get "$resource" --no-headers | awk '{print $2, $3}')" = 'True MaintenanceActive'
    pod_status=$(kubectl get "$resource" -o 'jsonpath={.status.pendingEvictions[*].name}{.status.terminatingPods[*].name}{.status.blockedEvictions[*].name}')
    test -z "$pod_status"
}
