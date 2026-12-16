#!/usr/bin/env bash

start_baseline_maintenance() {
    echo "[E2E] Testing baseline node maintenance"
    kubectl uncordon "${held_nodes[@]}" "$fifth"
    kubectl taint node "$worker" maintenance-smoke=keep:PreferNoSchedule
    kubectl create -f <(maintenance_manifest "$worker")
    wait_maintenance_ready "$baseline_nm" 60s
    test "$(kubectl get node "$worker" -o 'jsonpath={.spec.unschedulable}')" = true
    test "$(kubectl get node "$worker" -o "jsonpath=$drain_taint_path")" = NoSchedule
    kubectl -n node-coordination get "lease/node-$worker" >/dev/null
}

test_node_drift() {
    echo "[E2E] Testing Node drift repair"
    # Test each Node drift separately, well before the one-minute fallback.
    kubectl uncordon "$worker"
    kubectl wait "node/$worker" --for=jsonpath='{.spec.unschedulable}'=true --timeout=10s
    kubectl taint node "$worker" "$drain_key:NoSchedule-"
    kubectl wait "node/$worker" --for="jsonpath=$drain_taint_path=NoSchedule" --timeout=10s
    test "$(kubectl get node "$worker" -o "jsonpath=$other_taint_path")" = keep
}

finish_baseline_maintenance() {
    echo "[E2E] Testing restoration of scheduling"
    local unschedulable effect deletion_timestamp
    kubectl delete "$baseline_nm" --timeout=90s
    unschedulable=$(kubectl get node "$worker" -o jsonpath='{.spec.unschedulable}')
    effect=$(kubectl get node "$worker" -o "jsonpath=$drain_taint_path")
    test "$unschedulable" != true
    test -z "$effect"
    test "$(kubectl get node "$worker" -o "jsonpath=$other_taint_path")" = keep
    kubectl run after-maintenance --image=busybox:1.37 --restart=Never \
        --overrides="{\"spec\":{\"nodeSelector\":{\"kubernetes.io/hostname\":\"$worker\"}}}" \
        --command -- sleep 600
    kubectl wait pod/after-maintenance --for=condition=Ready --timeout=60s
    sleep 2
    deletion_timestamp=$(kubectl get pod after-maintenance -o 'jsonpath={.metadata.deletionTimestamp}')
    test -z "$deletion_timestamp"
}
