#!/usr/bin/env bash

test_concurrent_maintenance() {
    echo "[E2E] Testing five concurrent maintenance requests"
    local target fifth_start unschedulable effect lease
    # Fill four maintenance tasks with long-terminating pods, then start the
    # fifth. It must become Ready without waiting for any of those pods to go.
    for target in "${held_nodes[@]}"; do
        kubectl run "hold-$target" --image=busybox:1.37 --restart=Never \
            --overrides="{\"metadata\":{\"finalizers\":[\"smoke.test/hold\"]},\"spec\":{\"nodeName\":\"$target\"}}" \
            --command -- sleep 600
        kubectl create -f <(maintenance_manifest "$target" "$target")
    done
    for target in "${held_nodes[@]}"; do
        kubectl wait "nm/$target" --for="jsonpath={.status.terminatingPods[?(@.name==\"hold-$target\")].name}=hold-$target" --timeout=30s
    done
    # Start the fifth task on an already-cordoned node to also check restoration.
    kubectl cordon "$fifth"
    fifth_start=$SECONDS
    kubectl create -f <(maintenance_manifest "$fifth" "$fifth")
    kubectl wait "nm/$fifth" --for=condition=Ready --timeout=30s
    test "$(kubectl get "nm/$fifth" -o 'jsonpath={.status.originalScheduling}')" = Cordoned
    printf 'Fifth node reached Ready in %ss while the first four pods were still terminating.\n' "$((SECONDS - fifth_start))"
    kubectl delete "nm/$fifth" --timeout=30s
    test "$(kubectl get node "$fifth" -o 'jsonpath={.spec.unschedulable}')" = true
    effect=$(kubectl get node "$fifth" -o "jsonpath=$drain_taint_path")
    test -z "$effect"
    kubectl uncordon "$fifth"
    for target in "${held_nodes[@]}"; do
        kubectl delete "nm/$target" --timeout=30s
        unschedulable=$(kubectl get node "$target" -o 'jsonpath={.spec.unschedulable}')
        effect=$(kubectl get node "$target" -o "jsonpath=$drain_taint_path")
        lease=$(kubectl -n node-coordination get "lease/node-$target" --ignore-not-found -o name)
        test "$unschedulable" != true
        test -z "$effect"
        test -z "$lease"
        kubectl wait "pod/hold-$target" --for=jsonpath='{.metadata.deletionTimestamp}' --timeout=5s
        kubectl patch "pod/hold-$target" --type=merge -p '{"metadata":{"finalizers":[]}}'
    done
}
