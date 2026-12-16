#!/usr/bin/env bash

wait_for_initial_leader() {
    echo "[E2E] Waiting for the first Leader"
    eventually 90 leader_started ''
}

test_leader_failover_during_maintenance() {
    echo "[E2E] Testing Leader failover during maintenance"
    local old_leader
    pdb_lease_uid=$(kubectl -n node-coordination get "lease/node-$pdb_node" -o 'jsonpath={.metadata.uid}')
    test -n "$pdb_lease_uid"
    old_leader=$(leader_holder)
    kubectl -n "$ns" delete "pod/${old_leader%_*}" --wait=false
    eventually 90 leader_started "$old_leader"
    test "$(kubectl get node "$pdb_node" -o 'jsonpath={.spec.unschedulable}')" = true
    test "$(kubectl get node "$pdb_node" -o "jsonpath=$drain_taint_path")" = NoSchedule
}

test_manager_rolling_restart() {
    echo "[E2E] Testing Manager rolling restart during maintenance"
    local old_leader
    # Roll while the held pod is still Terminating and maintenance is not Ready.
    old_leader=$(leader_holder)
    kubectl -n "$ns" rollout restart "$manager"
    kubectl -n "$ns" rollout status "$manager" --timeout=120s
    eventually 90 leader_started "$old_leader"
    test "$(kubectl -n node-coordination get "lease/node-$pdb_node" -o 'jsonpath={.metadata.uid}/{.spec.holderIdentity}')" = "$pdb_lease_uid/node-maintenance"
}

test_manager_distribution() {
    echo "[E2E] Testing Manager distribution across Workers"
    local old_leader pinned pod nodes
    # Remove the test-only placement pin and exercise scheduling across workers.
    old_leader=$(leader_holder)
    pinned=$(kubectl -n "$ns" get pods -l "$manager_selector" -o name)
    kubectl taint node "$control_plane" node-role.kubernetes.io/control-plane=:NoSchedule
    kubectl -n "$ns" patch "$manager" --type=merge -p '{"spec":{"template":{"spec":{"nodeSelector":null}}}}'
    kubectl -n "$ns" rollout status "$manager" --timeout=120s
    for pod in $pinned; do
        kubectl -n "$ns" wait "$pod" --for=delete --timeout=60s
    done
    kubectl -n "$ns" get pods -l "$manager_selector" -o wide
    nodes=$(kubectl -n "$ns" get pods -l "$manager_selector" -o 'jsonpath={range .items[*]}{.spec.nodeName}{"\n"}{end}')
    test "$(sort -u <<< "$nodes" | wc -l)" -eq 3

    manager_pods=$(kubectl -n "$ns" get pods -l "$manager_selector" -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}' | sort)
    eventually 30 all_webhook_endpoints_ready "$manager_pods"
    eventually 90 leader_started "$old_leader"
}

lease_renewed() {
    local current
    current=$(kubectl --request-timeout=5s -n "$ns" get "$leader_lease" -o 'jsonpath={.spec.renewTime}') || return 1
    [[ -n $current && $current != "$1" ]]
}

test_leader_election() {
    echo "[E2E] Testing Leader Election and standby replicas"
    local old_leader renew_time pod logs
    old_leader=$(leader_holder)
    renew_time=$(kubectl -n "$ns" get "$leader_lease" -o 'jsonpath={.spec.renewTime}')
    test -n "$renew_time"
    eventually 30 lease_renewed "$renew_time"
    for pod in $manager_pods; do
        logs=$(kubectl -n "$ns" logs "$pod")
        if [[ $pod == "${old_leader%_*}" ]]; then
            grep -Eq "$worker_log" <<< "$logs"
        elif grep -q 'Starting workers' <<< "$logs"; then
            printf 'Standby Manager %s unexpectedly started workers\n' "$pod" >&2
            return 1
        fi
    done
}

test_manager_self_maintenance() {
    echo "[E2E] Testing maintenance on the Leader's own node"
    local old_leader self_nm
    old_leader=$(leader_holder)
    # Let KNM evict its own leader, then finish the same maintenance on a standby.
    leader_node=$(kubectl -n "$ns" get "pod/${old_leader%_*}" -o 'jsonpath={.spec.nodeName}')
    self_nm="nm/$leader_node"
    kubectl create -f <(maintenance_manifest "$leader_node" "$leader_node")
    kubectl -n "$ns" wait "pod/${old_leader%_*}" --for=delete --timeout=90s
    eventually 90 leader_started "$old_leader"
    kubectl wait "$self_nm" --for=condition=Ready --timeout=90s
    test "$(kubectl get "$self_nm" -o 'jsonpath={.status.originalScheduling}')" = Uncordoned
}

test_failover_during_cleanup() {
    echo "[E2E] Testing Leader failover during maintenance cleanup"
    local old_leader self_nm="nm/$leader_node" self_lease="lease/node-$leader_node"
    local unschedulable effect lease
    # Hold cleanup at the Lease-acquire step so deletion is in progress at failover.
    kubectl -n node-coordination patch "$self_lease" --type=merge -p '{"spec":{"holderIdentity":"e2e-cleanup-blocker"}}'
    kubectl delete "$self_nm" --wait=false
    kubectl wait "$self_nm" --for=jsonpath='{.metadata.deletionTimestamp}' --timeout=15s
    test "$(kubectl get node "$leader_node" -o "jsonpath=$drain_taint_path")" = NoSchedule
    old_leader=$(leader_holder)
    kubectl -n "$ns" delete "pod/${old_leader%_*}" --wait=false
    eventually 90 leader_started "$old_leader"
    kubectl -n node-coordination patch "$self_lease" --type=merge -p '{"spec":{"holderIdentity":"node-maintenance"}}'
    kubectl wait "$self_nm" --for=delete --timeout=90s
    unschedulable=$(kubectl get node "$leader_node" -o 'jsonpath={.spec.unschedulable}')
    effect=$(kubectl get node "$leader_node" -o "jsonpath=$drain_taint_path")
    lease=$(kubectl -n node-coordination get "$self_lease" --ignore-not-found -o name)
    test "$unschedulable" != true
    test -z "$effect"
    test -z "$lease"
}
