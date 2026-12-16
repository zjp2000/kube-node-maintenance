#!/usr/bin/env bash

setup_exempt_pods() {
    echo "[E2E] Preparing Static Pod and DaemonSet"
    # Start a real Static Pod on the worker and a DaemonSet restricted to that worker.
    docker exec -i "$worker" sh -c 'mkdir -p /etc/kubernetes/manifests; cat > /etc/kubernetes/maintenance-smoke.yaml; mv /etc/kubernetes/maintenance-smoke.yaml /etc/kubernetes/manifests/' <<'YAML'
apiVersion: v1
kind: Pod
metadata:
  name: maintenance-static
  namespace: default
spec:
  containers:
    - name: sleep
      image: busybox:1.37
      command: [sleep, "600"]
YAML
    kubectl create -f - <<YAML
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: maintenance-daemon
spec:
  selector:
    matchLabels: {app: maintenance-daemon}
  template:
    metadata:
      labels: {app: maintenance-daemon}
    spec:
      nodeSelector: {kubernetes.io/hostname: $worker}
      tolerations: [{operator: Exists}]
      containers:
        - name: sleep
          image: busybox:1.37
          command: [sleep, "600"]
YAML
    kubectl rollout status daemonset/maintenance-daemon --timeout=60s
    mirror="pod/maintenance-static-$worker"
    kubectl wait "$mirror" --for=condition=Ready --timeout=60s
    kubectl wait "$mirror" --for='jsonpath={.metadata.annotations.kubernetes\.io/config\.mirror}' --timeout=10s
    mirror_uid=$(kubectl get "$mirror" -o 'jsonpath={.metadata.uid}')
    daemon_uid=$(kubectl get pod -l app=maintenance-daemon -o 'jsonpath={.items[0].metadata.uid}')
    test -n "$mirror_uid"
    test -n "$daemon_uid"
}

test_late_bound_pod() {
    echo "[E2E] Testing eviction of a newly bound Pod"
    run_direct_pod late-direct "$worker"
    kubectl wait pod/late-direct --for=delete --timeout=10s
    wait_maintenance_ready "$baseline_nm" 10s
}

start_pdb_and_slow_pod_scenario() {
    echo "[E2E] Testing PDB and asynchronous eviction"
    local deletion_timestamps
    # A real PDB on worker2 must not prevent eviction of the ordinary or slow pod.
    pdb_node="$cluster-worker2"
    pdb_nm="nm/$pdb_node"
    kubectl create poddisruptionbudget keep-workload --selector=app=pdb-workload --min-available=2
    run_direct_pod a-pdb "$pdb_node" --labels=app=pdb-workload
    run_direct_pod b-pdb "$pdb_node" --labels=app=pdb-workload
    run_direct_pod ordinary "$pdb_node"
    kubectl create -f - <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: z-slow
  finalizers: [smoke.test/hold]
spec:
  nodeName: $pdb_node
  terminationGracePeriodSeconds: 35
  containers:
    - name: sleep
      image: busybox:1.37
      command: [sleep, "600"]
      lifecycle:
        preStop:
          exec:
            command: [sleep, "15"]
YAML
    kubectl wait pod/a-pdb pod/b-pdb pod/ordinary pod/z-slow --for=condition=Ready --timeout=60s
    kubectl wait poddisruptionbudget/keep-workload --for=jsonpath='{.status.currentHealthy}'=2 --timeout=60s
    kubectl create -f <(maintenance_manifest "$pdb_node" "$pdb_node")
    kubectl wait "node/$pdb_node" --for=jsonpath='{.spec.unschedulable}'=true --timeout=10s
    kubectl wait "node/$pdb_node" --for="jsonpath=$drain_taint_path=NoSchedule" --timeout=10s
    kubectl wait pod/ordinary --for=delete --timeout=30s
    kubectl wait "$pdb_nm" --for=jsonpath='{.status.blockedEvictions[0].name}'=a-pdb --timeout=30s
    test "$(kubectl get "$pdb_nm" -o 'jsonpath={.status.blockedEvictions[*].name}')" = 'a-pdb b-pdb'
    deletion_timestamps=$(kubectl get pod a-pdb b-pdb -o 'jsonpath={.items[*].metadata.deletionTimestamp}')
    test -z "$deletion_timestamps"
    kubectl wait "$pdb_nm" --for=jsonpath='{.status.terminatingPods[0].name}'=z-slow --timeout=15s
    kubectl wait "$pdb_nm" --for=condition=Ready=false --timeout=10s
    kubectl wait "$pdb_nm" --for=jsonpath='{.status.conditions[?(@.type=="Ready")].reason}'=EvictionBlocked --timeout=15s
}

unblock_pdb_eviction() {
    echo "[E2E] Removing the PDB to resume eviction"
    kubectl delete poddisruptionbudget keep-workload
    kubectl wait pod/a-pdb pod/b-pdb --for=delete --timeout=30s
}

finish_slow_pod_scenario() {
    echo "[E2E] Completing slow Pod eviction"
    local unschedulable effect
    kubectl wait "$pdb_nm" --for=jsonpath='{.status.terminatingPods[0].name}'=z-slow --timeout=15s
    kubectl wait "$pdb_nm" --for=condition=Ready=false --timeout=10s
    kubectl patch pod/z-slow --type=merge -p '{"metadata":{"finalizers":[]}}'
    kubectl wait pod/z-slow --for=delete --timeout=45s
    kubectl wait "$pdb_nm" --for=condition=Ready --timeout=10s
    kubectl delete "$pdb_nm" --timeout=30s
    unschedulable=$(kubectl get node "$pdb_node" -o 'jsonpath={.spec.unschedulable}')
    effect=$(kubectl get node "$pdb_node" -o "jsonpath=$drain_taint_path")
    test "$unschedulable" != true
    test -z "$effect"
}

assert_exempt_pods_preserved() {
    echo "[E2E] Verifying Static Pod and DaemonSet Pod UIDs"
    test "$(kubectl get "$mirror" -o 'jsonpath={.metadata.uid}')" = "$mirror_uid"
    test "$(kubectl get pod -l app=maintenance-daemon -o 'jsonpath={.items[0].metadata.uid}')" = "$daemon_uid"
}
