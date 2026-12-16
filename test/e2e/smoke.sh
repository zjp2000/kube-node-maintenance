#!/usr/bin/env bash
set -euo pipefail

work=$(mktemp -d)
cluster="knm-e2e-$(basename "$work" | tr '[:upper:]' '[:lower:]' | tr -cd 'a-z0-9')"
export KUBECONFIG="$work/kubeconfig" KUBECTL_KUBERC=false
worker="$cluster-worker"
held_nodes=("$worker" "$cluster-worker2" "$cluster-worker3" "$cluster-worker4")
fifth="$cluster-worker5"
ns=kube-node-maintenance-system
manager=deployment/kube-node-maintenance-controller-manager
kind=${KIND:-kind}
kustomize=$(realpath "$1")

cleanup() {
    local status=$?
    if (( status != 0 )) && [[ -s $KUBECONFIG ]]; then
        kubectl --request-timeout=10s -n "$ns" logs "$manager" --tail=100 || true
        kubectl --request-timeout=10s get nodes,pods -A -o wide || true
    fi
    "$kind" delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG" || status=1
    rm -rf -- "$work"
    exit "$status"
}
trap cleanup EXIT

image=${IMG:-kube-node-maintenance:$cluster}
if [[ -z ${IMG:-} ]]; then
    make docker-build IMG="$image"
fi
cat > "$work/kind.yaml" <<'YAML'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
- role: control-plane
- role: worker
- role: worker
- role: worker
- role: worker
- role: worker
YAML
"$kind" create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --image kindest/node:v1.35.8 --config "$work/kind.yaml" --wait 120s
# Keep the operator and cert-manager off all workers under test.
kubectl taint node "$cluster-control-plane" node-role.kubernetes.io/control-plane:NoSchedule-
kubectl cordon "${held_nodes[@]}" "$fifth"
docker image inspect busybox:1.37 >/dev/null 2>&1 || docker pull busybox:1.37
"$kind" load docker-image --name "$cluster" "$image" busybox:1.37

curl -fsSL --retry 2 --max-time 60 -o "$work/cert-manager.yaml" \
    https://github.com/cert-manager/cert-manager/releases/download/v1.18.2/cert-manager.yaml
sed -E 's|^([[:blank:]]*image:[[:blank:]]+"?)quay\.io/jetstack/|\1swr.cn-north-4.myhuaweicloud.com/ddn-k8s/quay.io/jetstack/|' \
    "$work/cert-manager.yaml" | kubectl apply -f -
for deployment in cert-manager cert-manager-cainjector cert-manager-webhook; do
    kubectl -n cert-manager rollout status "deployment/$deployment" --timeout=240s
done
cp -R config "$work/config"
(cd "$work/config/manager" && "$kustomize" edit set image "controller=$image")
"$kustomize" build "$work/config/default" | kubectl apply -f -
# Keep the admission webhook off the workers even after restarting the manager.
kubectl -n "$ns" patch "$manager" --type=merge \
    -p "{\"spec\":{\"template\":{\"spec\":{\"nodeSelector\":{\"kubernetes.io/hostname\":\"$cluster-control-plane\"}}}}}"
kubectl -n "$ns" rollout status "$manager" --timeout=120s
for ((i = 0; i < 30; i++)); do
    if kubectl -n "$ns" logs "$manager" --request-timeout=5s | grep -E 'Starting workers.*"controller": *"nodemaintenance".*"worker count": *4[,}]'; then
        break
    fi
    sleep 1
done
if (( i == 30 )); then
    echo 'NodeMaintenance controller did not start with 4 workers' >&2
    exit 1
fi
kubectl wait validatingwebhookconfiguration/kube-node-maintenance-validating-webhook-configuration \
    --for=jsonpath='{.webhooks[0].clientConfig.caBundle}' --timeout=60s

kubectl uncordon "${held_nodes[@]}" "$fifth"
kubectl taint node "$worker" maintenance-smoke=keep:PreferNoSchedule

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

resource="nodemaintenances.nodemaintenance.zjp2000.github.io/$worker"
ready() {
    kubectl wait "$resource" --for=condition=Ready --timeout="$1"
    test "$(kubectl get "$resource" --no-headers | awk '{print $2, $3}')" = 'True MaintenanceActive'
    test -z "$(kubectl get "$resource" -o 'jsonpath={.status.pendingEvictions[*].name}{.status.terminatingPods[*].name}{.status.blockedEvictions[*].name}')"
}
# Deployment readiness and CA injection do not guarantee the Service routes yet.
webhook_deadline=$((SECONDS + 30))
until admission=$(kubectl --request-timeout=5s create --dry-run=server -f <(maintenance_manifest "$worker") 2>&1); do
    if (( SECONDS >= webhook_deadline )); then
        printf 'Webhook did not become ready: %s\n' "$admission" >&2
        exit 1
    fi
    sleep 1
done
kubectl create -f <(maintenance_manifest "$worker")
ready 60s
drain_key=nodemaintenance.zjp2000.github.io/drain
taint="{.spec.taints[?(@.key==\"$drain_key\")].effect}"
other_taint='{.spec.taints[?(@.key=="maintenance-smoke")].value}'
test "$(kubectl get node "$worker" -o "jsonpath=$taint")" = NoSchedule
kubectl -n node-coordination get "lease/node-$worker" >/dev/null
expect_rejected 'metadata.name must equal spec.nodeName' kubectl create --dry-run=server -f <(maintenance_manifest duplicate)
expect_rejected 'already exists' kubectl create -f <(maintenance_manifest "$worker")
expect_rejected "updating spec.NodeName isn't allowed" kubectl patch "$resource" --dry-run=server \
    --type=merge -p "{\"spec\":{\"nodeName\":\"$cluster-worker2\"}}"

# Test each Node drift separately, well before the one-minute fallback.
kubectl uncordon "$worker"
kubectl wait "node/$worker" --for=jsonpath='{.spec.unschedulable}'=true --timeout=10s
kubectl taint node "$worker" "$drain_key:NoSchedule-"
kubectl wait "node/$worker" --for="jsonpath=$taint=NoSchedule" --timeout=10s
test "$(kubectl get node "$worker" -o "jsonpath=$other_taint")" = keep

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

run_direct_pod late-direct "$worker"
kubectl wait pod/late-direct --for=delete --timeout=10s
ready 10s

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
kubectl wait "node/$pdb_node" --for="jsonpath=$taint=NoSchedule" --timeout=10s
kubectl wait pod/ordinary --for=delete --timeout=30s
kubectl wait "$pdb_nm" --for=jsonpath='{.status.blockedEvictions[0].name}'=a-pdb --timeout=30s
test "$(kubectl get "$pdb_nm" -o 'jsonpath={.status.blockedEvictions[*].name}')" = 'a-pdb b-pdb'
test -z "$(kubectl get pod a-pdb b-pdb -o 'jsonpath={.items[*].metadata.deletionTimestamp}')"
kubectl wait "$pdb_nm" --for=jsonpath='{.status.terminatingPods[0].name}'=z-slow --timeout=15s
kubectl wait "$pdb_nm" --for=condition=Ready=false --timeout=10s
kubectl wait "$pdb_nm" --for=jsonpath='{.status.conditions[?(@.type=="Ready")].reason}'=EvictionBlocked --timeout=15s

# Restart during maintenance, then unblock the pending pods. The held pod
# stays Terminating across the restart and must not make the request Ready.
kubectl -n "$ns" rollout restart "$manager"
kubectl -n "$ns" rollout status "$manager" --timeout=120s
kubectl delete poddisruptionbudget keep-workload
kubectl wait pod/a-pdb pod/b-pdb --for=delete --timeout=30s
kubectl wait "$pdb_nm" --for=jsonpath='{.status.terminatingPods[0].name}'=z-slow --timeout=15s
kubectl wait "$pdb_nm" --for=condition=Ready=false --timeout=10s
kubectl patch pod/z-slow --type=merge -p '{"metadata":{"finalizers":[]}}'
kubectl wait pod/z-slow --for=delete --timeout=45s
kubectl wait "$pdb_nm" --for=condition=Ready --timeout=10s
kubectl delete "$pdb_nm" --timeout=30s
test "$(kubectl get node "$pdb_node" -o 'jsonpath={.spec.unschedulable}')" != true
test -z "$(kubectl get node "$pdb_node" -o "jsonpath=$taint")"

test "$(kubectl get "$mirror" -o 'jsonpath={.metadata.uid}')" = "$mirror_uid"
test "$(kubectl get pod -l app=maintenance-daemon -o 'jsonpath={.items[0].metadata.uid}')" = "$daemon_uid"

kubectl delete "$resource" --timeout=90s
unschedulable=$(kubectl get node "$worker" -o jsonpath='{.spec.unschedulable}')
effect=$(kubectl get node "$worker" -o "jsonpath=$taint")
test "$unschedulable" != true
test -z "$effect"
test "$(kubectl get node "$worker" -o "jsonpath=$other_taint")" = keep
kubectl run after-maintenance --image=busybox:1.37 --restart=Never \
    --overrides="{\"spec\":{\"nodeSelector\":{\"kubernetes.io/hostname\":\"$worker\"}}}" \
    --command -- sleep 600
kubectl wait pod/after-maintenance --for=condition=Ready --timeout=60s
sleep 2
test -z "$(kubectl get pod after-maintenance -o 'jsonpath={.metadata.deletionTimestamp}')"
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
test -z "$(kubectl get node "$fifth" -o "jsonpath=$taint")"
kubectl uncordon "$fifth"
for target in "${held_nodes[@]}"; do
    kubectl delete "nm/$target" --timeout=30s
    test "$(kubectl get node "$target" -o 'jsonpath={.spec.unschedulable}')" != true
    test -z "$(kubectl get node "$target" -o "jsonpath=$taint")"
    test -z "$(kubectl -n node-coordination get "lease/node-$target" --ignore-not-found -o name)"
    kubectl wait "pod/hold-$target" --for=jsonpath='{.metadata.deletionTimestamp}' --timeout=5s
    kubectl patch "pod/hold-$target" --type=merge -p '{"metadata":{"finalizers":[]}}'
done
echo 'NodeMaintenance smoke test passed'
