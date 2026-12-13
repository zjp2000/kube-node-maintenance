#!/usr/bin/env bash
set -euo pipefail

work=$(mktemp -d)
cluster="knm-e2e-$(basename "$work" | tr '[:upper:]' '[:lower:]' | tr -cd 'a-z0-9')"
export KUBECONFIG="$work/kubeconfig" KUBECTL_KUBERC=false
worker="$cluster-worker"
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
YAML
"$kind" create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --image kindest/node:v1.35.8 --config "$work/kind.yaml" --wait 120s
# Keep the operator and cert-manager off the worker under test.
kubectl cordon "$worker"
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

kubectl uncordon "$worker"
kubectl taint node "$worker" maintenance-smoke=keep:PreferNoSchedule

run_direct_pod() {
    kubectl run "$1" --image=busybox:1.37 --restart=Never "${@:2}" \
        --overrides="{\"spec\":{\"nodeName\":\"$worker\",\"terminationGracePeriodSeconds\":0}}" \
        --command -- sleep 600
}

maintenance_manifest() {
    cat <<YAML
apiVersion: nodemaintenance.zjp2000.github.io/v1beta1
kind: NodeMaintenance
metadata:
  name: $1
spec:
  nodeName: $worker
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
    test -z "$(kubectl get "$resource" -o 'jsonpath={.status.pendingEvictions[*].name}')"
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

run_direct_pod late-direct
kubectl wait pod/late-direct --for=delete --timeout=10s
ready 10s

# Hold the evicted tolerant pod until the PDB workload is Ready. Otherwise the
# PDB test races eviction of a Pending pod, which can bypass PDB checks.
kubectl run late-tolerant --image=busybox:1.37 --restart=Never \
    --overrides="{\"metadata\":{\"finalizers\":[\"smoke.test/hold\"]},\"spec\":{\"nodeSelector\":{\"kubernetes.io/hostname\":\"$worker\"},\"tolerations\":[{\"operator\":\"Exists\"}],\"terminationGracePeriodSeconds\":0}}" \
    --command -- sleep 600
kubectl wait pod/late-tolerant --for="jsonpath={.spec.nodeName}=$worker" --timeout=30s
kubectl wait pod/late-tolerant --for=jsonpath='{.metadata.deletionTimestamp}' --timeout=10s
kubectl wait "$resource" --for=condition=Ready=false --timeout=10s
kubectl create poddisruptionbudget keep-workload --selector=app=pdb-workload --min-available=1
run_direct_pod pdb-workload --labels=app=pdb-workload
kubectl wait pod/pdb-workload --for=condition=Ready --timeout=60s
kubectl wait poddisruptionbudget/keep-workload --for=jsonpath='{.status.currentHealthy}'=1 --timeout=60s
kubectl wait poddisruptionbudget/keep-workload --for=jsonpath='{.status.disruptionsAllowed}'=0 --timeout=10s
kubectl patch pod/late-tolerant --type=merge -p '{"metadata":{"finalizers":[]}}'
kubectl wait pod/late-tolerant --for=delete --timeout=10s

# Verify a real Eviction API denial, no DELETE fallback, and a pending inventory.
kubectl wait "$resource" --for=jsonpath='{.status.pendingEvictions[0].name}'=pdb-workload --timeout=10s
for ((i = 0; i < 10; i++)); do
    logs=$(kubectl -n "$ns" logs "$manager" --since=2m)
    [[ $logs == *'would violate the pod'* ]] && break
    sleep 1
done
test "$i" -lt 10
kubectl wait "$resource" --for=condition=Ready=false --timeout=10s
test -z "$(kubectl get pod pdb-workload -o 'jsonpath={.metadata.deletionTimestamp}')"
kubectl delete poddisruptionbudget keep-workload
kubectl wait pod/pdb-workload --for=delete --timeout=30s
ready 10s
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
echo 'NodeMaintenance smoke test passed'
