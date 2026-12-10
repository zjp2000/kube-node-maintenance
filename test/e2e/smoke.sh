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
kubectl wait validatingwebhookconfiguration/kube-node-maintenance-validating-webhook-configuration \
    --for=jsonpath='{.webhooks[0].clientConfig.caBundle}' --timeout=60s

kubectl uncordon "$worker"
kubectl run pdb-workload --image=busybox:1.37 --restart=Never --labels=app=pdb-workload \
    --overrides="{\"spec\":{\"nodeSelector\":{\"kubernetes.io/hostname\":\"$worker\"},\"terminationGracePeriodSeconds\":0}}" \
    --command -- sleep 600
kubectl wait pod/pdb-workload --for=condition=Ready --timeout=60s
kubectl create poddisruptionbudget keep-workload --selector=app=pdb-workload --min-available=1
kubectl wait poddisruptionbudget/keep-workload --for=jsonpath='{.status.currentHealthy}'=1 --timeout=60s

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

resource=nodemaintenances.nodemaintenance.zjp2000.github.io/smoke
kubectl create -f <(maintenance_manifest smoke)
kubectl wait "node/$worker" --for=jsonpath='{.spec.unschedulable}'=true --timeout=60s
taint='{.spec.taints[?(@.key=="nodemaintenance.zjp2000.github.io/drain")].effect}'
effect=$(kubectl get node "$worker" -o "jsonpath=$taint")
test "$effect" = NoSchedule
kubectl -n node-coordination get "lease/node-$worker" >/dev/null
expect_rejected 'already exists' kubectl create --dry-run=server -f <(maintenance_manifest duplicate)
expect_rejected "updating spec.NodeName isn't allowed" kubectl patch "$resource" --dry-run=server \
    --type=merge -p "{\"spec\":{\"nodeName\":\"$cluster-worker2\"}}"

# Wait for the eviction API to reject the request, not just for the pod to be present.
for ((i = 0; i < 30; i++)); do
    logs=$(kubectl -n "$ns" logs "$manager" --since=2m)
    [[ $logs == *'would violate the pod'* ]] && break
    sleep 1
done
test "$i" -lt 30
kubectl get pod pdb-workload >/dev/null
pending=$(kubectl get "$resource" -o 'jsonpath={.status.pendingEvictions[0].namespace}/{.status.pendingEvictions[0].name}')
test "$pending" = default/pdb-workload
kubectl delete poddisruptionbudget keep-workload
kubectl wait "$resource" --for=condition=Ready --timeout=90s
test "$(kubectl get "$resource" --no-headers | awk '{print $2, $3}')" = 'True MaintenanceActive'
test -z "$(kubectl get "$resource" -o 'jsonpath={.status.pendingEvictions[*].name}')"
pod=$(kubectl get pod pdb-workload --ignore-not-found -o name)
test -z "$pod"

kubectl delete "$resource" --timeout=90s
unschedulable=$(kubectl get node "$worker" -o jsonpath='{.spec.unschedulable}')
effect=$(kubectl get node "$worker" -o "jsonpath=$taint")
test "$unschedulable" != true
test -z "$effect"
echo 'NodeMaintenance smoke test passed'
