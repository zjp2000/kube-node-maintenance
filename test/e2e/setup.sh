#!/usr/bin/env bash

setup_cluster() {
    echo "[E2E] Building image and setting up kind cluster"
    local deployment clusters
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

    # A failed create may still leave nodes behind. Only clean up names absent before create.
    clusters=$("$kind" get clusters)
    if grep -Fxq -- "$cluster" <<< "$clusters"; then
        printf 'kind cluster already exists: %s\n' "$cluster" >&2
        return 1
    fi
    cluster_create_attempted=true
    "$kind" create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --image kindest/node:v1.35.8 --config "$work/kind.yaml" --wait 120s
    # Start with just one schedulable node; cert-manager and the baseline tests stay there.
    kubectl taint node "$control_plane" node-role.kubernetes.io/control-plane:NoSchedule-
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
    # Keep Manager off the workers during the baseline maintenance scenarios.
    kubectl -n "$ns" patch "$manager" --type=merge \
        -p "{\"spec\":{\"template\":{\"spec\":{\"nodeSelector\":{\"kubernetes.io/hostname\":\"$control_plane\"}}}}}"
    kubectl -n "$ns" rollout status "$manager" --timeout=120s
    test "$(kubectl -n "$ns" get "$manager" -o 'jsonpath={.spec.replicas}/{.status.readyReplicas}')" = 3/3
}
