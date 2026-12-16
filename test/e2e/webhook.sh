#!/usr/bin/env bash

wait_for_webhook() {
    echo "[E2E] Waiting for Webhook admission"
    local deadline admission
    kubectl wait validatingwebhookconfiguration/kube-node-maintenance-validating-webhook-configuration \
        --for=jsonpath='{.webhooks[0].clientConfig.caBundle}' --timeout=60s

    # Deployment readiness and CA injection do not guarantee the Service routes yet.
    deadline=$((SECONDS + 30))
    until admission=$(kubectl --request-timeout=5s create --dry-run=server -f <(maintenance_manifest "$worker") 2>&1); do
        if (( SECONDS >= deadline )); then
            printf 'Webhook did not become ready: %s\n' "$admission" >&2
            return 1
        fi
        sleep 1
    done
}

test_webhook_validation() {
    echo "[E2E] Testing Webhook validation"
    expect_rejected 'metadata.name must equal spec.nodeName' kubectl create --dry-run=server -f <(maintenance_manifest duplicate)
    expect_rejected 'already exists' kubectl create -f <(maintenance_manifest "$worker")
    expect_rejected "updating spec.NodeName isn't allowed" kubectl patch "$baseline_nm" --dry-run=server \
        --type=merge -p "{\"spec\":{\"nodeName\":\"$cluster-worker2\"}}"
}

# Continuously probe admission across leader deletion and the rolling restart.
# Allow transient routing errors, but never accept an invalid request.
monitor_admission() {
    local last_ok=$SECONDS output
    while [[ ! -e $work/stop-admission ]]; do
        if output=$(kubectl --request-timeout=5s create --dry-run=server -f <(maintenance_manifest invalid "$fifth") 2>&1); then
            printf 'Invalid request was admitted: %s\n' "$output" >&2
            return 1
        fi
        if [[ $output == *'metadata.name must equal spec.nodeName'* ]] &&
            kubectl --request-timeout=5s create --dry-run=server -f <(maintenance_manifest "$fifth" "$fifth") >/dev/null; then
            last_ok=$SECONDS
        fi
        if (( SECONDS - last_ok >= 20 )); then
            printf 'No successful admission probe pair for at least 20s: %s\n' "$output" >&2
            return 1
        fi
        sleep 1
    done
}

start_admission_monitor() {
    echo "[E2E] Starting continuous admission probes"
    monitor_admission &
    admission_pid=$!
}

stop_admission_monitor() {
    local status=0
    if ! touch "$work/stop-admission"; then
        status=1
        kill "$admission_pid" 2>/dev/null || true
    fi
    wait "$admission_pid" || status=$?
    unset admission_pid
    return "$status"
}

all_webhook_endpoints_ready() {
    local endpoints
    endpoints=$(kubectl --request-timeout=5s -n "$ns" get endpointslices \
        -l kubernetes.io/service-name=kube-node-maintenance-webhook-service \
        -o 'jsonpath={range .items[*].endpoints[?(@.conditions.ready==true)]}{.targetRef.name}{"\n"}{end}' | sort) || return 1
    [[ $endpoints == "$1" ]]
}
