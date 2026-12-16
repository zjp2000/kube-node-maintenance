#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"

source "$SCRIPT_DIR/common.sh"
source "$SCRIPT_DIR/setup.sh"
source "$SCRIPT_DIR/maintenance.sh"
source "$SCRIPT_DIR/eviction.sh"
source "$SCRIPT_DIR/webhook.sh"
source "$SCRIPT_DIR/concurrency.sh"
source "$SCRIPT_DIR/ha.sh"

main() {
    trap cleanup EXIT
    init_context "$@"
    setup_cluster

    wait_for_initial_leader
    wait_for_webhook
    start_baseline_maintenance
    test_webhook_validation
    test_node_drift

    setup_exempt_pods
    test_late_bound_pod
    start_pdb_and_slow_pod_scenario

    start_admission_monitor
    test_leader_failover_during_maintenance
    unblock_pdb_eviction
    test_manager_rolling_restart
    stop_admission_monitor

    finish_slow_pod_scenario
    assert_exempt_pods_preserved
    finish_baseline_maintenance

    test_concurrent_maintenance
    test_manager_distribution
    test_leader_election
    test_manager_self_maintenance
    test_failover_during_cleanup

    echo '[E2E] All KNM E2E tests passed'
}

main "$@"
