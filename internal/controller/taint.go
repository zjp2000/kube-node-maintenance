package controller

import (
	"context"
	"slices"

	corev1 "k8s.io/api/core/v1"
)

const (
	drainTaintKey             = "nodemaintenance.zjp2000.github.io/drain"
	nodeUnschedulableTaintKey = "node.kubernetes.io/unschedulable"
)

var drainTaint = corev1.Taint{Key: drainTaintKey, Effect: corev1.TaintEffectNoSchedule}
var nodeUnschedulableTaint = corev1.Taint{Key: nodeUnschedulableTaintKey, Effect: corev1.TaintEffectNoSchedule}

func (r *NodeMaintenanceReconciler) syncTaints(ctx context.Context, node *corev1.Node, want bool, targets ...corev1.Taint) error {
	_, err := r.patchNodeWithRetry(ctx, node, func(latest *corev1.Node) bool {
		taints := slices.Clone(latest.Spec.Taints)
		for _, taint := range targets {
			matches := func(existing corev1.Taint) bool { return taint.MatchTaint(&existing) }
			if want {
				if !slices.ContainsFunc(taints, matches) {
					taints = append(taints, taint)
				}
			} else {
				taints = slices.DeleteFunc(taints, matches)
			}
		}
		if len(taints) == len(latest.Spec.Taints) {
			return false
		}
		latest.Spec.Taints = taints
		return true
	})
	return err
}
