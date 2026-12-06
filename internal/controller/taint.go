package controller

import (
	"context"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	drainTaintKey             = "nodemaintenance.zjp2000.github.io/drain"
	nodeUnschedulableTaintKey = "node.kubernetes.io/unschedulable"
)

var drainTaint = corev1.Taint{Key: drainTaintKey, Effect: corev1.TaintEffectNoSchedule}
var nodeUnschedulableTaint = corev1.Taint{Key: nodeUnschedulableTaintKey, Effect: corev1.TaintEffectNoSchedule}
var maintenanceTaints = []corev1.Taint{nodeUnschedulableTaint, drainTaint}

func (r *NodeMaintenanceReconciler) syncTaint(ctx context.Context, node *corev1.Node, want bool) error {
	taints := slices.Clone(node.Spec.Taints)
	for _, taint := range maintenanceTaints {
		matches := func(existing corev1.Taint) bool { return taint.MatchTaint(&existing) }
		if want {
			if !slices.ContainsFunc(taints, matches) {
				taints = append(taints, taint)
			}
		} else {
			taints = slices.DeleteFunc(taints, matches)
		}
	}
	if len(taints) == len(node.Spec.Taints) {
		return nil
	}
	// A merge patch replaces the taint list; require the version we read.
	patch := client.MergeFromWithOptions(node.DeepCopy(), client.MergeFromWithOptimisticLock{})
	node.Spec.Taints = taints
	return r.Patch(ctx, node, patch)
}
