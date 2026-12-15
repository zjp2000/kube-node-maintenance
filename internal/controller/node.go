package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/zjp2000/kube-node-maintenance/pkg/utils"
)

// mutate changes only the freshly read Node because it can run more than once.
func (r *NodeMaintenanceReconciler) patchNodeWithRetry(ctx context.Context, node *corev1.Node, mutate func(*corev1.Node) bool) (bool, error) {
	key, uid := client.ObjectKeyFromObject(node), node.UID
	patched := false
	err := retryPatchOnConflict(func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		latest := &corev1.Node{}
		if err := r.APIReader.Get(ctx, key, latest); err != nil {
			return err
		}
		if latest.UID != uid {
			return fmt.Errorf("node %q was replaced: expected UID %q, got %q", key.Name, uid, latest.UID)
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		before := latest.DeepCopy()
		modified := mutate(latest)
		if err := ctx.Err(); err != nil {
			return err
		}
		if modified {
			// A merge patch replaces the entire taint list.
			patch := client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})
			if err := r.Patch(ctx, latest, patch); err != nil {
				return err
			}
			patched = true
		}
		latest.DeepCopyInto(node)
		return nil
	})
	return patched, err
}

func (r *NodeMaintenanceReconciler) syncCordon(ctx context.Context, node *corev1.Node, want bool) error {
	patched, err := r.patchNodeWithRetry(ctx, node, func(latest *corev1.Node) bool {
		if latest.Spec.Unschedulable == want {
			return false
		}
		latest.Spec.Unschedulable = want
		return true
	})
	if err != nil {
		return err
	}
	if patched && !want {
		utils.NormalEvent(r.Recorder, node, utils.EventReasonUncordonNode, utils.EventMessageUncordonNode)
	}
	return nil
}
