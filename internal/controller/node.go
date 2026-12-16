package controller

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
	"github.com/zjp2000/kube-node-maintenance/pkg/utils"
)

const drainTaintKey = "nodemaintenance.zjp2000.github.io/drain"

var drainTaint = corev1.Taint{Key: drainTaintKey, Effect: corev1.TaintEffectNoSchedule}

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

func (r *NodeMaintenanceReconciler) syncNodeMaintenance(ctx context.Context, node *corev1.Node, enabled bool, original v1beta1.SchedulingState) error {
	cordoned := enabled
	if !enabled {
		switch original {
		case "":
			return nil
		case v1beta1.SchedulingCordoned:
			cordoned = true
		case v1beta1.SchedulingUncordoned:
			cordoned = false
		default:
			return fmt.Errorf("invalid original scheduling state: %q", original)
		}
	}

	var uncordoned bool
	patched, err := r.patchNodeWithRetry(ctx, node, func(latest *corev1.Node) bool {
		changed := latest.Spec.Unschedulable != cordoned
		uncordoned = changed && !cordoned
		latest.Spec.Unschedulable = cordoned
		matches := func(taint corev1.Taint) bool { return drainTaint.MatchTaint(&taint) }
		hasTaint := slices.ContainsFunc(latest.Spec.Taints, matches)
		if enabled && !hasTaint {
			latest.Spec.Taints = append(latest.Spec.Taints, drainTaint)
		} else if !enabled && hasTaint {
			latest.Spec.Taints = slices.DeleteFunc(latest.Spec.Taints, matches)
		}
		return changed || enabled != hasTaint
	})
	if err == nil && patched && uncordoned {
		utils.NormalEvent(r.Recorder, node, utils.EventReasonUncordonNode, utils.EventMessageUncordonNode)
	}
	return err
}

type nodeNotFoundError struct{ error }

func observeNodeGetError(err error) error {
	if apiErrors.IsNotFound(err) {
		return nodeNotFoundError{err}
	}
	return err
}

func (r *NodeMaintenanceReconciler) readLeasedNode(ctx context.Context, node *corev1.Node) (*corev1.Node, error) {
	latest := &corev1.Node{}
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(node), latest); err != nil {
		return nil, err
	}
	if latest.UID != node.UID {
		return nil, fmt.Errorf("node %q was replaced while acquiring its lease", node.Name)
	}
	return latest, nil
}
