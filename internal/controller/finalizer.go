package controller

import (
	"context"
	"fmt"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
	"github.com/zjp2000/kube-node-maintenance/pkg/utils"
)

func (r *NodeMaintenanceReconciler) ensureFinalizer(ctx context.Context, nm *v1beta1.NodeMaintenance) error {
	if !nm.DeletionTimestamp.IsZero() {
		return fmt.Errorf("NodeMaintenance %q is being deleted", nm.Name)
	}
	if controllerutil.ContainsFinalizer(nm, v1beta1.NodeMaintenanceFinalizer) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	next := nm.DeepCopy()
	controllerutil.AddFinalizer(next, v1beta1.NodeMaintenanceFinalizer)
	patch := client.MergeFromWithOptions(nm, client.MergeFromWithOptimisticLock{})
	if err := r.Patch(ctx, next, patch); err != nil {
		return err
	}
	*nm = *next
	utils.NormalEvent(r.Recorder, nm, utils.EventReasonBeginMaintenance, utils.EventMessageBeginMaintenance)
	return nil
}

func (r *NodeMaintenanceReconciler) removeFinalizer(ctx context.Context, nm *v1beta1.NodeMaintenance) error {
	if nm.DeletionTimestamp.IsZero() {
		return fmt.Errorf("NodeMaintenance %q is not being deleted", nm.Name)
	}
	if !controllerutil.ContainsFinalizer(nm, v1beta1.NodeMaintenanceFinalizer) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	next := nm.DeepCopy()
	controllerutil.RemoveFinalizer(next, v1beta1.NodeMaintenanceFinalizer)
	patch := client.MergeFromWithOptions(nm, client.MergeFromWithOptimisticLock{})
	if err := r.Patch(ctx, next, patch); err != nil {
		return client.IgnoreNotFound(err)
	}
	*nm = *next
	utils.NormalEvent(r.Recorder, nm, utils.EventReasonRemovedMaintenance, utils.EventMessageRemovedMaintenance)
	return nil
}
