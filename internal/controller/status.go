package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
	"github.com/zjp2000/kube-node-maintenance/pkg/utils"
)

const (
	reasonInitializing         = "Initializing"
	reasonDraining             = "Draining"
	reasonEvictionBlocked      = "EvictionBlocked"
	reasonDrainError           = "DrainError"
	reasonMaintenanceActive    = "MaintenanceActive"
	reasonNodeNotFound         = "NodeNotFound"
	reasonInitializationFailed = "InitializationFailed"
	reasonReconcileError       = "ReconcileError"
	reasonLeaseLost            = "LeaseLost"

	messageMaintenanceActive = "Node is cordoned and all evictable pods have been evicted."
)

func readyCondition(status *v1beta1.NodeMaintenanceStatus) *metav1.Condition {
	return meta.FindStatusCondition(status.Conditions, v1beta1.NodeMaintenanceReadyCondition)
}

func setReadyCondition(nm *v1beta1.NodeMaintenance, status metav1.ConditionStatus, reason, message string) {
	// Combined API errors can exceed the Condition schema's message limit.
	const maxMessage = 32768
	if len(message) > maxMessage {
		message = strings.ToValidUTF8(message[:maxMessage-3], "") + "..."
	}
	meta.SetStatusCondition(&nm.Status.Conditions, metav1.Condition{
		Type:               v1beta1.NodeMaintenanceReadyCondition,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: nm.Generation,
	})
}

func initMaintenanceStatus(ctx context.Context, nm *v1beta1.NodeMaintenance, manager *DrainManager) error {
	if ready := readyCondition(&nm.Status); ready != nil && ready.Reason != reasonInitializationFailed {
		return nil
	}
	pending, err := manager.ListPodsForDeletion(ctx, nm.Spec.NodeName)
	if err != nil {
		setReadyCondition(nm, metav1.ConditionUnknown, reasonInitializationFailed, err.Error())
		return err
	}
	updatePendingEvictions(&nm.Status, DrainResult{PendingKnown: true, PendingPods: pending.Pods()})
	setReadyCondition(nm, metav1.ConditionUnknown, reasonInitializing, "Initializing node maintenance.")
	return nil
}

func (r *NodeMaintenanceReconciler) ensureOriginalScheduling(ctx context.Context, nm *v1beta1.NodeMaintenance, node *corev1.Node, before *v1beta1.NodeMaintenanceStatus) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	switch nm.Status.OriginalScheduling {
	case v1beta1.SchedulingCordoned, v1beta1.SchedulingUncordoned:
		return nil
	case "":
		// The snapshot has not been persisted.
	default:
		return fmt.Errorf("invalid original scheduling state: %q", nm.Status.OriginalScheduling)
	}

	previousStatus := nm.Status.DeepCopy()
	nm.Status.OriginalScheduling = v1beta1.SchedulingUncordoned
	if node.Spec.Unschedulable {
		nm.Status.OriginalScheduling = v1beta1.SchedulingCordoned
	}
	if err := r.syncStatus(ctx, nm, before); err != nil {
		// Prevent finish from saving an unconfirmed snapshot.
		previousStatus.DeepCopyInto(&nm.Status)
		return fmt.Errorf("save original scheduling state: %w", err)
	}
	nm.Status.DeepCopyInto(before)
	return nil
}

func updatePendingEvictions(status *v1beta1.NodeMaintenanceStatus, result DrainResult) {
	if !result.PendingKnown {
		return
	}
	refs := GetPodRefList(result.PendingPods)
	slices.SortFunc(refs, func(a, b v1beta1.PodReference) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})
	status.PendingEvictions = refs
}

func applyMaintenanceObservation(nm *v1beta1.NodeMaintenance, result DrainResult, drainAttempted bool, err error) {
	var lost leaseRenewalError
	var missing nodeNotFoundError
	switch {
	case errors.As(err, &lost):
		setReadyCondition(nm, metav1.ConditionUnknown, reasonLeaseLost, err.Error())
		return
	case errors.As(err, &missing):
		setReadyCondition(nm, metav1.ConditionFalse, reasonNodeNotFound, err.Error())
		return
	case !drainAttempted:
		if err != nil {
			setReadyCondition(nm, metav1.ConditionUnknown, reasonReconcileError, err.Error())
		}
		return
	}

	updatePendingEvictions(&nm.Status, result)
	var blocked evictionBlockedError
	switch {
	case result.PendingKnown && len(result.PendingPods) > 0:
		switch {
		case errors.As(err, &blocked):
			setReadyCondition(nm, metav1.ConditionFalse, reasonEvictionBlocked, blocked.Error())
		case err != nil:
			setReadyCondition(nm, metav1.ConditionFalse, reasonDrainError, err.Error())
		default:
			setReadyCondition(nm, metav1.ConditionFalse, reasonDraining, "Evicting the remaining pods.")
		}
	case err != nil:
		setReadyCondition(nm, metav1.ConditionUnknown, reasonDrainError, err.Error())
	case result.PendingKnown && result.Completed:
		setReadyCondition(nm, metav1.ConditionTrue, reasonMaintenanceActive, messageMaintenanceActive)
	default:
		setReadyCondition(nm, metav1.ConditionUnknown, reasonDrainError, "Drain did not confirm that all evictable pods are gone.")
	}
}

func (r *NodeMaintenanceReconciler) syncStatus(ctx context.Context, nm *v1beta1.NodeMaintenance, before *v1beta1.NodeMaintenanceStatus) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if equality.Semantic.DeepEqual(*before, nm.Status) {
		return nil
	}
	// Reject outdated CRDs instead of silently dropping the scheduling snapshot.
	if err := r.Status().Update(ctx, nm, client.FieldValidation(metav1.FieldValidationStrict)); err != nil {
		return err
	}
	previous, current := readyCondition(before), readyCondition(&nm.Status)
	if current == nil || (previous != nil && previous.Status == current.Status && previous.Reason == current.Reason) {
		return nil
	}
	switch {
	case current.Status == metav1.ConditionTrue && (previous == nil || previous.Status != metav1.ConditionTrue):
		utils.NormalEvent(r.Recorder, nm, utils.EventReasonMaintenanceReady, current.Message)
	case current.Reason == reasonNodeNotFound || current.Reason == reasonEvictionBlocked:
		utils.WarningEvent(r.Recorder, nm, utils.EventReasonMaintenanceBlocked, current.Message)
	}
	return nil
}
