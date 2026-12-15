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

func initMaintenanceStatus(nm *v1beta1.NodeMaintenance) {
	if ready := readyCondition(&nm.Status); ready == nil || ready.Reason == reasonInitializationFailed {
		setReadyCondition(nm, metav1.ConditionUnknown, reasonInitializing, "Initializing node maintenance.")
	}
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

func updateDrainInventory(status *v1beta1.NodeMaintenanceStatus, result DrainResult) {
	if !result.HasInventory {
		return
	}
	status.PendingEvictions = sortedPodRefs(result.PendingPods)
	status.TerminatingPods = sortedPodRefs(result.TerminatingPods)
	status.BlockedEvictions = sortedPodRefs(result.BlockedPods)
}

func sortedPodRefs(pods []corev1.Pod) []v1beta1.PodReference {
	refs := GetPodRefList(pods)
	slices.SortFunc(refs, func(a, b v1beta1.PodReference) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name), cmp.Compare(a.UID, b.UID))
	})
	return refs
}

func applyMaintenanceObservation(nm *v1beta1.NodeMaintenance, result DrainResult, err error) {
	var lost leaseRenewalError
	var missing nodeNotFoundError
	switch {
	case errors.As(err, &lost):
		setReadyCondition(nm, metav1.ConditionUnknown, reasonLeaseLost, err.Error())
		return
	case errors.As(err, &missing):
		setReadyCondition(nm, metav1.ConditionFalse, reasonNodeNotFound, err.Error())
		return
	case err != nil:
		setReadyCondition(nm, metav1.ConditionUnknown, reasonReconcileError, err.Error())
		return
	case !result.Started:
		return
	}

	updateDrainInventory(&nm.Status, result)
	message := fmt.Sprintf("%d pending, %d terminating, %d blocked.",
		len(nm.Status.PendingEvictions), len(nm.Status.TerminatingPods), len(nm.Status.BlockedEvictions))
	switch {
	case !result.InventoryKnown:
		if result.InventoryErr != nil {
			message += " Observation failed: " + result.InventoryErr.Error()
		}
		setReadyCondition(nm, metav1.ConditionUnknown, reasonDrainError, message)
	case result.DispatchErr != nil:
		setReadyCondition(nm, metav1.ConditionUnknown, reasonDrainError, message+" "+result.DispatchErr.Error())
	case result.Completed:
		setReadyCondition(nm, metav1.ConditionTrue, reasonMaintenanceActive, messageMaintenanceActive)
	case result.BlockedErr != nil:
		setReadyCondition(nm, metav1.ConditionFalse, reasonEvictionBlocked, message+" "+result.BlockedErr.Error())
	case result.AttemptErr != nil:
		setReadyCondition(nm, metav1.ConditionFalse, reasonDrainError, message+" "+result.AttemptErr.Error())
	default:
		setReadyCondition(nm, metav1.ConditionFalse, reasonDraining, message)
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
