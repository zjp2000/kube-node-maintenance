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
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
	"github.com/zjp2000/kube-node-maintenance/pkg/utils"
)

const (
	reasonDraining          = "Draining"
	reasonEvictionBlocked   = "EvictionBlocked"
	reasonMaintenanceActive = "MaintenanceActive"
	reasonNodeNotFound      = "NodeNotFound"
	reasonReconcileError    = "ReconcileError"
	reasonLeaseLost         = "LeaseLost"

	messageMaintenanceActive = "Node is cordoned and all evictable pods have been removed."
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

var errSnapshotConflict = errors.New("original scheduling status conflict")

func (r *NodeMaintenanceReconciler) ensureOriginalScheduling(ctx context.Context, nm *v1beta1.NodeMaintenance, node *corev1.Node) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	switch nm.Status.OriginalScheduling {
	case v1beta1.SchedulingCordoned, v1beta1.SchedulingUncordoned:
		return nil
	case "":
	default:
		return fmt.Errorf("invalid original scheduling state: %q", nm.Status.OriginalScheduling)
	}

	// Keep an unconfirmed snapshot out of the later observation write.
	snapshot := nm.DeepCopy()
	snapshot.Status.OriginalScheduling = v1beta1.SchedulingUncordoned
	if node.Spec.Unschedulable {
		snapshot.Status.OriginalScheduling = v1beta1.SchedulingCordoned
	}
	if err := r.syncStatus(ctx, snapshot, &nm.Status); err != nil {
		if apiErrors.IsConflict(err) {
			return fmt.Errorf("%w: %w", errSnapshotConflict, err)
		}
		return fmt.Errorf("save original scheduling state: %w", err)
	}
	*nm = *snapshot
	return nil
}

func sortedPodRefs(pods []corev1.Pod) []v1beta1.PodReference {
	refs := GetPodRefList(pods)
	slices.SortFunc(refs, func(a, b v1beta1.PodReference) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name), cmp.Compare(a.UID, b.UID))
	})
	return refs
}

func (r *NodeMaintenanceReconciler) updateMaintenanceObservation(ctx context.Context, nm *v1beta1.NodeMaintenance, result *DrainResult, err error) error {
	before := nm.Status.DeepCopy()
	applyMaintenanceObservation(nm, result, err)
	return r.syncStatus(ctx, nm, before)
}

func applyMaintenanceObservation(nm *v1beta1.NodeMaintenance, result *DrainResult, err error) {
	if result != nil {
		nm.Status.PendingEvictions = sortedPodRefs(result.PendingPods)
		nm.Status.TerminatingPods = sortedPodRefs(result.TerminatingPods)
		nm.Status.BlockedEvictions = sortedPodRefs(result.BlockedPods)
	}
	var lost leaseRenewalError
	var missing nodeNotFoundError
	switch {
	case errors.As(err, &lost):
		setReadyCondition(nm, metav1.ConditionUnknown, reasonLeaseLost, err.Error())
	case errors.As(err, &missing):
		setReadyCondition(nm, metav1.ConditionFalse, reasonNodeNotFound, err.Error())
	case err != nil:
		setReadyCondition(nm, metav1.ConditionUnknown, reasonReconcileError, err.Error())
	case result == nil:
		setReadyCondition(nm, metav1.ConditionUnknown, reasonReconcileError, "Pod inventory is unavailable.")
	case result.Completed():
		setReadyCondition(nm, metav1.ConditionTrue, reasonMaintenanceActive, messageMaintenanceActive)
	default:
		message := fmt.Sprintf("%d pending, %d terminating, %d blocked.", len(result.PendingPods), len(result.TerminatingPods), len(result.BlockedPods))
		reason := reasonDraining
		if len(result.BlockedPods) > 0 {
			reason = reasonEvictionBlocked
		}
		setReadyCondition(nm, metav1.ConditionFalse, reason, message)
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
