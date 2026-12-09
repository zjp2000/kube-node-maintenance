/*
Copyright 2021.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Modified for kube-node-maintenance: adapted project imports and RBAC markers.
package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
	"github.com/zjp2000/kube-node-maintenance/pkg/lease"
	"github.com/zjp2000/kube-node-maintenance/pkg/utils"
)

const maintenanceCheckInterval = time.Minute

// NodeMaintenanceReconciler reconciles a NodeMaintenance object
type NodeMaintenanceReconciler struct {
	client.Client
	Scheme       *runtime.Scheme
	MgrConfig    *rest.Config
	LeaseManager lease.Manager
	Recorder     record.EventRecorder
}

// SetupWithManager sets up the controller with the Manager.
func (r *NodeMaintenanceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1beta1.NodeMaintenance{}).
		WithEventFilter(predicate.Funcs{UpdateFunc: maintenanceUpdateRequiresReconcile}).
		Complete(r)
}

func maintenanceUpdateRequiresReconcile(e event.UpdateEvent) bool {
	old, current := e.ObjectOld, e.ObjectNew
	// Don't let status writes or adding our own finalizer bypass the scheduled batch retry.
	return old.GetGeneration() != current.GetGeneration() ||
		!old.GetDeletionTimestamp().Equal(current.GetDeletionTimestamp()) ||
		(controllerutil.ContainsFinalizer(old, v1beta1.NodeMaintenanceFinalizer) &&
			!controllerutil.ContainsFinalizer(current, v1beta1.NodeMaintenanceFinalizer))
}

//+kubebuilder:rbac:groups=nodemaintenance.zjp2000.github.io,resources=nodemaintenances,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=nodemaintenance.zjp2000.github.io,resources=nodemaintenances/status,verbs=get;update;patch
//+kubebuilder:rbac:groups=nodemaintenance.zjp2000.github.io,resources=nodemaintenances/finalizers,verbs=update

// TODO check if all these are really needed!
//+kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;update;patch;watch
//+kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
//+kubebuilder:rbac:groups="",resources=pods/eviction,verbs=create
//+kubebuilder:rbac:groups="",resources=namespaces,verbs=get;create
//+kubebuilder:rbac:groups="apps",resources=deployments;daemonsets;replicasets;statefulsets,verbs=get;list;watch
//+kubebuilder:rbac:groups="coordination.k8s.io",resources=leases,verbs=get;list;update;patch;watch;create;delete
//+kubebuilder:rbac:groups="",resources=events,verbs=create;patch;update

// Reconcile brings the node into maintenance while its request exists and
// cleans up before removing the finalizer when the request is deleted.
func (r *NodeMaintenanceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	nm := &v1beta1.NodeMaintenance{}
	if err := r.Get(ctx, req.NamespacedName, nm); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	deleting := !nm.DeletionTimestamp.IsZero()
	if deleting {
		if !controllerutil.ContainsFinalizer(nm, v1beta1.NodeMaintenanceFinalizer) {
			return ctrl.Result{}, nil
		}
	} else if err := r.syncFinalizer(ctx, nm, true); err != nil {
		return ctrl.Result{}, err
	}

	manager, err := createDrainer(r.MgrConfig)
	if err != nil {
		return ctrl.Result{}, err
	}
	before := nm.Status.DeepCopy()
	if !deleting {
		if err := initMaintenanceStatus(ctx, nm, manager); err != nil {
			nm.Status.LastError = err.Error()
			if err := r.finishStatus(ctx, nm, before, nil); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: DrainErrorRequeueInterval}, nil
		}
		// Report the initial inventory before the first batch can block.
		if err := r.syncStatus(ctx, nm, before); err != nil {
			return ctrl.Result{}, err
		}
		nm.Status.DeepCopyInto(before)
	}

	nodes := manager.client.CoreV1().Nodes()
	node, err := nodes.Get(ctx, nm.Spec.NodeName, metav1.GetOptions{})
	if apiErrors.IsNotFound(err) && deleting {
		// No node to protect, but its Lease can still exist.
		node = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nm.Spec.NodeName}}
		return ctrl.Result{}, r.finishDeletion(ctx, nm, node)
	}
	if err != nil {
		return ctrl.Result{}, r.finishStatus(ctx, nm, before, recordNodeError(nm, err))
	}

	if err := r.acquireLease(ctx, node); err != nil {
		if leaseAlreadyHeld(err) {
			return ctrl.Result{RequeueAfter: LeaseAcquireRetryInterval}, nil
		}
		return ctrl.Result{}, r.finishStatus(ctx, nm, before, fmt.Errorf("acquire lease: %w", err))
	}

	result, err := r.runWithLeaseRenewal(ctx, node, func(workCtx context.Context) (ctrl.Result, error) {
		latest, err := nodes.Get(workCtx, node.Name, metav1.GetOptions{})
		if err != nil {
			if deleting && apiErrors.IsNotFound(err) {
				return ctrl.Result{}, nil
			}
			return ctrl.Result{}, recordNodeError(nm, err)
		}
		if latest.UID != node.UID {
			return ctrl.Result{}, fmt.Errorf("node %q was replaced while acquiring its lease", node.Name)
		}
		if deleting {
			return ctrl.Result{}, r.clearNodeMaintenance(workCtx, latest, nm.Status.OriginalScheduling)
		}
		return r.reconcileMaintenance(workCtx, nm, latest, manager, before)
	})
	if err := r.finishStatus(ctx, nm, before, err); err != nil {
		return ctrl.Result{}, err
	}
	if deleting {
		return ctrl.Result{}, r.finishDeletion(ctx, nm, node)
	}
	return result, nil
}

func recordNodeError(nm *v1beta1.NodeMaintenance, err error) error {
	if apiErrors.IsNotFound(err) {
		nm.Status.Phase = v1beta1.MaintenanceFailed
		nm.Status.LastError = err.Error()
		return nil
	}
	return err
}

func (r *NodeMaintenanceReconciler) finishStatus(ctx context.Context, nm *v1beta1.NodeMaintenance, before *v1beta1.NodeMaintenanceStatus, err error) error {
	if ctx.Err() != nil {
		if err != nil {
			return err
		}
		return ctx.Err()
	}
	if err != nil {
		nm.Status.LastError = err.Error()
	}
	if statusErr := r.syncStatus(ctx, nm, before); statusErr != nil {
		return errors.Join(err, statusErr)
	}
	return err
}

func (r *NodeMaintenanceReconciler) finishDeletion(ctx context.Context, nm *v1beta1.NodeMaintenance, node *corev1.Node) error {
	if err := r.releaseLease(ctx, node); err != nil {
		return err
	}
	return r.syncFinalizer(ctx, nm, false)
}

func (r *NodeMaintenanceReconciler) reconcileMaintenance(ctx context.Context, nm *v1beta1.NodeMaintenance, node *corev1.Node, manager *DrainManager, before *v1beta1.NodeMaintenanceStatus) (ctrl.Result, error) {
	if nm.Status.OriginalScheduling == v1beta1.SchedulingPending {
		nm.Status.OriginalScheduling = v1beta1.SchedulingUncordoned
		if node.Spec.Unschedulable {
			nm.Status.OriginalScheduling = v1beta1.SchedulingCordoned
		}
		// Persist the snapshot before making any changes to the node.
		if err := r.syncStatus(ctx, nm, before); err != nil {
			nm.Status.OriginalScheduling = v1beta1.SchedulingPending
			return ctrl.Result{}, fmt.Errorf("save original scheduling state: %w", err)
		}
		nm.Status.DeepCopyInto(before)
	}

	if err := r.syncTaints(ctx, node, true, nodeUnschedulableTaint, drainTaint); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.syncCordon(ctx, node, true); err != nil {
		return ctrl.Result{}, err
	}
	return reconcileDrain(ctx, nm, manager)
}

func createDrainer(mgrConfig *rest.Config) (*DrainManager, error) {
	cs, err := kubernetes.NewForConfig(mgrConfig)
	if err != nil {
		return nil, err
	}
	return NewDrainManager(cs, DrainConfig{
		BatchSize:          DefaultDrainBatchSize,
		BatchTimeout:       DefaultDrainBatchTimeout,
		EvictionRetryDelay: DefaultEvictionRetryDelay,
	})
}

func (r *NodeMaintenanceReconciler) syncFinalizer(ctx context.Context, nm *v1beta1.NodeMaintenance, want bool) error {
	if want {
		if !controllerutil.AddFinalizer(nm, v1beta1.NodeMaintenanceFinalizer) {
			return nil
		}
	} else if !controllerutil.RemoveFinalizer(nm, v1beta1.NodeMaintenanceFinalizer) {
		return nil
	}
	if err := r.Update(ctx, nm); err != nil {
		return err
	}
	if want {
		utils.NormalEvent(r.Recorder, nm, utils.EventReasonBeginMaintenance, utils.EventMessageBeginMaintenance)
	} else {
		utils.NormalEvent(r.Recorder, nm, utils.EventReasonRemovedMaintenance, utils.EventMessageRemovedMaintenance)
	}
	return nil
}

func (r *NodeMaintenanceReconciler) syncCordon(ctx context.Context, node *corev1.Node, want bool) error {
	if node.Spec.Unschedulable == want {
		return nil
	}
	patch := client.MergeFromWithOptions(node.DeepCopy(), client.MergeFromWithOptimisticLock{})
	node.Spec.Unschedulable = want
	if err := r.Patch(ctx, node, patch); err != nil {
		return err
	}
	if !want {
		utils.NormalEvent(r.Recorder, node, utils.EventReasonUncordonNode, utils.EventMessageUncordonNode)
	}
	return nil
}

// clearNodeMaintenance restores scheduling only when the original state is known.
func (r *NodeMaintenanceReconciler) clearNodeMaintenance(ctx context.Context, node *corev1.Node, original v1beta1.SchedulingState) error {
	taints := []corev1.Taint{drainTaint}
	switch original {
	case v1beta1.SchedulingCordoned:
		if err := r.syncCordon(ctx, node, true); err != nil {
			return err
		}
	case v1beta1.SchedulingUncordoned:
		// Uncordon first so the node controller doesn't re-add the unschedulable taint.
		if err := r.syncCordon(ctx, node, false); err != nil {
			return err
		}
		taints = append(taints, nodeUnschedulableTaint)
	}
	return r.syncTaints(ctx, node, false, taints...)
}

func initMaintenanceStatus(ctx context.Context, nm *v1beta1.NodeMaintenance, manager *DrainManager) error {
	if nm.Status.Phase != "" {
		return nil
	}
	pending, err := manager.ListPodsForDeletion(ctx, nm.Spec.NodeName)
	if err != nil {
		return err
	}
	pods, err := manager.client.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", nm.Spec.NodeName).String(),
	})
	if err != nil {
		return err
	}

	nm.Status.Phase = v1beta1.MaintenanceRunning
	nm.Status.OriginalScheduling = v1beta1.SchedulingPending
	pendingPods := sortedDrainPods(pending)
	nm.Status.PendingPods = GetPodNameList(pendingPods)
	nm.Status.PendingPodsRefs = GetPodRefList(pendingPods)
	nm.Status.EvictionPods = len(pendingPods)
	nm.Status.TotalPods = len(pods.Items)
	return nil
}

func reconcileDrain(ctx context.Context, nm *v1beta1.NodeMaintenance, manager *DrainManager) (ctrl.Result, error) {
	result, err := manager.DrainNextBatch(ctx, nm.Spec.NodeName)
	if ctx.Err() != nil {
		return ctrl.Result{}, ctx.Err()
	}
	if nm.Status.Phase != v1beta1.MaintenanceSucceeded {
		nm.Status.Phase = v1beta1.MaintenanceRunning
	}
	updateDrainProgress(&nm.Status, result)
	if err != nil {
		nm.Status.LastError = err.Error()
		return ctrl.Result{RequeueAfter: DrainErrorRequeueInterval}, nil
	}
	nm.Status.LastError = ""
	if !result.Completed {
		return ctrl.Result{RequeueAfter: DrainBatchRequeueInterval}, nil
	}
	nm.Status.Phase = v1beta1.MaintenanceSucceeded
	nm.Status.DrainProgress = 100
	return ctrl.Result{RequeueAfter: maintenanceCheckInterval}, nil
}

func updateDrainProgress(status *v1beta1.NodeMaintenanceStatus, result DrainResult) {
	if !result.PendingKnown {
		return
	}
	status.PendingPods = GetPodNameList(result.PendingPods)
	status.PendingPodsRefs = GetPodRefList(result.PendingPods)
	if status.Phase == v1beta1.MaintenanceSucceeded {
		status.DrainProgress = 100
	} else {
		status.DrainProgress = 0
		if status.EvictionPods > 0 {
			progress := (status.EvictionPods - len(result.PendingPods)) * 100 / status.EvictionPods
			status.DrainProgress = min(100, max(0, progress))
		}
	}
}

func (r *NodeMaintenanceReconciler) syncStatus(ctx context.Context, nm *v1beta1.NodeMaintenance, before *v1beta1.NodeMaintenanceStatus) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if equality.Semantic.DeepEqual(*before, nm.Status) {
		return nil
	}
	nm.Status.LastUpdate = metav1.Now()
	// Reject outdated CRDs instead of silently dropping the scheduling snapshot.
	if err := r.Status().Update(ctx, nm, client.FieldValidation(metav1.FieldValidationStrict)); err != nil {
		return err
	}
	if before.Phase != nm.Status.Phase {
		switch nm.Status.Phase {
		case v1beta1.MaintenanceSucceeded:
			utils.NormalEvent(r.Recorder, nm, utils.EventReasonSucceedMaintenance, utils.EventMessageSucceedMaintenance)
		case v1beta1.MaintenanceFailed:
			utils.WarningEvent(r.Recorder, nm, utils.EventReasonFailedMaintenance, utils.EventMessageFailedMaintenance)
		}
	}
	return nil
}
