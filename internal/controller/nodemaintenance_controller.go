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
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

	before := nm.Status.DeepCopy()
	var drain DrainResult
	finish := func(result ctrl.Result, err error) (ctrl.Result, error) {
		var missing nodeNotFoundError
		nodeMissing := errors.As(err, &missing)
		if ctxErr := ctx.Err(); ctxErr != nil {
			if err != nil && !nodeMissing {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, ctxErr
		}
		// Only an attempted drain schedules a requeue here. Lease contention bypasses finish.
		drainAttempted := result.RequeueAfter > 0
		applyMaintenanceObservation(nm, drain, drainAttempted, err)
		if drainAttempted || nodeMissing {
			err = nil // Preserve scheduled drain retries and the terminal missing-node behavior.
		}
		if statusErr := r.syncStatus(ctx, nm, before); statusErr != nil {
			return ctrl.Result{}, errors.Join(err, statusErr)
		}
		return result, err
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
		return finish(ctrl.Result{}, err)
	}
	if !deleting {
		initErr := initMaintenanceStatus(ctx, nm, manager)
		// Report the initial inventory before the first batch can block.
		if err := r.syncStatus(ctx, nm, before); err != nil {
			return ctrl.Result{}, err
		}
		if initErr != nil {
			return ctrl.Result{RequeueAfter: DrainErrorRequeueInterval}, nil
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
		return finish(ctrl.Result{}, observeNodeGetError(err))
	}

	if err := r.acquireLease(ctx, node); err != nil {
		if leaseAlreadyHeld(err) {
			return ctrl.Result{RequeueAfter: LeaseAcquireRetryInterval}, nil
		}
		return finish(ctrl.Result{}, fmt.Errorf("acquire lease: %w", err))
	}

	result, err := r.runWithLeaseRenewal(ctx, node, func(workCtx context.Context) (ctrl.Result, error) {
		latest, err := nodes.Get(workCtx, node.Name, metav1.GetOptions{})
		if err != nil {
			if deleting && apiErrors.IsNotFound(err) {
				return ctrl.Result{}, nil
			}
			return ctrl.Result{}, observeNodeGetError(err)
		}
		if latest.UID != node.UID {
			return ctrl.Result{}, fmt.Errorf("node %q was replaced while acquiring its lease", node.Name)
		}
		if deleting {
			return ctrl.Result{}, r.clearNodeMaintenance(workCtx, latest, nm.Status.OriginalScheduling)
		}
		var next ctrl.Result
		next, drain, err = r.reconcileMaintenance(workCtx, ctx, nm, latest, manager, before)
		return next, err
	})
	result, err = finish(result, err)
	if err != nil {
		return ctrl.Result{}, err
	}
	if deleting {
		return ctrl.Result{}, r.finishDeletion(ctx, nm, node)
	}
	return result, nil
}

type nodeNotFoundError struct{ error }

func observeNodeGetError(err error) error {
	if apiErrors.IsNotFound(err) {
		return nodeNotFoundError{err}
	}
	return err
}

func (r *NodeMaintenanceReconciler) finishDeletion(ctx context.Context, nm *v1beta1.NodeMaintenance, node *corev1.Node) error {
	if err := r.releaseLease(ctx, node); err != nil {
		return err
	}
	return r.syncFinalizer(ctx, nm, false)
}

func (r *NodeMaintenanceReconciler) reconcileMaintenance(ctx, statusCtx context.Context, nm *v1beta1.NodeMaintenance, node *corev1.Node, manager *DrainManager, before *v1beta1.NodeMaintenanceStatus) (ctrl.Result, DrainResult, error) {
	if err := ctx.Err(); err != nil {
		return ctrl.Result{}, DrainResult{}, err
	}
	if nm.Status.OriginalScheduling == v1beta1.SchedulingPending {
		nm.Status.OriginalScheduling = v1beta1.SchedulingUncordoned
		if node.Spec.Unschedulable {
			nm.Status.OriginalScheduling = v1beta1.SchedulingCordoned
		}
		// Persist the snapshot before making any changes to the node.
		if err := r.syncStatus(statusCtx, nm, before); err != nil {
			nm.Status.OriginalScheduling = v1beta1.SchedulingPending
			return ctrl.Result{}, DrainResult{}, fmt.Errorf("save original scheduling state: %w", err)
		}
		nm.Status.DeepCopyInto(before)
	}

	if err := r.syncTaints(ctx, node, true, nodeUnschedulableTaint, drainTaint); err != nil {
		return ctrl.Result{}, DrainResult{}, err
	}
	if err := r.syncCordon(ctx, node, true); err != nil {
		return ctrl.Result{}, DrainResult{}, err
	}
	return reconcileDrain(ctx, manager, node.Name, func(pods []corev1.Pod) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(nm.Status.Conditions, v1beta1.NodeMaintenanceReadyCondition) {
			return nil
		}
		// Publish the newly discovered work even if this batch evicts all of it.
		applyMaintenanceObservation(nm, DrainResult{PendingKnown: true, PendingPods: pods}, true, nil)
		if err := r.syncStatus(statusCtx, nm, before); err != nil {
			before.DeepCopyInto(&nm.Status)
			return err
		}
		nm.Status.DeepCopyInto(before)
		return nil
	})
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
		// Record eligibility with the finalizer so a failed first Status write cannot make a new CR look legacy.
		if nm.Status.OriginalScheduling == "" && readyCondition(&nm.Status) == nil {
			if nm.Annotations == nil {
				nm.Annotations = make(map[string]string)
			}
			nm.Annotations[initializeSchedulingAnnotation] = "true"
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

func reconcileDrain(ctx context.Context, manager *DrainManager, nodeName string, onPending func([]corev1.Pod) error) (ctrl.Result, DrainResult, error) {
	var observeErr error
	result, err := manager.drainNextBatch(ctx, nodeName, func(pods []corev1.Pod) error {
		observeErr = onPending(pods)
		return observeErr
	})
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctrl.Result{}, result, ctxErr
	}
	if observeErr != nil {
		return ctrl.Result{}, DrainResult{}, observeErr
	}
	if err != nil {
		return ctrl.Result{RequeueAfter: DrainErrorRequeueInterval}, result, err
	}
	if !result.Completed {
		return ctrl.Result{RequeueAfter: DrainBatchRequeueInterval}, result, nil
	}
	return ctrl.Result{RequeueAfter: maintenanceCheckInterval}, result, nil
}
