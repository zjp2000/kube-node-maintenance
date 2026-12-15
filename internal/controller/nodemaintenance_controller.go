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
	"net/http"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	runtimecontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
	"github.com/zjp2000/kube-node-maintenance/pkg/lease"
	"github.com/zjp2000/kube-node-maintenance/pkg/utils"
)

const maintenanceCheckInterval = time.Minute

// NodeMaintenanceReconciler reconciles a NodeMaintenance object
type NodeMaintenanceReconciler struct {
	client.Client
	APIReader      client.Reader
	Scheme         *runtime.Scheme
	MgrConfig      *rest.Config
	LeaseManager   lease.Manager
	Recorder       record.EventRecorder
	DrainBatchSize int
	schedules      drainSchedules
}

// SetupWithManager sets up the controller with the Manager.
func (r *NodeMaintenanceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1beta1.NodeMaintenance{}, builder.WithPredicates(predicate.Funcs{UpdateFunc: maintenanceUpdateRequiresReconcile})).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.mapPodToMaintenance), builder.WithPredicates(podWatchPredicate())).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.mapNodeToMaintenance), builder.WithPredicates(nodeWatchPredicate())).
		WithOptions(runtimecontroller.Options{MaxConcurrentReconciles: 4}).
		Complete(r)
}

func maintenanceUpdateRequiresReconcile(e event.UpdateEvent) bool {
	old, current := e.ObjectOld, e.ObjectNew
	// Status writes and adding our own finalizer do not signal new work.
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
		if apiErrors.IsNotFound(err) {
			r.schedules.forget(req.Name)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	deleting := !nm.DeletionTimestamp.IsZero()
	if deleting {
		r.schedules.forget(req.Name)
		// A stale cache can miss the scheduling snapshot or still refer to a deleted CR.
		latest := &v1beta1.NodeMaintenance{}
		if err := r.APIReader.Get(ctx, req.NamespacedName, latest); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		if latest.UID != nm.UID || !controllerutil.ContainsFinalizer(latest, v1beta1.NodeMaintenanceFinalizer) {
			return ctrl.Result{}, nil
		}
		nm = latest
		if nm.Status.OriginalScheduling == "" {
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nm.Spec.NodeName}}
			return ctrl.Result{}, r.finishDeletion(ctx, nm, node)
		}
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
		if errors.Is(err, errMaintenanceInactive) {
			return ctrl.Result{RequeueAfter: DrainBatchRequeueInterval}, nil
		}
		applyMaintenanceObservation(nm, drain, err)
		if nodeMissing {
			r.schedules.forget(req.Name)
			err = nil // Preserve the terminal missing-node behavior.
		}
		if statusErr := r.syncStatus(ctx, nm, before); statusErr != nil {
			return ctrl.Result{}, errors.Join(err, statusErr)
		}
		return result, err
	}

	manager, err := createDrainer(r.MgrConfig, r.DrainBatchSize)
	if err != nil {
		return finish(ctrl.Result{}, err)
	}
	if !deleting {
		initMaintenanceStatus(nm)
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
		return finish(ctrl.Result{}, observeNodeGetError(err))
	}

	if !deleting {
		// Persist the finalizer before acquiring a Lease that deletion may need to release.
		if err := r.syncFinalizer(ctx, nm, true); err != nil {
			return ctrl.Result{}, err
		}
	}
	if err := r.acquireLease(ctx, node); err != nil {
		if leaseAlreadyHeld(err) || apiErrors.IsAlreadyExists(err) {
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
			r.schedules.forget(req.Name)
			return ctrl.Result{}, fmt.Errorf("node %q was replaced while acquiring its lease", node.Name)
		}
		if deleting {
			return ctrl.Result{}, r.clearNodeMaintenance(workCtx, latest, nm.Status.OriginalScheduling)
		}
		var next ctrl.Result
		next, drain, err = r.reconcileMaintenance(workCtx, nm, latest, manager, before)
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

func (r *NodeMaintenanceReconciler) reconcileMaintenance(ctx context.Context, nm *v1beta1.NodeMaintenance, node *corev1.Node, manager *DrainManager, before *v1beta1.NodeMaintenanceStatus) (ctrl.Result, DrainResult, error) {
	if err := r.ensureOriginalScheduling(ctx, nm, node, before); err != nil {
		return ctrl.Result{}, DrainResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return ctrl.Result{}, DrainResult{}, err
	}

	if err := r.syncTaints(ctx, node, true, nodeUnschedulableTaint, drainTaint); err != nil {
		return ctrl.Result{}, DrainResult{}, err
	}
	if err := r.syncCordon(ctx, node, true); err != nil {
		return ctrl.Result{}, DrainResult{}, err
	}
	return r.reconcileDrain(ctx, nm, node, manager, before)
}

func createDrainer(mgrConfig *rest.Config, batchSize int) (*DrainManager, error) {
	config := rest.CopyConfig(mgrConfig)
	config.Wrap(func(next http.RoundTripper) http.RoundTripper { return evictionTransport{next} })
	cs, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, err
	}
	return NewDrainManager(cs, defaultDrainConfig(batchSize))
}

func (r *NodeMaintenanceReconciler) syncFinalizer(ctx context.Context, nm *v1beta1.NodeMaintenance, want bool) error {
	key, uid, generation := client.ObjectKeyFromObject(nm), nm.UID, nm.Generation
	status := nm.Status.DeepCopy()
	patched := false
	err := retryPatchOnConflict(func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		latest := &v1beta1.NodeMaintenance{}
		if err := r.APIReader.Get(ctx, key, latest); err != nil {
			if !want && apiErrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		switch {
		case latest.UID != uid:
			return fmt.Errorf("NodeMaintenance %q was replaced", key.Name)
		case want && !latest.DeletionTimestamp.IsZero():
			return fmt.Errorf("NodeMaintenance %q is being deleted", key.Name)
		case !want && latest.DeletionTimestamp.IsZero():
			return fmt.Errorf("NodeMaintenance %q is not being deleted", key.Name)
		case latest.Generation != generation:
			return fmt.Errorf("NodeMaintenance %q generation changed", key.Name)
		case !equality.Semantic.DeepEqual(*status, latest.Status):
			return fmt.Errorf("NodeMaintenance %q status changed", key.Name)
		}

		before := latest.DeepCopy()
		var modified bool
		if want {
			modified = controllerutil.AddFinalizer(latest, v1beta1.NodeMaintenanceFinalizer)
		} else {
			modified = controllerutil.RemoveFinalizer(latest, v1beta1.NodeMaintenanceFinalizer)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if modified {
			patch := client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})
			if err := r.Patch(ctx, latest, patch); err != nil {
				if !want && apiErrors.IsNotFound(err) {
					return nil
				}
				return err
			}
			patched = true
		}
		latest.DeepCopyInto(nm)
		return nil
	})
	if err != nil || !patched {
		return err
	}
	if want {
		utils.NormalEvent(r.Recorder, nm, utils.EventReasonBeginMaintenance, utils.EventMessageBeginMaintenance)
	} else {
		utils.NormalEvent(r.Recorder, nm, utils.EventReasonRemovedMaintenance, utils.EventMessageRemovedMaintenance)
	}
	return nil
}

func (r *NodeMaintenanceReconciler) clearNodeMaintenance(ctx context.Context, node *corev1.Node, original v1beta1.SchedulingState) error {
	switch original {
	case "":
		return nil // Without a snapshot, this request never modified the node.
	case v1beta1.SchedulingCordoned:
		if err := r.syncCordon(ctx, node, true); err != nil {
			return err
		}
		return r.syncTaints(ctx, node, false, drainTaint)
	case v1beta1.SchedulingUncordoned:
		// Uncordon first so the node controller doesn't re-add the unschedulable taint.
		if err := r.syncCordon(ctx, node, false); err != nil {
			return err
		}
		return r.syncTaints(ctx, node, false, drainTaint, nodeUnschedulableTaint)
	default:
		return fmt.Errorf("invalid original scheduling state: %q", original)
	}
}

func (r *NodeMaintenanceReconciler) reconcileDrain(ctx context.Context, nm *v1beta1.NodeMaintenance, node *corev1.Node, manager *DrainManager, before *v1beta1.NodeMaintenanceStatus) (ctrl.Result, DrainResult, error) {
	start := time.Now()
	schedule := r.schedules.take(nm.Name, nm.UID, node.UID, start)
	result, err := manager.DrainOnce(ctx, node.Name, &schedule, func(roundCtx context.Context, observation DrainResult) error {
		ready := readyCondition(&nm.Status)
		if ready == nil || (ready.Status != metav1.ConditionTrue && ready.Reason != reasonInitializing) {
			return nil
		}
		// Publish new work even if this round removes all of it.
		applyMaintenanceObservation(nm, observation, nil)
		if err := r.syncStatus(roundCtx, nm, before); err != nil {
			before.DeepCopyInto(&nm.Status)
			return err
		}
		nm.Status.DeepCopyInto(before)
		return nil
	}, func(dispatchCtx context.Context) error {
		// The watch does not cancel an in-progress reconcile, and the cache may lag deletion.
		var latest v1beta1.NodeMaintenance
		err := r.APIReader.Get(dispatchCtx, client.ObjectKeyFromObject(nm), &latest)
		if apiErrors.IsNotFound(err) || (err == nil && (latest.UID != nm.UID ||
			!latest.DeletionTimestamp.IsZero() || !controllerutil.ContainsFinalizer(&latest, v1beta1.NodeMaintenanceFinalizer))) {
			return errMaintenanceInactive
		}
		return err
	})
	if !errors.Is(err, errMaintenanceInactive) {
		r.schedules.save(nm.Name, nm.UID, node.UID, schedule, time.Now())
	}
	if err != nil {
		return ctrl.Result{}, result, err
	}
	requeue := result.requeueAfter(time.Now())
	log.FromContext(ctx).V(1).Info("Drain round finished", "node", node.Name, "maintenanceUID", nm.UID,
		"pending", len(result.PendingPods), "terminating", len(result.TerminatingPods), "blocked", len(result.BlockedPods),
		"attempted", result.Attempted, "accepted", result.Accepted, "elapsed", time.Since(start),
		"inventoryKnown", result.InventoryKnown, "budgetExhausted", result.BudgetExhausted, "requeueAfter", requeue)
	return ctrl.Result{RequeueAfter: requeue}, result, nil
}

func (r DrainResult) requeueAfter(now time.Time) time.Duration {
	switch {
	case !r.InventoryKnown || r.DispatchErr != nil:
		return DrainErrorRequeueInterval
	case r.Completed:
		return maintenanceCheckInterval
	}
	wait := DrainTerminatingRequeueInterval
	if r.HasEligiblePending {
		wait = DrainBatchRequeueInterval
	} else if len(r.TerminatingPods) == 0 && !r.NextRetryAt.IsZero() {
		return max(time.Millisecond, r.NextRetryAt.Sub(now))
	}
	if !r.NextRetryAt.IsZero() {
		wait = min(wait, max(time.Millisecond, r.NextRetryAt.Sub(now)))
	}
	return wait
}
