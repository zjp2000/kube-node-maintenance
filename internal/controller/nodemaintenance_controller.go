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
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	runtimecontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
	"github.com/zjp2000/kube-node-maintenance/pkg/lease"
)

const (
	PendingRequeueInterval   = 5 * time.Second
	MaintenanceCheckInterval = time.Minute
)

// NodeMaintenanceReconciler reconciles a NodeMaintenance object
type NodeMaintenanceReconciler struct {
	client.Client
	APIReader    client.Reader
	DrainManager *DrainManager
	LeaseManager lease.Manager
	Recorder     record.EventRecorder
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
	if err := r.APIReader.Get(ctx, req.NamespacedName, nm); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !nm.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, nm)
	}
	return r.reconcileNormal(ctx, nm)
}

func (r *NodeMaintenanceReconciler) reconcileNormal(ctx context.Context, nm *v1beta1.NodeMaintenance) (ctrl.Result, error) {
	node := &corev1.Node{}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Name: nm.Spec.NodeName}, node); err != nil {
		return r.finishNormal(ctx, nm, nil, observeNodeGetError(err))
	}
	if err := r.ensureFinalizer(ctx, nm); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.acquireLease(ctx, node); err != nil {
		switch {
		case leaseAlreadyHeld(err):
			if err := r.updateMaintenanceObservation(ctx, nm, nil, errors.New("Node maintenance lease is held by another component.")); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: PendingRequeueInterval}, nil
		case apiErrors.IsAlreadyExists(err):
			return ctrl.Result{RequeueAfter: PendingRequeueInterval}, nil
		default:
			return r.finishNormal(ctx, nm, nil, fmt.Errorf("acquire lease: %w", err))
		}
	}

	var drain *DrainResult
	err := r.runWithLeaseRenewal(ctx, node, func(workCtx context.Context) error {
		latest, err := r.readLeasedNode(workCtx, node)
		if err != nil {
			return observeNodeGetError(err)
		}
		if err := r.ensureOriginalScheduling(workCtx, nm, latest); err != nil {
			return err
		}
		if err := r.syncNodeMaintenance(workCtx, latest, true, ""); err != nil {
			return observeNodeGetError(err)
		}
		drain, err = r.reconcileDrain(workCtx, nm)
		return err
	})
	return r.finishNormal(ctx, nm, drain, err)
}

func (r *NodeMaintenanceReconciler) finishNormal(ctx context.Context, nm *v1beta1.NodeMaintenance, drain *DrainResult, err error) (ctrl.Result, error) {
	if ctx.Err() != nil {
		return ctrl.Result{}, errors.Join(ctx.Err(), err)
	}
	if errors.Is(err, errMaintenanceInactive) {
		return ctrl.Result{RequeueAfter: PendingRequeueInterval}, nil
	}
	if errors.Is(err, errSnapshotConflict) {
		return ctrl.Result{}, err
	}
	var missing nodeNotFoundError
	reconcileErr := err
	if errors.As(err, &missing) {
		reconcileErr = nil // The Node watch will requeue when it appears.
	}
	if statusErr := r.updateMaintenanceObservation(ctx, nm, drain, err); statusErr != nil {
		return ctrl.Result{}, errors.Join(reconcileErr, statusErr)
	}
	if errors.Is(err, errDrainRoundTimeout) {
		return ctrl.Result{RequeueAfter: PendingRequeueInterval}, nil
	}
	if err != nil {
		return ctrl.Result{}, reconcileErr
	}
	if drain != nil && drain.Completed() {
		return ctrl.Result{RequeueAfter: MaintenanceCheckInterval}, nil
	}
	return ctrl.Result{RequeueAfter: PendingRequeueInterval}, nil
}

func (r *NodeMaintenanceReconciler) reconcileDelete(ctx context.Context, nm *v1beta1.NodeMaintenance) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(nm, v1beta1.NodeMaintenanceFinalizer) {
		return ctrl.Result{}, nil
	}
	if nm.Status.OriginalScheduling != "" {
		node := &corev1.Node{}
		if err := r.APIReader.Get(ctx, client.ObjectKey{Name: nm.Spec.NodeName}, node); err == nil {
			if err := r.acquireLease(ctx, node); err != nil {
				if leaseAlreadyHeld(err) || apiErrors.IsAlreadyExists(err) {
					return ctrl.Result{RequeueAfter: PendingRequeueInterval}, nil
				}
				return ctrl.Result{}, fmt.Errorf("acquire lease for cleanup: %w", err)
			}
			if err := r.runWithLeaseRenewal(ctx, node, func(workCtx context.Context) error {
				latest, err := r.readLeasedNode(workCtx, node)
				if err != nil {
					return client.IgnoreNotFound(err)
				}
				return r.syncNodeMaintenance(workCtx, latest, false, nm.Status.OriginalScheduling)
			}); err != nil {
				return ctrl.Result{}, err
			}
		} else if !apiErrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
	}
	if err := r.LeaseManager.Release(ctx, nm.Spec.NodeName); err != nil {
		return ctrl.Result{}, fmt.Errorf("release lease: %w", err)
	}
	return ctrl.Result{}, r.removeFinalizer(ctx, nm)
}

var errMaintenanceInactive = errors.New("maintenance request is no longer active")

func (r *NodeMaintenanceReconciler) reconcileDrain(ctx context.Context, nm *v1beta1.NodeMaintenance) (*DrainResult, error) {
	roundCtx, cancel := context.WithTimeoutCause(ctx, r.DrainManager.config.RoundTimeout, errDrainRoundTimeout)
	defer cancel()

	result, err := r.DrainManager.Observe(roundCtx, nm.Spec.NodeName)
	if err != nil {
		if context.Cause(roundCtx) == errDrainRoundTimeout && errors.Is(err, roundCtx.Err()) {
			err = errDrainRoundTimeout
		}
		return nil, fmt.Errorf("observe pods: %w", err)
	}
	if len(result.PendingPods) == 0 {
		return result, ctx.Err()
	}

	// The watch does not cancel work already in progress.
	if err := r.verifyMaintenanceActive(roundCtx, nm); err != nil {
		if context.Cause(roundCtx) == errDrainRoundTimeout && errors.Is(err, roundCtx.Err()) {
			return result, ctx.Err()
		}
		return result, err
	}
	return result, r.DrainManager.Evict(roundCtx, result)
}

func (r *NodeMaintenanceReconciler) verifyMaintenanceActive(ctx context.Context, nm *v1beta1.NodeMaintenance) error {
	var latest v1beta1.NodeMaintenance
	err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(nm), &latest)
	if apiErrors.IsNotFound(err) || (err == nil && (latest.UID != nm.UID ||
		!latest.DeletionTimestamp.IsZero() || !controllerutil.ContainsFinalizer(&latest, v1beta1.NodeMaintenanceFinalizer))) {
		return errMaintenanceInactive
	}
	if err != nil {
		return fmt.Errorf("verify active maintenance before eviction: %w", err)
	}
	return nil
}
