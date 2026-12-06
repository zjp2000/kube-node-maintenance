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

	commonLabels "github.com/medik8s/common/pkg/labels"
	"github.com/medik8s/common/pkg/lease"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	"k8s.io/klog"
	"k8s.io/kubectl/pkg/cmd/util"
	"k8s.io/kubectl/pkg/drain"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
	"github.com/zjp2000/kube-node-maintenance/pkg/utils"
)

const (
	maxAllowedErrorToUpdateOwnedLease = 3
	waitDurationOnDrainError          = 5 * time.Second
	maintenanceCheckInterval          = time.Minute

	//lease consts
	LeaseHolderIdentity = "node-maintenance"
	LeaseDuration       = 3600 * time.Second
	DrainerTimeout      = 30 * time.Second
)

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
		Complete(r)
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
//+kubebuilder:rbac:groups="policy",resources=poddisruptionbudgets,verbs=get;list;watch
//+kubebuilder:rbac:groups="",resources=events,verbs=create;patch;update

// Reconcile brings the node into maintenance while its request exists and
// cleans up before removing the finalizer when the request is deleted.
func (r *NodeMaintenanceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	nm := &v1beta1.NodeMaintenance{}
	if err := r.Get(ctx, req.NamespacedName, nm); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !nm.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(nm, v1beta1.NodeMaintenanceFinalizer) {
			return ctrl.Result{}, nil
		}
		drainer, err := createDrainer(ctx, r.MgrConfig)
		if err != nil {
			return ctrl.Result{}, err
		}
		node, err := drainer.Client.CoreV1().Nodes().Get(ctx, nm.Spec.NodeName, metav1.GetOptions{})
		if apiErrors.IsNotFound(err) {
			// The node is gone but its Lease can still exist.
			node = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nm.Spec.NodeName}}
		} else if err != nil {
			return ctrl.Result{}, err
		}
		if err := r.clearMaintenance(ctx, node, nm.Status.OriginalScheduling); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.syncFinalizer(ctx, nm, false)
	}

	if err := r.syncFinalizer(ctx, nm, true); err != nil {
		return ctrl.Result{}, err
	}
	if nm.Status.Phase == v1beta1.MaintenanceFailed && nm.Status.ErrorOnLeaseCount > maxAllowedErrorToUpdateOwnedLease {
		return ctrl.Result{}, nil
	}

	drainer, err := createDrainer(ctx, r.MgrConfig)
	if err != nil {
		return ctrl.Result{}, err
	}
	before := nm.Status.DeepCopy()
	if err := initMaintenanceStatus(ctx, nm, drainer); err != nil {
		nm.Status.LastError = err.Error()
		return ctrl.Result{}, errors.Join(err, r.syncStatus(ctx, nm, before))
	}
	// Report the initial inventory before drain, which can block for DrainerTimeout.
	if err := r.syncStatus(ctx, nm, before); err != nil {
		return ctrl.Result{}, err
	}

	before = nm.Status.DeepCopy()
	result, err := r.reconcileMaintenance(ctx, nm, drainer, before)
	if err != nil {
		nm.Status.LastError = err.Error()
	}
	if statusErr := r.syncStatus(ctx, nm, before); statusErr != nil {
		return ctrl.Result{}, errors.Join(err, statusErr)
	}
	return result, err
}

func (r *NodeMaintenanceReconciler) reconcileMaintenance(ctx context.Context, nm *v1beta1.NodeMaintenance, drainer *drain.Helper, before *v1beta1.NodeMaintenanceStatus) (ctrl.Result, error) {
	node, err := drainer.Client.CoreV1().Nodes().Get(ctx, nm.Spec.NodeName, metav1.GetOptions{})
	if apiErrors.IsNotFound(err) {
		nm.Status.Phase = v1beta1.MaintenanceFailed
		nm.Status.LastError = err.Error()
		return ctrl.Result{}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	if nm.Status.ErrorOnLeaseCount > maxAllowedErrorToUpdateOwnedLease {
		if err := r.clearMaintenance(ctx, node, nm.Status.OriginalScheduling); err != nil {
			return ctrl.Result{}, fmt.Errorf("clean up after losing lease: %w", err)
		}
		nm.Status.Phase = v1beta1.MaintenanceFailed
		nm.Status.LastError = fmt.Sprintf("maintenance failed: lease could not be extended after %d attempts", nm.Status.ErrorOnLeaseCount)
		return ctrl.Result{}, nil
	}

	if err := r.syncLease(ctx, node, true); err != nil {
		var alreadyHeld lease.AlreadyHeldError
		if errors.As(err, &alreadyHeld) {
			if nm.Status.DrainProgress == 0 {
				return ctrl.Result{}, fmt.Errorf("failed to obtain a lease that is not owned by us: %w", err)
			}
			err = fmt.Errorf("failed to extend a lease that used to be owned by us: %w", err)
		}
		nm.Status.ErrorOnLeaseCount++
		return ctrl.Result{}, err
	}
	nm.Status.ErrorOnLeaseCount = 0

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

	if err := r.syncLabel(ctx, node, true); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.syncTaints(ctx, node, true, nodeUnschedulableTaint, drainTaint); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.syncCordon(ctx, node, true); err != nil {
		return ctrl.Result{}, err
	}
	if err := reconcileDrain(nm, drainer); err != nil {
		nm.Status.LastError = err.Error()
		return ctrl.Result{RequeueAfter: waitDurationOnDrainError}, nil
	}
	return ctrl.Result{RequeueAfter: maintenanceCheckInterval}, nil
}

// createDrainer creates a drain.Helper struct for external cordon and drain API
func createDrainer(ctx context.Context, mgrConfig *rest.Config) (*drain.Helper, error) {
	drainer := &drain.Helper{}

	//Continue even if there are pods not managed by a ReplicationController, ReplicaSet, Job, DaemonSet or StatefulSet.
	//This is required because VirtualMachineInstance pods are not owned by a ReplicaSet or DaemonSet controller.
	//This means that the drain operation can’t guarantee that the pods being terminated on the target node will get
	//re-scheduled replacements placed else where in the cluster after the pods are evicted.
	//medik8s has its own controllers which manage the underlying VirtualMachineInstance pods.
	//Each controller behaves differently to a VirtualMachineInstance being evicted.
	drainer.Force = true

	//Continue even if there are pods using emptyDir (local data that will be deleted when the node is drained).
	//This is necessary for removing any pod that utilizes an emptyDir volume.
	//The VirtualMachineInstance Pod does use emptryDir volumes,
	//however the data in those volumes are ephemeral which means it is safe to delete after termination.
	drainer.DeleteEmptyDirData = true

	//Ignore DaemonSet-managed pods.
	//This is required because every node running a VirtualMachineInstance will also be running our helper DaemonSet called virt-handler.
	//This flag indicates that it is safe to proceed with the eviction and to just ignore DaemonSets.
	drainer.IgnoreAllDaemonSets = true

	//Period of time in seconds given to each pod to terminate gracefully. If negative, the default value specified in the pod will be used.
	drainer.GracePeriodSeconds = -1

	// TODO - add logical value or attach from the maintenance CR
	//The length of time to wait before giving up, zero means infinite
	drainer.Timeout = DrainerTimeout

	cs, err := kubernetes.NewForConfig(mgrConfig)
	if err != nil {
		return nil, err
	}
	drainer.Client = cs
	drainer.DryRunStrategy = util.DryRunNone
	drainer.Ctx = ctx

	drainer.Out = writer{klog.Info}
	drainer.ErrOut = writer{klog.Error}

	// OnPodDeletedOrEvicted function is called when a pod is evicted/deleted; for printing progress output
	drainer.OnPodDeletedOrEvicted = func(pod *corev1.Pod, usingEviction bool) {
		var verbString string
		if usingEviction {
			verbString = "Evicted"
		} else {
			verbString = "Deleted"
		}
		msg := fmt.Sprintf("pod: %s:%s %s from node: %s", pod.ObjectMeta.Namespace, pod.ObjectMeta.Name, verbString, pod.Spec.NodeName)
		klog.Info(msg)
	}
	return drainer, nil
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

func (r *NodeMaintenanceReconciler) syncLease(ctx context.Context, node *corev1.Node, want bool) error {
	current, err := r.LeaseManager.GetLease(ctx, node)
	if err != nil && !apiErrors.IsNotFound(err) {
		return err
	}
	owned := current != nil && ptr.Deref(current.Spec.HolderIdentity, "") == LeaseHolderIdentity
	if !want {
		if !owned {
			return nil
		}
		// Don't delete a Lease that was taken over after we read it.
		return client.IgnoreNotFound(r.Delete(ctx, current, client.Preconditions{
			UID: &current.UID, ResourceVersion: &current.ResourceVersion,
		}))
	}
	if owned && current.Spec.RenewTime != nil && !current.Spec.RenewTime.After(time.Now()) {
		expires := current.Spec.RenewTime.Add(time.Duration(ptr.Deref(current.Spec.LeaseDurationSeconds, 0)) * time.Second)
		if time.Until(expires) > LeaseDuration/2 {
			return nil
		}
	}
	return r.LeaseManager.RequestLease(ctx, node, LeaseDuration)
}

func (r *NodeMaintenanceReconciler) syncLabel(ctx context.Context, node *corev1.Node, want bool) error {
	if (node.Labels[commonLabels.ExcludeFromRemediation] == "true") == want {
		return nil
	}
	patch := client.MergeFromWithOptions(node.DeepCopy(), client.MergeFromWithOptimisticLock{})
	if want {
		if node.Labels == nil {
			node.Labels = make(map[string]string)
		}
		node.Labels[commonLabels.ExcludeFromRemediation] = "true"
	} else {
		delete(node.Labels, commonLabels.ExcludeFromRemediation)
	}
	return r.Patch(ctx, node, patch)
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

// clearMaintenance restores scheduling only when the original state is known.
func (r *NodeMaintenanceReconciler) clearMaintenance(ctx context.Context, node *corev1.Node, original v1beta1.SchedulingState) error {
	if node.UID != "" {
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
		if err := r.syncTaints(ctx, node, false, taints...); err != nil {
			return err
		}
		if err := r.syncLabel(ctx, node, false); err != nil {
			return err
		}
	}
	return r.syncLease(ctx, node, false)
}

func initMaintenanceStatus(ctx context.Context, nm *v1beta1.NodeMaintenance, drainer *drain.Helper) error {
	if nm.Status.Phase != "" {
		return nil
	}
	pending, errs := drainer.GetPodsForDeletion(nm.Spec.NodeName)
	if len(errs) != 0 {
		return fmt.Errorf("list pods for eviction: %w", errors.Join(errs...))
	}
	pods, err := drainer.Client.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", nm.Spec.NodeName).String(),
	})
	if err != nil {
		return err
	}

	nm.Status.Phase = v1beta1.MaintenanceRunning
	nm.Status.OriginalScheduling = v1beta1.SchedulingPending
	nm.Status.PendingPods = GetPodNameList(pending.Pods())
	nm.Status.PendingPodsRefs = GetPodRefList(pending.Pods())
	nm.Status.EvictionPods = len(nm.Status.PendingPods)
	nm.Status.TotalPods = len(pods.Items)
	return nil
}

func reconcileDrain(nm *v1beta1.NodeMaintenance, drainer *drain.Helper) error {
	if nm.Status.Phase != v1beta1.MaintenanceSucceeded {
		nm.Status.Phase = v1beta1.MaintenanceRunning
	}
	if err := drain.RunNodeDrain(drainer, nm.Spec.NodeName); err != nil {
		if pending, _ := drainer.GetPodsForDeletion(nm.Spec.NodeName); pending != nil {
			nm.Status.PendingPods = GetPodNameList(pending.Pods())
			nm.Status.PendingPodsRefs = GetPodRefList(pending.Pods())
			// DrainProgress measures the initial inventory.
			if nm.Status.Phase != v1beta1.MaintenanceSucceeded && nm.Status.EvictionPods != 0 {
				nm.Status.DrainProgress = max(0, (nm.Status.EvictionPods-len(nm.Status.PendingPods))*100/nm.Status.EvictionPods)
			}
		}
		return err
	}
	nm.Status.Phase = v1beta1.MaintenanceSucceeded
	nm.Status.DrainProgress = 100
	nm.Status.PendingPods = nil
	nm.Status.PendingPodsRefs = nil
	return nil
}

func (r *NodeMaintenanceReconciler) syncStatus(ctx context.Context, nm *v1beta1.NodeMaintenance, before *v1beta1.NodeMaintenanceStatus) error {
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

// writer implements io.Writer interface as a pass-through for klog.
type writer struct {
	logFunc func(args ...interface{})
}

// Write passes string(p) into writer's logFunc and always returns len(p)
func (w writer) Write(p []byte) (n int, err error) {
	w.logFunc(string(p))
	return len(p), nil
}
