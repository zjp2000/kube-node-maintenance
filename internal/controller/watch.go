package controller

import (
	"context"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
)

const maintenanceNodeNameIndex = "spec.nodeName"

func indexMaintenanceNodeName(obj client.Object) []string {
	if nodeName := obj.(*v1beta1.NodeMaintenance).Spec.NodeName; nodeName != "" {
		return []string{nodeName}
	}
	return nil
}

func (r *NodeMaintenanceReconciler) requestsForNode(ctx context.Context, nodeName string) []reconcile.Request {
	if nodeName == "" {
		return nil
	}
	var list v1beta1.NodeMaintenanceList
	if err := r.List(ctx, &list, client.MatchingFields{maintenanceNodeNameIndex: nodeName}); err != nil {
		log.FromContext(ctx).Error(err, "List NodeMaintenance by node", "node", nodeName)
		return nil
	}

	var requests []reconcile.Request
	for i := range list.Items {
		nm := &list.Items[i]
		if nm.DeletionTimestamp.IsZero() {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(nm)})
		}
	}
	return requests
}

func (r *NodeMaintenanceReconciler) mapPodToMaintenance(ctx context.Context, obj client.Object) []reconcile.Request {
	if pod, ok := obj.(*corev1.Pod); ok {
		return r.requestsForNode(ctx, pod.Spec.NodeName)
	}
	return nil
}

func (r *NodeMaintenanceReconciler) mapNodeToMaintenance(ctx context.Context, obj client.Object) []reconcile.Request {
	if node, ok := obj.(*corev1.Node); ok {
		return r.requestsForNode(ctx, node.Name)
	}
	return nil
}

func podWatchPredicate() predicate.Predicate {
	bound := func(obj client.Object) bool {
		pod, ok := obj.(*corev1.Pod)
		return ok && pod.Spec.NodeName != ""
	}
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return bound(e.Object) },
		DeleteFunc: func(e event.DeleteEvent) bool { return bound(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, oldOK := e.ObjectOld.(*corev1.Pod)
			newPod, newOK := e.ObjectNew.(*corev1.Pod)
			return oldOK && newOK &&
				(oldPod.Spec.NodeName != "" || newPod.Spec.NodeName != "") &&
				podMaintenanceRelevantChanged(oldPod, newPod)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func podMaintenanceRelevantChanged(oldPod, newPod *corev1.Pod) bool {
	oldMirror, oldHasMirror := oldPod.Annotations[corev1.MirrorPodAnnotationKey]
	newMirror, newHasMirror := newPod.Annotations[corev1.MirrorPodAnnotationKey]
	terminal := func(pod *corev1.Pod) bool {
		return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
	}
	return oldPod.Spec.NodeName != newPod.Spec.NodeName ||
		oldPod.UID != newPod.UID ||
		!oldPod.DeletionTimestamp.Equal(newPod.DeletionTimestamp) ||
		!equality.Semantic.DeepEqual(oldPod.OwnerReferences, newPod.OwnerReferences) ||
		oldHasMirror != newHasMirror || oldMirror != newMirror ||
		terminal(oldPod) != terminal(newPod)
}

func nodeWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, oldOK := e.ObjectOld.(*corev1.Node)
			newNode, newOK := e.ObjectNew.(*corev1.Node)
			return oldOK && newOK && nodeMaintenanceRelevantChanged(oldNode, newNode)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func nodeMaintenanceRelevantChanged(oldNode, newNode *corev1.Node) bool {
	return oldNode.UID != newNode.UID ||
		oldNode.Spec.Unschedulable != newNode.Spec.Unschedulable ||
		!oldNode.DeletionTimestamp.Equal(newNode.DeletionTimestamp) ||
		hasMaintenanceTaint(oldNode, drainTaint) != hasMaintenanceTaint(newNode, drainTaint) ||
		hasMaintenanceTaint(oldNode, nodeUnschedulableTaint) != hasMaintenanceTaint(newNode, nodeUnschedulableTaint)
}

func hasMaintenanceTaint(node *corev1.Node, target corev1.Taint) bool {
	return slices.ContainsFunc(node.Spec.Taints, func(taint corev1.Taint) bool {
		return target.MatchTaint(&taint)
	})
}
