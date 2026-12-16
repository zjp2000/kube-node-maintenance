package controller

import (
	"context"
	"errors"
	"testing"

	"github.com/go-logr/logr/funcr"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
)

func TestWatchMapsNodeAndPodsByName(t *testing.T) {
	g := NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).To(Succeed())
	ctx := t.Context()
	node, other := getNode("node-one"), getNode("node-two")
	first, second := getTestNM(node.Name), getTestNM(other.Name)
	deleting := getTestNM("node-deleting")
	deleting.DeletionTimestamp = ptr.To(metav1.Now())
	deleting.Finalizers = []string{v1beta1.NodeMaintenanceFinalizer}
	r := &NodeMaintenanceReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(first, second, deleting).Build()}
	req1 := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(first)}
	req2 := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(second)}
	pod := getTestPod("pod", node.Name)
	g.Expect(r.mapPodToMaintenance(ctx, getTestPod("unbound", ""))).To(BeEmpty())
	g.Expect(r.mapPodToMaintenance(ctx, getTestPod("unrelated", "no-maintenance"))).To(BeEmpty())
	g.Expect(r.mapNodeToMaintenance(ctx, getNode("no-maintenance"))).To(BeEmpty())
	g.Expect(r.mapPodToMaintenance(ctx, getTestPod("terminating-maintenance", deleting.Name))).To(BeEmpty())
	g.Expect(r.mapNodeToMaintenance(ctx, getNode(deleting.Name))).To(BeEmpty())
	g.Expect(r.mapPodToMaintenance(ctx, node)).To(BeEmpty())
	g.Expect(r.mapNodeToMaintenance(ctx, pod)).To(BeEmpty())
	g.Expect(r.mapPodToMaintenance(ctx, pod)).To(Equal([]reconcile.Request{req1}))
	g.Expect(r.mapNodeToMaintenance(ctx, other)).To(Equal([]reconcile.Request{req2}))

	// Exercise how the handler maps the old and new objects, not Pod binding rules.
	moved := pod.DeepCopy()
	moved.Spec.NodeName = other.Name
	sameNode := pod.DeepCopy()
	sameNode.Status.Phase = corev1.PodSucceeded

	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	t.Cleanup(q.ShutDown)
	mapper := handler.EnqueueRequestsFromMapFunc(r.mapPodToMaintenance)
	for _, tc := range []struct {
		pod  *corev1.Pod
		want []reconcile.Request
	}{
		{moved, []reconcile.Request{req1, req2}},
		{sameNode, []reconcile.Request{req1}},
	} {
		update := event.UpdateEvent{ObjectOld: pod, ObjectNew: tc.pod}
		g.Expect(podWatchPredicate().Update(update)).To(BeTrue())
		mapper.Update(ctx, update, q)
		g.Expect(q.Len()).To(Equal(len(tc.want)))
		var queued []reconcile.Request
		for q.Len() > 0 {
			req, _ := q.Get()
			queued = append(queued, req)
			q.Done(req)
		}
		g.Expect(queued).To(ConsistOf(tc.want))
	}
}

func TestWatchLogsGetFailure(t *testing.T) {
	g := NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).To(Succeed())
	var logged []string
	ctx := log.IntoContext(t.Context(), funcr.New(func(_, line string) { logged = append(logged, line) }, funcr.Options{}))
	const broken = "cache-error-node"
	var queried []client.ObjectKey
	r := &NodeMaintenanceReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				queried = append(queried, key)
				if key.Name == broken {
					return errors.New("cache lookup failed")
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).Build()}
	g.Expect(r.mapPodToMaintenance(ctx, getTestPod("unbound", ""))).To(BeEmpty())
	g.Expect(queried).To(BeEmpty(), "unbound pods must not query the cache")
	g.Expect(r.mapNodeToMaintenance(ctx, getNode("missing-node"))).To(BeEmpty())
	g.Expect(logged).To(BeEmpty(), "not found is not an error for event mapping")
	g.Expect(r.mapNodeToMaintenance(ctx, getNode(broken))).To(BeEmpty())
	g.Expect(queried).To(Equal([]client.ObjectKey{{Name: "missing-node"}, {Name: broken}}))
	g.Expect(logged).To(ConsistOf(And(ContainSubstring("Get NodeMaintenance by node"), ContainSubstring(broken))))
}

func TestPodWatchPredicate(t *testing.T) {
	g := NewWithT(t)
	p := podWatchPredicate()
	pod := getTestPod("pod", "node")
	unbound := getTestPod("pod", "")
	deletionTimestamp := ptr.To(metav1.Now())
	terminating := pod.DeepCopy()
	terminating.DeletionTimestamp = deletionTimestamp
	g.Expect(p.Create(event.CreateEvent{Object: pod})).To(BeTrue())
	g.Expect(p.Create(event.CreateEvent{Object: unbound})).To(BeFalse())
	g.Expect(p.Delete(event.DeleteEvent{Object: terminating})).To(BeTrue())
	g.Expect(p.Delete(event.DeleteEvent{Object: pod, DeleteStateUnknown: true})).To(BeTrue())
	g.Expect(p.Delete(event.DeleteEvent{Object: unbound})).To(BeFalse())
	g.Expect(p.Create(event.CreateEvent{Object: getNode("node")})).To(BeFalse())
	g.Expect(p.Delete(event.DeleteEvent{Object: getNode("node")})).To(BeFalse())
	g.Expect(p.Generic(event.GenericEvent{Object: pod})).To(BeFalse())
	g.Expect(p.Update(event.UpdateEvent{ObjectOld: unbound, ObjectNew: pod})).To(BeTrue())
	g.Expect(p.Update(event.UpdateEvent{ObjectOld: pod, ObjectNew: unbound})).To(BeTrue())
	g.Expect(p.Update(event.UpdateEvent{ObjectOld: pod, ObjectNew: getNode("node")})).To(BeFalse())
	g.Expect(p.Update(event.UpdateEvent{ObjectOld: unbound, ObjectNew: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "new"}}})).To(BeFalse())

	terminal := pod.DeepCopy()
	terminal.Status.Phase = corev1.PodSucceeded
	failed := terminal.DeepCopy()
	failed.Status.Phase = corev1.PodFailed
	g.Expect(p.Update(event.UpdateEvent{ObjectOld: terminal, ObjectNew: failed})).To(BeFalse())
	pod.Status.Phase = corev1.PodPending
	mirror := pod.DeepCopy()
	mirror.Annotations = map[string]string{corev1.MirrorPodAnnotationKey: "old"}
	for _, tc := range []struct {
		name   string
		old    *corev1.Pod
		change func(*corev1.Pod)
		want   bool
	}{
		{"terminating", pod, func(p *corev1.Pod) { p.DeletionTimestamp = deletionTimestamp }, true},
		{"replacement", pod, func(p *corev1.Pod) { p.UID = "new" }, true},
		{"owner references", pod, func(p *corev1.Pod) { p.OwnerReferences = []metav1.OwnerReference{{Name: "owner"}} }, true},
		{"mirror annotation", pod, func(p *corev1.Pod) { p.Annotations = map[string]string{corev1.MirrorPodAnnotationKey: "mirror"} }, true},
		{"empty mirror annotation", pod, func(p *corev1.Pod) { p.Annotations = map[string]string{corev1.MirrorPodAnnotationKey: ""} }, true},
		{"mirror value", mirror, func(p *corev1.Pod) { p.Annotations[corev1.MirrorPodAnnotationKey] = "new" }, false},
		{"empty mirror value", mirror, func(p *corev1.Pod) { p.Annotations[corev1.MirrorPodAnnotationKey] = "" }, false},
		{"succeeded", pod, func(p *corev1.Pod) { p.Status.Phase = corev1.PodSucceeded }, true},
		{"failed", pod, func(p *corev1.Pod) { p.Status.Phase = corev1.PodFailed }, true},
		{"running", pod, func(p *corev1.Pod) { p.Status.Phase = corev1.PodRunning }, false},
		{"container status", pod, func(p *corev1.Pod) { p.Status.ContainerStatuses = []corev1.ContainerStatus{{RestartCount: 2}} }, false},
		{"pod IP", pod, func(p *corev1.Pod) { p.Status.PodIP = "10.0.0.1" }, false},
		{"readiness", pod, func(p *corev1.Pod) { p.Status.Conditions[0].Status = corev1.ConditionFalse }, false},
		{"labels", pod, func(p *corev1.Pod) { p.Labels = map[string]string{"unrelated": "label"} }, false},
		{"annotations", pod, func(p *corev1.Pod) { p.Annotations = map[string]string{"unrelated": "annotation"} }, false},
		{"resource version", pod, func(p *corev1.Pod) { p.ResourceVersion = "2" }, false},
		{"terminating and replacement", pod, func(p *corev1.Pod) {
			p.DeletionTimestamp = deletionTimestamp
			p.UID = "new"
		}, true},
		{"terminating and node change", pod, func(p *corev1.Pod) {
			p.DeletionTimestamp = deletionTimestamp
			p.Spec.NodeName = "other-node"
		}, true},
		{"terminating and succeeded", pod, func(p *corev1.Pod) {
			p.DeletionTimestamp = deletionTimestamp
			p.Status.Phase = corev1.PodSucceeded
		}, true},
		{"mirror value and owner references", mirror, func(p *corev1.Pod) {
			p.Annotations[corev1.MirrorPodAnnotationKey] = "new"
			p.OwnerReferences = []metav1.OwnerReference{{Name: "owner"}}
		}, true},
		{"mirror value and failed", mirror, func(p *corev1.Pod) {
			p.Annotations[corev1.MirrorPodAnnotationKey] = "new"
			p.Status.Phase = corev1.PodFailed
		}, true},
		{"terminating and mirror value", mirror, func(p *corev1.Pod) {
			p.DeletionTimestamp = deletionTimestamp
			p.Annotations[corev1.MirrorPodAnnotationKey] = "new"
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			updated := tc.old.DeepCopy()
			tc.change(updated)
			g := NewWithT(t)
			g.Expect(p.Update(event.UpdateEvent{ObjectOld: tc.old, ObjectNew: updated})).To(Equal(tc.want))
			g.Expect(p.Update(event.UpdateEvent{ObjectOld: updated, ObjectNew: tc.old})).To(Equal(tc.want))
		})
	}
}

func TestNodeWatchPredicate(t *testing.T) {
	g := NewWithT(t)
	p := nodeWatchPredicate()
	node := getNode("node")
	node.Spec.Taints = []corev1.Taint{drainTaint, builtinUnschedulableTaint}
	node.Spec.Unschedulable = true
	g.Expect(p.Create(event.CreateEvent{Object: node})).To(BeTrue())
	g.Expect(p.Delete(event.DeleteEvent{Object: node})).To(BeTrue())
	g.Expect(p.Generic(event.GenericEvent{Object: node})).To(BeFalse())
	g.Expect(p.Update(event.UpdateEvent{ObjectOld: node, ObjectNew: &corev1.Pod{}})).To(BeFalse())

	for _, tc := range []struct {
		name   string
		change func(*corev1.Node)
		want   bool
	}{
		{"replacement", func(n *corev1.Node) { n.UID = "new" }, true},
		{"terminating", func(n *corev1.Node) { n.DeletionTimestamp = ptr.To(metav1.Now()) }, true},
		{"uncordon", func(n *corev1.Node) { n.Spec.Unschedulable = false }, true},
		{"remove drain taint", func(n *corev1.Node) { n.Spec.Taints = n.Spec.Taints[1:] }, true},
		{"remove unschedulable taint", func(n *corev1.Node) { n.Spec.Taints = n.Spec.Taints[:1] }, false},
		{"change drain taint effect", func(n *corev1.Node) { n.Spec.Taints[0].Effect = corev1.TaintEffectPreferNoSchedule }, true},
		{"change drain taint value", func(n *corev1.Node) { n.Spec.Taints[0].Value = "other" }, false},
		{"unrelated taint", func(n *corev1.Node) { n.Spec.Taints = append(n.Spec.Taints, getNode("other").Spec.Taints...) }, false},
		{"status", func(n *corev1.Node) { n.Status.NodeInfo.KubeletVersion = "other" }, false},
		{"labels", func(n *corev1.Node) { n.Labels = map[string]string{"unrelated": "label"} }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			updated := node.DeepCopy()
			tc.change(updated)
			NewWithT(t).Expect(p.Update(event.UpdateEvent{ObjectOld: node, ObjectNew: updated})).To(Equal(tc.want))
		})
	}
}
