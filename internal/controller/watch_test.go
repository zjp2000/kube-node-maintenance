package controller

import (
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
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
)

func TestWatchMapsNodeAndPodsByIndex(t *testing.T) {
	g := NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).To(Succeed())
	ctx := t.Context()
	node, other := getNode("node-one"), getNode("node-two")
	first := getTestNM("first", node.Name)
	second := getTestNM("second", node.Name)
	third := getTestNM("third", other.Name)
	deleting := getTestNM("deleting", node.Name)
	deleting.DeletionTimestamp = ptr.To(metav1.Now())
	deleting.Finalizers = []string{v1beta1.NodeMaintenanceFinalizer}
	g.Expect(indexMaintenanceNodeName(getTestNM("empty", ""))).To(BeEmpty())
	r := &NodeMaintenanceReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&v1beta1.NodeMaintenance{}, maintenanceNodeNameIndex, indexMaintenanceNodeName).
		WithObjects(first, second, third, deleting).Build()}
	request := func(nm *v1beta1.NodeMaintenance) reconcile.Request {
		return reconcile.Request{NamespacedName: client.ObjectKey{Name: nm.Name}}
	}
	pod := getTestPod("pod", node.Name)
	g.Expect(r.mapPodToMaintenance(ctx, getTestPod("unbound", ""))).To(BeEmpty())
	g.Expect(r.mapPodToMaintenance(ctx, getTestPod("unrelated", "no-maintenance"))).To(BeEmpty())
	g.Expect(r.mapPodToMaintenance(ctx, node)).To(BeEmpty())
	g.Expect(r.mapNodeToMaintenance(ctx, pod)).To(BeEmpty())
	g.Expect(r.mapPodToMaintenance(ctx, pod)).To(ConsistOf(request(first), request(second)))
	g.Expect(r.mapNodeToMaintenance(ctx, other)).To(ConsistOf(request(third)))

	updated := pod.DeepCopy()
	updated.Spec.NodeName = other.Name
	update := event.UpdateEvent{ObjectOld: pod, ObjectNew: updated}
	g.Expect(podWatchPredicate().Update(update)).To(BeTrue())
	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	t.Cleanup(q.ShutDown)
	mapper := handler.EnqueueRequestsFromMapFunc(r.mapPodToMaintenance)
	mapper.Update(ctx, update, q)
	g.Expect(q.Len()).To(Equal(3))
	var queued []reconcile.Request
	for q.Len() > 0 {
		req, _ := q.Get()
		queued = append(queued, req)
		q.Done(req)
	}
	g.Expect(queued).To(ConsistOf(request(first), request(second), request(third)))
}

func TestWatchLogsIndexLookupFailure(t *testing.T) {
	g := NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).To(Succeed())
	var logged []string
	ctx := log.IntoContext(t.Context(), funcr.New(func(_, line string) { logged = append(logged, line) }, funcr.Options{}))
	nm := getTestNM("maintenance", "node")
	r := &NodeMaintenanceReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(nm).Build()}
	g.Expect(r.mapPodToMaintenance(ctx, getTestPod("unbound", ""))).To(BeEmpty())
	g.Expect(logged).To(BeEmpty(), "unbound pods must not query the index")
	g.Expect(r.mapNodeToMaintenance(ctx, getNode(nm.Spec.NodeName))).To(BeEmpty())
	g.Expect(logged).To(ConsistOf(And(ContainSubstring("List NodeMaintenance by node"), ContainSubstring(nm.Spec.NodeName))))
}

func TestPodWatchPredicate(t *testing.T) {
	g := NewWithT(t)
	p := podWatchPredicate()
	pod := getTestPod("pod", "node")
	unbound := getTestPod("pod", "")
	g.Expect(p.Create(event.CreateEvent{Object: pod})).To(BeTrue())
	g.Expect(p.Create(event.CreateEvent{Object: unbound})).To(BeFalse())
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
	mirror := pod.DeepCopy()
	mirror.Annotations = map[string]string{corev1.MirrorPodAnnotationKey: "old"}
	newMirror := mirror.DeepCopy()
	newMirror.Annotations[corev1.MirrorPodAnnotationKey] = "new"
	g.Expect(p.Update(event.UpdateEvent{ObjectOld: mirror, ObjectNew: newMirror})).To(BeTrue())

	pod.Status.Phase = corev1.PodPending
	for _, tc := range []struct {
		name   string
		change func(*corev1.Pod)
		want   bool
	}{
		{"terminating", func(p *corev1.Pod) { p.DeletionTimestamp = ptr.To(metav1.Now()) }, true},
		{"replacement", func(p *corev1.Pod) { p.UID = "new" }, true},
		{"owner references", func(p *corev1.Pod) { p.OwnerReferences = []metav1.OwnerReference{{Name: "owner"}} }, true},
		{"mirror annotation", func(p *corev1.Pod) { p.Annotations = map[string]string{corev1.MirrorPodAnnotationKey: ""} }, true},
		{"succeeded", func(p *corev1.Pod) { p.Status.Phase = corev1.PodSucceeded }, true},
		{"failed", func(p *corev1.Pod) { p.Status.Phase = corev1.PodFailed }, true},
		{"running", func(p *corev1.Pod) { p.Status.Phase = corev1.PodRunning }, false},
		{"container status", func(p *corev1.Pod) { p.Status.ContainerStatuses = []corev1.ContainerStatus{{RestartCount: 2}} }, false},
		{"pod IP", func(p *corev1.Pod) { p.Status.PodIP = "10.0.0.1" }, false},
		{"readiness", func(p *corev1.Pod) { p.Status.Conditions[0].Status = corev1.ConditionFalse }, false},
		{"labels", func(p *corev1.Pod) { p.Labels = map[string]string{"unrelated": "label"} }, false},
		{"annotations", func(p *corev1.Pod) { p.Annotations = map[string]string{"unrelated": "annotation"} }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			updated := pod.DeepCopy()
			tc.change(updated)
			NewWithT(t).Expect(p.Update(event.UpdateEvent{ObjectOld: pod, ObjectNew: updated})).To(Equal(tc.want))
			NewWithT(t).Expect(p.Update(event.UpdateEvent{ObjectOld: updated, ObjectNew: pod})).To(Equal(tc.want))
		})
	}
}

func TestNodeWatchPredicate(t *testing.T) {
	g := NewWithT(t)
	p := nodeWatchPredicate()
	node := getNode("node")
	node.Spec.Taints = []corev1.Taint{drainTaint, nodeUnschedulableTaint}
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
		{"remove unschedulable taint", func(n *corev1.Node) { n.Spec.Taints = n.Spec.Taints[:1] }, true},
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
