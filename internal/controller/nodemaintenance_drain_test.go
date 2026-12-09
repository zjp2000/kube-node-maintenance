package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
)

func TestReconcilePersistsDrainBatchStatus(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	nm, node := leaseTestObjects(false)
	nm.Status = v1beta1.NodeMaintenanceStatus{}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
	lm := fakeLeaseManager{request: func(context.Context, client.Object, time.Duration) error { return nil }}
	r := newLeaseTestReconciler(t, lm, interceptor.Funcs{}, nm, node)
	server := newDrainTestServer(drainTestPods(node.Name, 13)...)
	base := r.MgrConfig.Transport
	failList := int32(-1)
	r.MgrConfig.Transport = leaseTestTransport(func(req *http.Request) (*http.Response, error) {
		if strings.HasPrefix(req.URL.Path, "/api/v1/nodes/") {
			return base.RoundTrip(req)
		}
		if req.URL.Path == "/api/v1/pods" && server.lists.Load() == failList {
			return nil, errors.New("cannot refresh pending Pods")
		}
		return server.roundTrip(req)
	})
	server.evict = func(req *http.Request, name string) error {
		if name == "pod-00" {
			return errors.New("cannot evict pod-00")
		}
		return server.removePod(req.Context(), name)
	}
	check := func(phase v1beta1.MaintenancePhase, progress int, pending []string, lastError string) {
		t.Helper()
		g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
		g.Expect(nm.Status.Phase).To(Equal(phase))
		g.Expect(nm.Status.DrainProgress).To(Equal(progress))
		g.Expect(nm.Status.EvictionPods).To(Equal(13))
		g.Expect(nm.Status.TotalPods).To(Equal(13))
		g.Expect(nm.Status.PendingPods).To(Equal(pending))
		var refs []v1beta1.PodReference
		for _, name := range pending {
			refs = append(refs, v1beta1.PodReference{Namespace: testNamespace, Name: name})
		}
		g.Expect(nm.Status.PendingPodsRefs).To(Equal(refs))
		g.Expect(nm.Status.LastUpdate).NotTo(BeZero())
		if lastError == "" {
			g.Expect(nm.Status.LastError).To(BeEmpty())
		} else {
			g.Expect(nm.Status.LastError).To(ContainSubstring(lastError))
		}
	}

	result, err := r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(DrainErrorRequeueInterval))
	pending := []string{"pod-00", "pod-05", "pod-06", "pod-07", "pod-08", "pod-09", "pod-10", "pod-11", "pod-12"}
	check(v1beta1.MaintenanceRunning, 30, pending, "cannot evict pod-00")

	server.evict = nil
	failList = server.lists.Load() + 1 // Fail the refresh, not the initial list.
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(DrainErrorRequeueInterval))
	check(v1beta1.MaintenanceRunning, 30, pending, "cannot refresh pending Pods")

	failList = -1
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(maintenanceCheckInterval))
	check(v1beta1.MaintenanceSucceeded, 100, nil, "")

	for i := range 6 {
		_, err := server.pods.CoreV1().Pods(testNamespace).Create(ctx, getTestPod(fmt.Sprintf("late-%d", i), node.Name), metav1.CreateOptions{})
		g.Expect(err).NotTo(HaveOccurred())
	}
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(DrainBatchRequeueInterval))
	check(v1beta1.MaintenanceSucceeded, 100, []string{"late-5"}, "")
}

func TestDrainProgressClampsAtZeroWithNewPods(t *testing.T) {
	g := NewWithT(t)
	status := v1beta1.NodeMaintenanceStatus{Phase: v1beta1.MaintenanceRunning, EvictionPods: 1, DrainProgress: 50}
	result := DrainResult{PendingKnown: true}
	for _, name := range []string{"new", "original"} {
		result.PendingPods = append(result.PendingPods, *getTestPod(name, drainTestNode))
	}
	updateDrainProgress(&status, result)
	g.Expect(status.DrainProgress).To(BeZero())
	g.Expect(status.PendingPods).To(Equal([]string{"new", "original"}))
}

func TestMaintenanceUpdateKeepsBatchRequeueSchedule(t *testing.T) {
	g := NewWithT(t)
	old := getTestNM("maintenance", drainTestNode)
	current := old.DeepCopy()
	update := event.UpdateEvent{ObjectOld: old, ObjectNew: current}

	current.Finalizers = []string{v1beta1.NodeMaintenanceFinalizer}
	g.Expect(maintenanceUpdateRequiresReconcile(update)).To(BeFalse(), "adding own finalizer should not queue another batch")
	old.Finalizers = current.Finalizers
	current.Status.Phase = v1beta1.MaintenanceRunning
	g.Expect(maintenanceUpdateRequiresReconcile(update)).To(BeFalse(), "writing status should not bypass RequeueAfter")
	current.Finalizers = nil
	g.Expect(maintenanceUpdateRequiresReconcile(update)).To(BeTrue(), "restore removed finalizer")
	current.Finalizers = old.Finalizers
	current.Generation++
	g.Expect(maintenanceUpdateRequiresReconcile(update)).To(BeTrue(), "spec change")
	current.Generation = old.Generation
	current.DeletionTimestamp = ptr.To(metav1.Now())
	g.Expect(maintenanceUpdateRequiresReconcile(update)).To(BeTrue(), "deletion does not change generation")
}
