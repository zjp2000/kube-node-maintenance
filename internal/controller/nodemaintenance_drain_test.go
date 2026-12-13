package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/onsi/gomega"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
)

func TestReconcileUsesDrainBatchSize(t *testing.T) {
	for _, tc := range []struct {
		name            string
		pods, batchSize int
		remaining       []int
	}{
		{"default", 53, DefaultDrainBatchSize, []int{33, 13, 0}},
		{"custom", 11, 10, []int{1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			nm, node := leaseTestObjects(false)
			lm := fakeLeaseManager{request: func(context.Context, client.Object, time.Duration) error { return nil }}
			r := newLeaseTestReconciler(t, lm, interceptor.Funcs{}, nm, node)
			r.DrainBatchSize = tc.batchSize
			server := newDrainTestServer(drainTestPods(node.Name, tc.pods)...)
			base := r.MgrConfig.Transport
			r.MgrConfig.Transport = leaseTestTransport(func(req *http.Request) (*http.Response, error) {
				if strings.HasPrefix(req.URL.Path, "/api/v1/nodes/") {
					return base.RoundTrip(req)
				}
				return server.roundTrip(req)
			})

			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
			for _, remaining := range tc.remaining {
				result, err := r.Reconcile(ctx, req)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
				g.Expect(nm.Status.PendingEvictions).To(HaveLen(remaining))
				if remaining == 0 {
					g.Expect(result.RequeueAfter).To(Equal(maintenanceCheckInterval))
					expectReady(g, nm, metav1.ConditionTrue, reasonMaintenanceActive)
				} else {
					g.Expect(result.RequeueAfter).To(Equal(DrainBatchRequeueInterval))
					expectReady(g, nm, metav1.ConditionFalse, reasonDraining)
				}
			}
		})
	}
}

func TestReconcilePersistsDrainBatchStatus(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	nm, node := leaseTestObjects(false)
	nm.Status = v1beta1.NodeMaintenanceStatus{}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
	lm := fakeLeaseManager{request: func(context.Context, client.Object, time.Duration) error { return nil }}
	r := newLeaseTestReconciler(t, lm, interceptor.Funcs{}, nm, node)
	r.DrainBatchSize = 5
	server := newDrainTestServer(drainTestPods(node.Name, 18)...)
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
	check := func(status metav1.ConditionStatus, reason string, pending []string, message string) {
		t.Helper()
		g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
		ready := expectReady(g, nm, status, reason)
		g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs(pending...)))
		g.Expect(ready.Message).To(ContainSubstring(message))
	}

	result, err := r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(DrainBatchRequeueInterval))
	pending := []string{"pod-05", "pod-06", "pod-07", "pod-08", "pod-09", "pod-10", "pod-11", "pod-12", "pod-13", "pod-14", "pod-15", "pod-16", "pod-17"}
	check(metav1.ConditionFalse, reasonDraining, pending, "remaining pods")

	server.evict = func(req *http.Request, name string) error {
		if name == "pod-05" {
			return errors.New("cannot evict pod-05")
		}
		return server.removePod(req.Context(), name)
	}
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(DrainErrorRequeueInterval))
	pending = slices.Delete(pending, 1, 5)
	check(metav1.ConditionFalse, reasonDrainError, pending, "cannot evict pod-05")

	server.evict = nil
	failList = server.lists.Load() + 1 // Fail the refresh, not the initial list.
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(DrainErrorRequeueInterval))
	check(metav1.ConditionUnknown, reasonDrainError, pending, "cannot refresh pending Pods")

	failList = -1
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(maintenanceCheckInterval))
	check(metav1.ConditionTrue, reasonMaintenanceActive, nil, messageMaintenanceActive)

	for i := range 6 {
		_, err := server.pods.CoreV1().Pods(testNamespace).Create(ctx, getTestPod(fmt.Sprintf("late-%d", i), node.Name), metav1.CreateOptions{})
		g.Expect(err).NotTo(HaveOccurred())
	}
	server.evict = func(req *http.Request, name string) error {
		current := &v1beta1.NodeMaintenance{}
		if err := r.Get(req.Context(), client.ObjectKeyFromObject(nm), current); err != nil {
			return err
		}
		if ready := readyCondition(&current.Status); ready == nil || ready.Status != metav1.ConditionFalse ||
			ready.Reason != reasonDraining || len(current.Status.PendingEvictions) != 6 {
			t.Errorf("unexpected pre-eviction status: %+v", current.Status)
		}
		return server.removePod(req.Context(), name)
	}
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(DrainBatchRequeueInterval))
	check(metav1.ConditionFalse, reasonDraining, []string{"late-5"}, "remaining pods")

	server.evict = nil
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(maintenanceCheckInterval))
	check(metav1.ConditionTrue, reasonMaintenanceActive, nil, messageMaintenanceActive)
}

func TestReconcilePublishesNewPodBeforeImmediateEviction(t *testing.T) {
	for _, failStatus := range []bool{false, true} {
		t.Run(fmt.Sprintf("status-write-fails=%t", failStatus), func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			nm, node := leaseTestObjects(false)
			nm.Finalizers = []string{v1beta1.NodeMaintenanceFinalizer}
			nm.Status.OriginalScheduling = v1beta1.SchedulingUncordoned
			setReadyCondition(nm, metav1.ConditionTrue, reasonMaintenanceActive, messageMaintenanceActive)
			statusErr := errors.New("cannot publish new pending Pods")
			lm := fakeLeaseManager{request: func(context.Context, client.Object, time.Duration) error { return nil }}
			r := newLeaseTestReconciler(t, lm, interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if failStatus && readyCondition(&obj.(*v1beta1.NodeMaintenance).Status).Reason == reasonDraining {
						return statusErr
					}
					return cl.SubResource(sub).Update(ctx, obj, opts...)
				},
			}, nm, node)
			server := newDrainTestServer(drainTestPods(node.Name, 1)...)
			base := r.MgrConfig.Transport
			r.MgrConfig.Transport = leaseTestTransport(func(req *http.Request) (*http.Response, error) {
				if strings.HasPrefix(req.URL.Path, "/api/v1/nodes/") {
					return base.RoundTrip(req)
				}
				return server.roundTrip(req)
			})
			evictions := 0
			server.evict = func(req *http.Request, name string) error {
				evictions++
				if failStatus {
					t.Error("eviction attempted after pending status write failed")
				}
				current := &v1beta1.NodeMaintenance{}
				if err := r.Get(req.Context(), client.ObjectKeyFromObject(nm), current); err != nil {
					return err
				}
				ready := readyCondition(&current.Status)
				if ready == nil || ready.Status != metav1.ConditionFalse || ready.Reason != reasonDraining ||
					!slices.Equal(current.Status.PendingEvictions, testPodRefs(name)) {
					t.Errorf("new pending Pod must be published before eviction: %+v", current.Status)
				}
				return server.removePod(req.Context(), name)
			}

			result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)})
			g.Expect(r.Get(ctx, client.ObjectKeyFromObject(nm), nm)).To(Succeed())
			g.Expect(nm.Status.PendingEvictions).To(BeEmpty())
			if failStatus {
				g.Expect(errors.Is(err, statusErr)).To(BeTrue())
				g.Expect(result).To(Equal(ctrl.Result{}))
				g.Expect(evictions).To(BeZero())
				g.Expect(server.lists.Load()).To(Equal(int32(1)))
				expectReady(g, nm, metav1.ConditionUnknown, reasonReconcileError)
			} else {
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(result.RequeueAfter).To(Equal(maintenanceCheckInterval))
				g.Expect(evictions).To(Equal(1))
				expectReady(g, nm, metav1.ConditionTrue, reasonMaintenanceActive)
			}
		})
	}
}

func TestReconcileReportsEvictionRejections(t *testing.T) {
	for _, rejection := range []string{"PDB blocks eviction", "API server rate limit"} {
		t.Run(rejection, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewWithT(t)
				ctx := t.Context()
				nm, node := leaseTestObjects(false)
				req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
				lm := fakeLeaseManager{request: func(context.Context, client.Object, time.Duration) error { return nil }}
				r := newLeaseTestReconciler(t, lm, interceptor.Funcs{}, nm, node)
				server := newDrainTestServer(drainTestPods(node.Name, 1)...)
				base := r.MgrConfig.Transport
				r.MgrConfig.Transport = leaseTestTransport(func(req *http.Request) (*http.Response, error) {
					if strings.HasPrefix(req.URL.Path, "/api/v1/nodes/") {
						return base.RoundTrip(req)
					}
					return server.roundTrip(req)
				})
				events := r.Recorder.(*record.FakeRecorder).Events

				for batch := range 2 {
					message := fmt.Sprintf("%s (batch %d)", rejection, batch)
					server.evict = func(*http.Request, string) error {
						return apiErrors.NewTooManyRequests(message, 0)
					}
					start := time.Now()
					result, err := r.Reconcile(ctx, req)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(result.RequeueAfter).To(Equal(DrainErrorRequeueInterval))
					g.Expect(time.Since(start)).To(BeNumerically(">=", DefaultDrainBatchTimeout))
					g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
					ready := expectReady(g, nm, metav1.ConditionFalse, reasonEvictionBlocked)
					g.Expect(ready.Message).To(ContainSubstring(testNamespace + "/pod-00"))
					g.Expect(ready.Message).To(ContainSubstring(message))
					g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("pod-00")))
				}
				g.Expect(events).To(Receive(ContainSubstring("Normal BeginMaintenance")))
				g.Expect(events).To(Receive(ContainSubstring("Warning MaintenanceBlocked")))
				g.Expect(events).NotTo(Receive())

				server.evict = nil
				result, err := r.Reconcile(ctx, req)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(result.RequeueAfter).To(Equal(maintenanceCheckInterval))
				g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
				expectReady(g, nm, metav1.ConditionTrue, reasonMaintenanceActive)
				g.Expect(nm.Status.PendingEvictions).To(BeEmpty())
				g.Expect(events).To(Receive(ContainSubstring("Normal MaintenanceReady")))
			})
		})
	}
}

func TestMaintenanceUpdateKeepsBatchRequeueSchedule(t *testing.T) {
	g := NewWithT(t)
	old := getTestNM("maintenance", drainTestNode)
	current := old.DeepCopy()
	update := event.UpdateEvent{ObjectOld: old, ObjectNew: current}

	current.Finalizers = []string{v1beta1.NodeMaintenanceFinalizer}
	g.Expect(maintenanceUpdateRequiresReconcile(update)).To(BeFalse(), "adding own finalizer should not queue another batch")
	old.Finalizers = current.Finalizers
	setReadyCondition(current, metav1.ConditionUnknown, reasonInitializing, "")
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
