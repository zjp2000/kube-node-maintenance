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
	coordv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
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

func TestReconcileEvictsAllPendingPodsInOneRound(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	nm, node := leaseTestObjects(false)
	lm := fakeLeaseManager{request: func(context.Context, client.Object, time.Duration) error { return nil }}
	r := newLeaseTestReconciler(t, lm, interceptor.Funcs{}, nm, node)
	server := newDrainTestServer(drainTestPods(node.Name, 53)...)
	base := r.MgrConfig.Transport
	r.MgrConfig.Transport = leaseTestTransport(func(req *http.Request) (*http.Response, error) {
		if strings.HasPrefix(req.URL.Path, "/api/v1/nodes/") {
			return base.RoundTrip(req)
		}
		return server.roundTrip(req)
	})

	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
	result, err := r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(maintenanceCheckInterval))
	g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
	g.Expect(nm.Status.PendingEvictions).To(BeEmpty())
	expectReady(g, nm, metav1.ConditionTrue, reasonMaintenanceActive)
}

func TestReconcilePersistsDrainStatus(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	nm, node := leaseTestObjects(false)
	nm.Status = v1beta1.NodeMaintenanceStatus{}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
	lm := fakeLeaseManager{request: func(context.Context, client.Object, time.Duration) error { return nil }}
	r := newLeaseTestReconciler(t, lm, interceptor.Funcs{}, nm, node)
	server := newDrainTestServer(drainTestPods(node.Name, 2)...)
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

	server.evict = func(req *http.Request, name string) error {
		if name == "pod-00" {
			return nil // accepted, but still pending
		}
		return server.removePod(req.Context(), name)
	}
	result, err := r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(DrainPendingRequeueInterval))
	pending := []string{"pod-00"}
	check(metav1.ConditionFalse, reasonDraining, pending, "1 pending, 0 terminating, 0 blocked.")

	server.evict = func(*http.Request, string) error { return errors.New("cannot evict pod-00") }
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(DrainPendingRequeueInterval))
	check(metav1.ConditionFalse, reasonDrainError, pending, "cannot evict pod-00")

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

				for round := range 2 {
					message := fmt.Sprintf("%s (round %d)", rejection, round)
					server.evict = func(*http.Request, string) error {
						return apiErrors.NewTooManyRequests(message, 0)
					}
					start := time.Now()
					result, err := r.Reconcile(ctx, req)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(result.RequeueAfter).To(Equal(DrainPendingRequeueInterval))
					g.Expect(time.Since(start)).To(BeZero())
					g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
					ready := expectReady(g, nm, metav1.ConditionFalse, reasonEvictionBlocked)
					g.Expect(ready.Message).To(ContainSubstring(testNamespace + "/pod-00"))
					g.Expect(ready.Message).To(ContainSubstring(message))
					g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("pod-00")))
					g.Expect(nm.Status.BlockedEvictions).To(Equal(nm.Status.PendingEvictions))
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

func TestReconcilePodInventoryTracksUIDAndTermination(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx := t.Context()
		nm, node := leaseTestObjects(false)
		nm.Status.BlockedEvictions = []v1beta1.PodReference{{Namespace: testNamespace, Name: "legacy"}}
		key := client.ObjectKeyFromObject(nm)
		a, b := newDrainTestPod("a", node.Name), newDrainTestPod("b", node.Name)
		b.DeletionTimestamp = ptr.To(metav1.Now())
		server := newDrainTestServer(a, b)
		writes := 0
		r := newLeaseTestReconciler(t, fakeLeaseManager{request: func(context.Context, client.Object, time.Duration) error { return nil }}, interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				writes++
				return cl.SubResource(sub).Update(ctx, obj, opts...)
			},
		}, nm, node)
		base := r.MgrConfig.Transport
		r.MgrConfig.Transport = leaseTestTransport(func(req *http.Request) (*http.Response, error) {
			if strings.HasPrefix(req.URL.Path, "/api/v1/nodes/") {
				return base.RoundTrip(req)
			}
			return server.roundTrip(req)
		})
		server.evict = func(*http.Request, string) error { return apiErrors.NewTooManyRequests("rate limit", 12) }
		reconcile := func(want time.Duration) {
			t.Helper()
			result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(result.RequeueAfter).To(Equal(want))
			g.Expect(r.Get(ctx, key, nm)).To(Succeed())
			g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
		}
		reconcile(DrainPendingRequeueInterval)
		g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("a")))
		g.Expect(nm.Status.BlockedEvictions).To(Equal(nm.Status.PendingEvictions))
		g.Expect(nm.Status.TerminatingPods).To(Equal(testPodRefs("b")))
		expectReady(g, nm, metav1.ConditionFalse, reasonEvictionBlocked)
		previous := writes
		reconcile(DrainPendingRequeueInterval)
		g.Expect(writes).To(Equal(previous), "a Watch event must not refresh unchanged status")

		g.Expect(server.removePod(ctx, a.Name)).To(Succeed())
		a.UID = "replacement"
		pods := server.pods.CoreV1().Pods(testNamespace)
		_, err := pods.Create(ctx, a, metav1.CreateOptions{})
		g.Expect(err).NotTo(HaveOccurred())
		server.evict = func(*http.Request, string) error { return nil }
		reconcile(DrainPendingRequeueInterval)
		g.Expect(nm.Status.PendingEvictions).To(Equal(GetPodRefList([]corev1.Pod{*a})))
		g.Expect(nm.Status.BlockedEvictions).To(BeEmpty())

		a.DeletionTimestamp = ptr.To(metav1.Now())
		_, err = pods.Update(ctx, a, metav1.UpdateOptions{})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(server.removePod(ctx, b.Name)).To(Succeed())
		reconcile(DrainTerminatingRequeueInterval)
		expectReady(g, nm, metav1.ConditionFalse, reasonDraining)
		g.Expect(nm.Status.PendingEvictions).To(BeEmpty())
		g.Expect(nm.Status.TerminatingPods).To(Equal(GetPodRefList([]corev1.Pod{*a})))

		g.Expect(server.removePod(ctx, a.Name)).To(Succeed())
		reconcile(maintenanceCheckInterval)
		expectReady(g, nm, metav1.ConditionTrue, reasonMaintenanceActive)
		g.Expect(nm.Status.TerminatingPods).To(BeEmpty())
	})
}

func TestReconcileDeletionBetweenListAndDispatch(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	nm, node := leaseTestObjects(false)
	nm.Status.OriginalScheduling = v1beta1.SchedulingUncordoned
	setReadyCondition(nm, metav1.ConditionFalse, reasonDraining, "draining")
	key := client.ObjectKeyFromObject(nm)
	releases := 0
	lm := fakeLeaseManager{
		request: func(context.Context, client.Object, time.Duration) error { return nil },
		get: func(context.Context, client.Object) (*coordv1.Lease, error) {
			releases++
			return nil, nil
		},
	}
	r := newLeaseTestReconciler(t, lm, interceptor.Funcs{}, nm, node)
	server := newDrainTestServer(drainTestPods(node.Name, 1)...)
	base := r.MgrConfig.Transport
	r.MgrConfig.Transport = leaseTestTransport(func(req *http.Request) (*http.Response, error) {
		if strings.HasPrefix(req.URL.Path, "/api/v1/nodes/") {
			return base.RoundTrip(req)
		}
		if req.URL.Path == "/api/v1/pods" && server.lists.Load() == 0 {
			if err := r.Delete(req.Context(), nm); err != nil {
				return nil, err
			}
		} else {
			t.Errorf("unexpected operation after CR deletion: %s %s", req.Method, req.URL.Path)
		}
		return server.roundTrip(req)
	})
	result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(DrainPendingRequeueInterval))
	g.Expect(releases).To(BeZero())

	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(r.Get(ctx, key, nm)).To(Satisfy(apiErrors.IsNotFound))
	g.Expect(r.Get(ctx, client.ObjectKeyFromObject(node), node)).To(Succeed())
	g.Expect(node.Spec.Unschedulable).To(BeFalse())
	g.Expect(node.Spec.Taints).NotTo(ContainElement(drainTaint))
	g.Expect(releases).To(Equal(1))
}

func TestMaintenanceUpdateIgnoresControllerWrites(t *testing.T) {
	g := NewWithT(t)
	old := getTestNM(drainTestNode)
	current := old.DeepCopy()
	update := event.UpdateEvent{ObjectOld: old, ObjectNew: current}

	current.Finalizers = []string{v1beta1.NodeMaintenanceFinalizer}
	g.Expect(maintenanceUpdateRequiresReconcile(update)).To(BeFalse(), "adding own finalizer should not enqueue another round")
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
