package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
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
	lm := fakeLeaseManager{acquire: func(context.Context, *corev1.Node) error { return nil }}
	r := newLeaseTestReconciler(t, lm, interceptor.Funcs{}, nm, node)
	server := newDrainTestServer(drainTestPods(node.Name, 53)...)
	r.DrainManager = newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
		return server.roundTrip(req)
	}, DefaultDrainConfig())

	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
	result, err := r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(PendingRequeueInterval))
	g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
	g.Expect(nm.Status.PendingEvictions).To(HaveLen(53))
	expectReady(g, nm, metav1.ConditionFalse, reasonDraining)
	g.Expect(server.lists.Load()).To(Equal(int32(1)))
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(MaintenanceCheckInterval))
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
	lm := fakeLeaseManager{acquire: func(context.Context, *corev1.Node) error { return nil }}
	r := newLeaseTestReconciler(t, lm, interceptor.Funcs{}, nm, node)
	server := newDrainTestServer(drainTestPods(node.Name, 2)...)
	failList := int32(-1)
	r.DrainManager = newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/api/v1/pods" && server.lists.Load() == failList {
			return nil, errors.New("cannot refresh pending Pods")
		}
		return server.roundTrip(req)
	}, DefaultDrainConfig())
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
	g.Expect(result.RequeueAfter).To(Equal(PendingRequeueInterval))
	check(metav1.ConditionFalse, reasonDraining, []string{"pod-00", "pod-01"}, "2 pending, 0 terminating, 0 blocked.")

	server.evict = func(*http.Request, string) error { return errors.New("cannot evict pod-00") }
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).To(MatchError(ContainSubstring("cannot evict pod-00")))
	g.Expect(result).To(Equal(ctrl.Result{}))
	check(metav1.ConditionUnknown, reasonReconcileError, []string{"pod-00"}, "cannot evict pod-00")

	server.evict = func(*http.Request, string) error { return apiErrors.NewTooManyRequests("rate limited", 0) }
	_, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	check(metav1.ConditionFalse, reasonEvictionBlocked, []string{"pod-00"}, "1 blocked")

	server.evict = nil
	failList = server.lists.Load()
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).To(MatchError(ContainSubstring("cannot refresh pending Pods")))
	g.Expect(result).To(Equal(ctrl.Result{}))
	check(metav1.ConditionUnknown, reasonReconcileError, []string{"pod-00"}, "cannot refresh pending Pods")
	g.Expect(nm.Status.BlockedEvictions).To(Equal(testPodRefs("pod-00")))

	failList = -1
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(PendingRequeueInterval))
	check(metav1.ConditionFalse, reasonDraining, []string{"pod-00"}, "1 pending")
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(MaintenanceCheckInterval))
	check(metav1.ConditionTrue, reasonMaintenanceActive, nil, messageMaintenanceActive)
}

func TestReconcilePublishesOnlyAfterEviction(t *testing.T) {
	for _, failStatus := range []bool{false, true} {
		t.Run(fmt.Sprintf("status-write-conflicts=%t", failStatus), func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			nm, node := leaseTestObjects(false)
			key := client.ObjectKeyFromObject(nm)
			nm.Finalizers = []string{v1beta1.NodeMaintenanceFinalizer}
			nm.Status.OriginalScheduling = v1beta1.SchedulingUncordoned
			setReadyCondition(nm, metav1.ConditionTrue, reasonMaintenanceActive, messageMaintenanceActive)
			writes, evictions := 0, 0
			lm := fakeLeaseManager{acquire: func(context.Context, *corev1.Node) error { return nil }}
			r := newLeaseTestReconciler(t, lm, interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					writes++
					g.Expect(evictions).To(Equal(1), "status is written after eviction")
					if failStatus && writes == 1 {
						return apiErrors.NewConflict(schema.GroupResource{Resource: "nodemaintenances"}, nm.Name, errors.New("stale status"))
					}
					return cl.SubResource(sub).Update(ctx, obj, opts...)
				},
			}, nm, node)
			server := newDrainTestServer(drainTestPods(node.Name, 1)...)
			r.DrainManager = newTestDrainManager(t, server.roundTrip, DefaultDrainConfig())
			server.evict = func(req *http.Request, name string) error {
				evictions++
				current := &v1beta1.NodeMaintenance{}
				if err := r.Get(req.Context(), key, current); err != nil {
					return err
				}
				g.Expect(writes).To(BeZero())
				expectReady(g, current, metav1.ConditionTrue, reasonMaintenanceActive)
				return server.removePod(req.Context(), name)
			}

			result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(writes).To(Equal(1), "do not retry Status conflicts locally")
			g.Expect(evictions).To(Equal(1))
			g.Expect(server.lists.Load()).To(Equal(int32(1)))
			g.Expect(r.Get(ctx, key, nm)).To(Succeed())
			if failStatus {
				g.Expect(apiErrors.IsConflict(err)).To(BeTrue())
				g.Expect(result).To(Equal(ctrl.Result{}))
				g.Expect(nm.Status.PendingEvictions).To(BeEmpty())
				expectReady(g, nm, metav1.ConditionTrue, reasonMaintenanceActive)
			} else {
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(result.RequeueAfter).To(Equal(PendingRequeueInterval))
				g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("pod-00")))
				expectReady(g, nm, metav1.ConditionFalse, reasonDraining)
			}
			result, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(result.RequeueAfter).To(Equal(MaintenanceCheckInterval))
			g.Expect(r.Get(ctx, key, nm)).To(Succeed())
			g.Expect(nm.Status.PendingEvictions).To(BeEmpty())
			expectReady(g, nm, metav1.ConditionTrue, reasonMaintenanceActive)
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
				lm := fakeLeaseManager{acquire: func(context.Context, *corev1.Node) error { return nil }}
				r := newLeaseTestReconciler(t, lm, interceptor.Funcs{}, nm, node)
				server := newDrainTestServer(drainTestPods(node.Name, 1)...)
				r.DrainManager = newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
					return server.roundTrip(req)
				}, DefaultDrainConfig())
				events := r.Recorder.(*record.FakeRecorder).Events

				for round := range 2 {
					message := fmt.Sprintf("%s (round %d)", rejection, round)
					server.evict = func(*http.Request, string) error {
						return apiErrors.NewTooManyRequests(message, 0)
					}
					start := time.Now()
					result, err := r.Reconcile(ctx, req)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(result.RequeueAfter).To(Equal(PendingRequeueInterval))
					g.Expect(time.Since(start)).To(BeZero())
					g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
					ready := expectReady(g, nm, metav1.ConditionFalse, reasonEvictionBlocked)
					g.Expect(ready.Message).To(Equal("1 pending, 0 terminating, 1 blocked."))
					g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("pod-00")))
					g.Expect(nm.Status.BlockedEvictions).To(Equal(nm.Status.PendingEvictions))
				}
				g.Expect(events).To(Receive(ContainSubstring("Normal BeginMaintenance")))
				g.Expect(events).To(Receive(ContainSubstring("Warning MaintenanceBlocked")))
				g.Expect(events).NotTo(Receive())

				server.evict = nil
				result, err := r.Reconcile(ctx, req)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(result.RequeueAfter).To(Equal(PendingRequeueInterval))
				result, err = r.Reconcile(ctx, req)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(result.RequeueAfter).To(Equal(MaintenanceCheckInterval))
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
		r := newLeaseTestReconciler(t, fakeLeaseManager{acquire: func(context.Context, *corev1.Node) error { return nil }}, interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				writes++
				return cl.SubResource(sub).Update(ctx, obj, opts...)
			},
		}, nm, node)
		r.DrainManager = newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
			return server.roundTrip(req)
		}, DefaultDrainConfig())
		server.evict = func(*http.Request, string) error { return apiErrors.NewTooManyRequests("rate limit", 12) }
		reconcile := func(want time.Duration) {
			t.Helper()
			result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(result.RequeueAfter).To(Equal(want))
			g.Expect(r.Get(ctx, key, nm)).To(Succeed())
			g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
		}
		reconcile(PendingRequeueInterval)
		g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("a")))
		g.Expect(nm.Status.BlockedEvictions).To(Equal(nm.Status.PendingEvictions))
		g.Expect(nm.Status.TerminatingPods).To(Equal(testPodRefs("b")))
		expectReady(g, nm, metav1.ConditionFalse, reasonEvictionBlocked)
		previous := writes
		reconcile(PendingRequeueInterval)
		g.Expect(writes).To(Equal(previous), "a Watch event must not refresh unchanged status")

		g.Expect(server.removePod(ctx, a.Name)).To(Succeed())
		a.UID = "replacement"
		pods := server.pods.CoreV1().Pods(testNamespace)
		_, err := pods.Create(ctx, a, metav1.CreateOptions{})
		g.Expect(err).NotTo(HaveOccurred())
		server.evict = func(*http.Request, string) error { return nil }
		reconcile(PendingRequeueInterval)
		g.Expect(nm.Status.PendingEvictions).To(Equal(GetPodRefList([]corev1.Pod{*a})))
		g.Expect(nm.Status.BlockedEvictions).To(BeEmpty())

		a.DeletionTimestamp = ptr.To(metav1.Now())
		_, err = pods.Update(ctx, a, metav1.UpdateOptions{})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(server.removePod(ctx, b.Name)).To(Succeed())
		reconcile(PendingRequeueInterval)
		expectReady(g, nm, metav1.ConditionFalse, reasonDraining)
		g.Expect(nm.Status.PendingEvictions).To(BeEmpty())
		g.Expect(nm.Status.TerminatingPods).To(Equal(GetPodRefList([]corev1.Pod{*a})))

		g.Expect(server.removePod(ctx, a.Name)).To(Succeed())
		reconcile(MaintenanceCheckInterval)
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
		acquire: func(context.Context, *corev1.Node) error { return nil },
		release: func(context.Context, string) error {
			releases++
			return nil
		},
	}
	r := newLeaseTestReconciler(t, lm, interceptor.Funcs{}, nm, node)
	server := newDrainTestServer(drainTestPods(node.Name, 1)...)
	r.DrainManager = newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/api/v1/pods" && server.lists.Load() == 0 {
			if err := r.Delete(req.Context(), nm); err != nil {
				return nil, err
			}
		} else {
			t.Errorf("unexpected operation after CR deletion: %s %s", req.Method, req.URL.Path)
		}
		return server.roundTrip(req)
	}, DefaultDrainConfig())
	result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(PendingRequeueInterval))
	g.Expect(releases).To(BeZero())

	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(r.Get(ctx, key, nm)).To(Satisfy(apiErrors.IsNotFound))
	g.Expect(r.Get(ctx, client.ObjectKeyFromObject(node), node)).To(Succeed())
	g.Expect(node.Spec.Unschedulable).To(BeFalse())
	g.Expect(node.Spec.Taints).NotTo(ContainElement(drainTaint))
	g.Expect(releases).To(Equal(1))
}

func TestReconcileVerifiesRequestAfterObservation(t *testing.T) {
	for _, mode := range []string{"gone", "replaced", "finalizer removed", "read failure", "budget", "parent canceled", "no pending", "observation budget"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewWithT(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				nm, node := leaseTestObjects(false)
				nm.Finalizers = []string{v1beta1.NodeMaintenanceFinalizer}
				nm.Status.OriginalScheduling = v1beta1.SchedulingUncordoned
				nm.Status.PendingEvictions = testPodRefs("last-seen")
				apiErr := errors.New("cannot verify CR")
				key := client.ObjectKeyFromObject(nm)
				crReads, writes := 0, 0
				var observed *v1beta1.NodeMaintenance
				server := newDrainTestServer()
				if mode != "no pending" {
					server = newDrainTestServer(drainTestPods(node.Name, 1)...)
				}
				r := newLeaseTestReconciler(t, fakeLeaseManager{acquire: func(context.Context, *corev1.Node) error { return nil }}, interceptor.Funcs{
					Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						err := cl.Get(ctx, key, obj, opts...)
						current, ok := obj.(*v1beta1.NodeMaintenance)
						if !ok || err != nil {
							return err
						}
						crReads++
						if crReads == 1 {
							return nil
						}
						g.Expect(server.lists.Load()).To(Equal(int32(1)), "verify after observing")
						switch mode {
						case "gone":
							return apiErrors.NewNotFound(schema.GroupResource{Resource: "nodemaintenances"}, key.Name)
						case "replaced":
							current.UID = "replacement"
						case "finalizer removed":
							current.Finalizers = nil
						case "read failure":
							return apiErr
						case "parent canceled":
							cancel()
							return ctx.Err()
						case "budget":
							<-ctx.Done()
							return ctx.Err()
						default:
							t.Error("unnecessary CR verification without pending pods")
						}
						return nil
					},
					SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
						writes++
						observed = obj.(*v1beta1.NodeMaintenance).DeepCopy()
						return cl.SubResource(sub).Update(ctx, obj, opts...)
					},
				}, nm, node)
				server.evict = func(*http.Request, string) error {
					t.Error("must not evict after failed verification or without pending pods")
					return nil
				}
				r.DrainManager = newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
					if mode == "observation budget" {
						server.lists.Add(1)
						<-req.Context().Done()
						return nil, req.Context().Err()
					}
					return server.roundTrip(req)
				}, DefaultDrainConfig())

				start := time.Now()
				result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
				g.Expect(server.lists.Load()).To(Equal(int32(1)))
				switch mode {
				case "read failure":
					g.Expect(err).To(MatchError(apiErr))
					g.Expect(result).To(Equal(ctrl.Result{}))
					g.Expect(writes).To(Equal(1))
				case "parent canceled":
					g.Expect(err).To(MatchError(context.Canceled))
					g.Expect(result).To(Equal(ctrl.Result{}))
					g.Expect(writes).To(BeZero())
				case "budget", "observation budget":
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(time.Since(start)).To(Equal(DefaultDrainRoundTimeout))
					g.Expect(result.RequeueAfter).To(Equal(PendingRequeueInterval))
					g.Expect(writes).To(Equal(1))
					if mode == "observation budget" {
						g.Expect(crReads).To(Equal(1))
						expectReady(g, observed, metav1.ConditionUnknown, reasonReconcileError)
						g.Expect(observed.Status.PendingEvictions).To(Equal(testPodRefs("last-seen")))
					}
				case "no pending":
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(crReads).To(Equal(1))
					g.Expect(result.RequeueAfter).To(Equal(MaintenanceCheckInterval))
					g.Expect(writes).To(Equal(1))
				default:
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(crReads).To(Equal(2))
					g.Expect(result.RequeueAfter).To(Equal(PendingRequeueInterval))
					g.Expect(writes).To(BeZero(), "invalidated request must not publish observation")
				}
			})
		})
	}
}

func TestConcurrentReconcilesShareDrainManager(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	a, b := getTestNM("node-a"), getTestNM("node-b")
	lm := fakeLeaseManager{acquire: func(context.Context, *corev1.Node) error { return nil }}
	r := newLeaseTestReconciler(t, lm, interceptor.Funcs{}, a, b, getNode(a.Name), getNode(b.Name))
	serverA := newDrainTestServer(newDrainTestPod("pod-a", a.Name))
	serverB := newDrainTestServer(newDrainTestPod("pod-b", b.Name))
	serverB.evict = func(*http.Request, string) error { return apiErrors.NewTooManyRequests("blocked", 0) }
	listed := make(chan struct{}, 2)
	start := make(chan struct{})
	r.DrainManager = newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
		switch req.URL.Path {
		case "/api/v1/pods":
			listed <- struct{}{}
			select {
			case <-start:
			case <-req.Context().Done():
				return nil, req.Context().Err()
			}
			switch req.URL.Query().Get("fieldSelector") {
			case "spec.nodeName=" + a.Name:
				return serverA.roundTrip(req)
			case "spec.nodeName=" + b.Name:
				return serverB.roundTrip(req)
			}
		case "/api/v1/namespaces/" + testNamespace + "/pods/pod-a/eviction":
			return serverA.roundTrip(req)
		case "/api/v1/namespaces/" + testNamespace + "/pods/pod-b/eviction":
			return serverB.roundTrip(req)
		}
		return nil, fmt.Errorf("unexpected API request: %s", req.URL)
	}, DefaultDrainConfig())
	done := make(chan error, 2)
	for _, nm := range []*v1beta1.NodeMaintenance{a, b} {
		go func() {
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)})
			done <- err
		}()
	}
	for range 2 {
		select {
		case <-listed:
		case err := <-done:
			t.Fatalf("reconcile returned before both reached Pod List: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("reconciles did not reach Pod List concurrently")
		}
	}
	close(start)
	for range 2 {
		g.Expect(<-done).NotTo(HaveOccurred())
	}
	g.Expect(r.Get(ctx, client.ObjectKeyFromObject(a), a)).To(Succeed())
	g.Expect(r.Get(ctx, client.ObjectKeyFromObject(b), b)).To(Succeed())
	g.Expect(a.Status.PendingEvictions).To(Equal(testPodRefs("pod-a")))
	g.Expect(a.Status.BlockedEvictions).To(BeEmpty())
	g.Expect(b.Status.PendingEvictions).To(Equal(testPodRefs("pod-b")))
	g.Expect(b.Status.BlockedEvictions).To(Equal(testPodRefs("pod-b")))
	g.Expect(serverA.lists.Load()).To(Equal(int32(1)))
	g.Expect(serverB.lists.Load()).To(Equal(int32(1)))
}

func TestMaintenanceUpdateIgnoresControllerWrites(t *testing.T) {
	g := NewWithT(t)
	old := getTestNM(drainTestNode)
	current := old.DeepCopy()
	update := event.UpdateEvent{ObjectOld: old, ObjectNew: current}

	current.Finalizers = []string{v1beta1.NodeMaintenanceFinalizer}
	g.Expect(maintenanceUpdateRequiresReconcile(update)).To(BeFalse(), "adding own finalizer should not enqueue another round")
	old.Finalizers = current.Finalizers
	setReadyCondition(current, metav1.ConditionUnknown, reasonReconcileError, "")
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
