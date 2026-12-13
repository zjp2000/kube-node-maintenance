package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/onsi/gomega"
	coordv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
	"github.com/zjp2000/kube-node-maintenance/pkg/lease"
)

func TestReconcileLeaseAcquisitionFailure(t *testing.T) {
	apiErr := errors.New("API unavailable")
	for _, tc := range []struct {
		name     string
		deleting bool
		err      error
		requeue  time.Duration
	}{
		{"occupied", false, lease.AlreadyHeldError{}, LeaseAcquireRetryInterval},
		{"API error", false, apiErr, 0},
		{"occupied during deletion", true, &lease.AlreadyHeldError{}, LeaseAcquireRetryInterval},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			nm, node := leaseTestObjects(tc.deleting)
			var calls atomic.Int32
			lm := fakeLeaseManager{request: func(context.Context, client.Object, time.Duration) error {
				calls.Add(1)
				return fmt.Errorf("request: %w", tc.err)
			}}
			r := newLeaseTestReconciler(t, lm, interceptor.Funcs{
				Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
					t.Fatal("node patch attempted without a Lease")
					return nil
				},
			}, nm, node)
			getNode := func() *corev1.Node {
				current := &corev1.Node{}
				g.Expect(r.Get(ctx, client.ObjectKeyFromObject(node), current)).To(Succeed())
				return current
			}
			before := getNode()
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
			g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
			beforeStatus := nm.Status.DeepCopy()
			result, err := r.Reconcile(ctx, req)
			if tc.requeue != 0 {
				g.Expect(err).NotTo(HaveOccurred())
			} else {
				g.Expect(errors.Is(err, tc.err)).To(BeTrue(), "unexpected error: %v", err)
			}
			g.Expect(result.RequeueAfter).To(Equal(tc.requeue))
			g.Expect(calls.Load()).To(Equal(int32(1)))
			g.Expect(getNode()).To(Equal(before))
			g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
			g.Expect(nm.Finalizers).To(ContainElement(v1beta1.NodeMaintenanceFinalizer))
			if tc.requeue != 0 {
				g.Expect(nm.Status).To(Equal(*beforeStatus))
			} else {
				ready := expectReady(g, nm, metav1.ConditionUnknown, reasonReconcileError)
				g.Expect(ready.Message).To(ContainSubstring(tc.err.Error()))
			}
		})
	}
}

func TestReconcileSkipsFinalStatusWhenCanceled(t *testing.T) {
	g := NewWithT(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	nm, node := leaseTestObjects(false)
	lm := fakeLeaseManager{request: func(context.Context, client.Object, time.Duration) error { return nil }}
	r := newLeaseTestReconciler(t, lm, interceptor.Funcs{}, nm, node)
	base := r.MgrConfig.Transport
	gets := 0
	r.MgrConfig.Transport = leaseTestTransport(func(req *http.Request) (*http.Response, error) {
		gets++
		if gets == 2 {
			cancel() // Cancel during the protected Node GET.
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
		return base.RoundTrip(req)
	})
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
	g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
	before := nm.Status.DeepCopy()
	_, err := r.Reconcile(ctx, req)
	g.Expect(errors.Is(err, context.Canceled)).To(BeTrue(), "unexpected error: %v", err)
	g.Expect(gets).To(Equal(2))
	g.Expect(r.Get(t.Context(), req.NamespacedName, nm)).To(Succeed())
	g.Expect(nm.Status).To(Equal(*before))
}

func TestReconcileDeletionWithLease(t *testing.T) {
	lost := errors.New("renew failed")
	for _, mode := range []string{"success", "renewal failure", "retry after release failure"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewWithT(t)
				ctx := t.Context()
				nm, node := leaseTestObjects(true)
				req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
				owned := leaseTestLease(LeaseHolderIdentity)
				leaseKey := client.ObjectKeyFromObject(owned)
				started, stopped := make(chan struct{}), make(chan struct{})
				var requests, releases, patches int
				var r *NodeMaintenanceReconciler
				lm := fakeLeaseManager{
					request: func(ctx context.Context, _ client.Object, _ time.Duration) error {
						requests++
						if requests != 2 {
							return nil
						}
						close(started)
						defer close(stopped)
						if mode == "renewal failure" {
							return lost
						}
						<-ctx.Done()
						return ctx.Err()
					},
					get: func(ctx context.Context, _ client.Object) (*coordv1.Lease, error) {
						select {
						case <-stopped:
						default:
							t.Fatal("release began before renewal returned")
						}
						g.Expect(ctx.Err()).NotTo(HaveOccurred())
						g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
						g.Expect(nm.Finalizers).To(ContainElement(v1beta1.NodeMaintenanceFinalizer))
						g.Expect(r.Get(ctx, client.ObjectKeyFromObject(node), node)).To(Succeed())
						g.Expect(node.Spec.Unschedulable).To(BeFalse())
						g.Expect(node.Spec.Taints).To(Equal(getNode(node.Name).Spec.Taints))
						current := &coordv1.Lease{}
						return current, r.Get(ctx, leaseKey, current)
					},
				}
				r = newLeaseTestReconciler(t, lm, interceptor.Funcs{
					Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
						patches++
						<-started
						if mode == "renewal failure" && patches == 1 {
							<-ctx.Done()
							return ctx.Err()
						}
						return cl.Patch(ctx, obj, patch, opts...)
					},
					Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
						releases++
						pre := (&client.DeleteOptions{}).ApplyOptions(opts).Preconditions
						g.Expect(pre).NotTo(BeNil())
						g.Expect(pre.UID).To(Equal(ptr.To(obj.GetUID())))
						g.Expect(pre.ResourceVersion).To(Equal(ptr.To(obj.GetResourceVersion())))
						if mode == "retry after release failure" && releases == 1 {
							return apiErrors.NewConflict(schema.GroupResource{Resource: "leases"}, obj.GetName(), errors.New("version changed"))
						}
						return cl.Delete(ctx, obj, opts...)
					},
				}, nm, node, owned)
				_, err := r.Reconcile(ctx, req)
				g.Expect(requests).To(Equal(2), "one acquisition and one renewal")
				if mode != "success" {
					g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
					g.Expect(nm.Finalizers).To(ContainElement(v1beta1.NodeMaintenanceFinalizer))
					g.Expect(r.Get(ctx, leaseKey, owned)).To(Succeed())
				}
				switch mode {
				case "renewal failure":
					g.Expect(errors.Is(err, lost)).To(BeTrue(), "unexpected error: %v", err)
					ready := expectReady(g, nm, metav1.ConditionUnknown, reasonLeaseLost)
					g.Expect(ready.Message).To(ContainSubstring(lost.Error()))
					g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
					g.Expect(releases).To(BeZero())
					g.Expect(r.Get(ctx, client.ObjectKeyFromObject(node), node)).To(Succeed())
					g.Expect(node.Spec.Unschedulable).To(BeTrue())
					g.Expect(node.Spec.Taints).To(ContainElement(drainTaint))
					_, err = r.Reconcile(ctx, req)
					g.Expect(requests).To(Equal(3))
					g.Expect(releases).To(Equal(1))
					g.Expect(patches).To(Equal(3), "retry must complete the two cleanup patches")
				case "retry after release failure":
					g.Expect(apiErrors.IsConflict(err)).To(BeTrue(), "unexpected error: %v", err)
					_, err = r.Reconcile(ctx, req)
					g.Expect(requests).To(Equal(3))
					g.Expect(releases).To(Equal(2))
					g.Expect(patches).To(Equal(2), "retry must not rewrite the already-clean node")
				default:
					g.Expect(patches).To(Equal(2))
				}
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(apiErrors.IsNotFound(r.Get(ctx, leaseKey, owned))).To(BeTrue())
				g.Expect(apiErrors.IsNotFound(r.Get(ctx, req.NamespacedName, nm))).To(BeTrue())
			})
		})
	}
}

func TestReconcileSnapshotGuard(t *testing.T) {
	for _, tc := range []struct {
		name     string
		deleting bool
		snapshot v1beta1.SchedulingState
	}{
		{name: "no snapshot during deletion", deleting: true},
		{name: "invalid snapshot during deletion", deleting: true, snapshot: "invalid"},
		{name: "invalid snapshot during maintenance", snapshot: "invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			nm, node := leaseTestObjects(tc.deleting)
			nm.Status.OriginalScheduling = tc.snapshot
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
			nodeKey := client.ObjectKeyFromObject(node)
			owned := leaseTestLease(LeaseHolderIdentity)
			leaseKey := client.ObjectKeyFromObject(owned)
			var acquisitions int
			var r *NodeMaintenanceReconciler
			lm := fakeLeaseManager{
				request: func(context.Context, client.Object, time.Duration) error {
					acquisitions++
					return nil
				},
				get: func(ctx context.Context, _ client.Object) (*coordv1.Lease, error) {
					g.Expect(acquisitions).To(Equal(1))
					g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
					g.Expect(nm.Finalizers).To(ContainElement(v1beta1.NodeMaintenanceFinalizer))
					return owned, r.Get(ctx, leaseKey, owned)
				},
			}
			r = newLeaseTestReconciler(t, lm, interceptor.Funcs{
				Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
					t.Fatal("unexpected node patch")
					return nil
				},
			}, nm, node, owned)
			before := &corev1.Node{}
			g.Expect(r.Get(ctx, nodeKey, before)).To(Succeed())

			_, err := r.Reconcile(ctx, req)
			g.Expect(acquisitions).To(Equal(1))
			g.Expect(r.Get(ctx, nodeKey, node)).To(Succeed())
			g.Expect(node).To(Equal(before))
			if tc.snapshot == "" {
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(apiErrors.IsNotFound(r.Get(ctx, req.NamespacedName, nm))).To(BeTrue())
				g.Expect(apiErrors.IsNotFound(r.Get(ctx, leaseKey, owned))).To(BeTrue())
				return
			}
			g.Expect(err).To(MatchError(ContainSubstring("invalid original scheduling state")))
			g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
			g.Expect(nm.Status.OriginalScheduling).To(Equal(tc.snapshot))
			g.Expect(nm.Finalizers).To(ContainElement(v1beta1.NodeMaintenanceFinalizer))
			g.Expect(r.Get(ctx, leaseKey, owned)).To(Succeed())
		})
	}
}

func TestReconcileDeletionWithoutNode(t *testing.T) {
	for _, tc := range []struct {
		name   string
		holder string
		getErr error
	}{
		{"owned", LeaseHolderIdentity, nil},
		{"foreign", "other-controller", nil},
		{"foreign error", "other-controller", lease.AlreadyHeldError{}},
		{"no Lease", "", apiErrors.NewNotFound(schema.GroupResource{Resource: "leases"}, "node-node")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			nm, node := leaseTestObjects(true)
			current := leaseTestLease(tc.holder)
			lm := fakeLeaseManager{get: func(_ context.Context, obj client.Object) (*coordv1.Lease, error) {
				g.Expect(obj.GetName()).To(Equal(node.Name))
				g.Expect(obj.GetUID()).To(BeEmpty())
				return current.DeepCopy(), tc.getErr
			}}
			objects := []client.Object{nm}
			if tc.holder != "" {
				current.ResourceVersion = "1"
				objects = append(objects, current)
			}
			r := newLeaseTestReconciler(t, lm, interceptor.Funcs{}, objects...)
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
			_, err := r.Reconcile(ctx, req)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(apiErrors.IsNotFound(r.Get(ctx, req.NamespacedName, nm))).To(BeTrue())
			err = r.Get(ctx, client.ObjectKeyFromObject(current), current)
			if tc.holder == "other-controller" {
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(*current.Spec.HolderIdentity).To(Equal(tc.holder))
			} else {
				g.Expect(apiErrors.IsNotFound(err)).To(BeTrue())
			}
		})
	}
}

func TestReconcileStopsIfLeaseIsLostDuringSnapshotWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx := t.Context()
		nm, node := leaseTestObjects(false)
		req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
		lost := errors.New("renewal rejected")
		requests := 0
		lm := fakeLeaseManager{request: func(context.Context, client.Object, time.Duration) error {
			requests++
			if requests == 1 {
				return nil
			}
			return lost
		}}
		r := newLeaseTestReconciler(t, lm, interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				err := cl.SubResource(sub).Update(ctx, obj, opts...)
				if readyCondition(&obj.(*v1beta1.NodeMaintenance).Status).Reason == reasonInitializing {
					// The server can commit just before the Lease is lost.
					select {
					case <-ctx.Done():
						g.Expect(ctx.Err()).To(MatchError(context.Canceled))
					case <-time.After(2 * LeaseRenewInterval):
						t.Fatal("snapshot write did not receive Lease cancellation")
					}
				}
				return err
			},
			Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
				t.Fatal("node patch attempted after Lease loss")
				return nil
			},
		}, nm, node)
		_, err := r.Reconcile(ctx, req)
		g.Expect(err).To(MatchError(lost))
		g.Expect(requests).To(Equal(2))
		g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
		g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
		expectReady(g, nm, metav1.ConditionUnknown, reasonLeaseLost)
	})
}

func TestReconcileResumesAfterRenewalFailure(t *testing.T) {
	for _, block := range []string{"discovery", "eviction", "pod termination query", "429 retry sleep"} {
		t.Run(block, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewWithT(t)
				ctx := t.Context()
				nm, node := leaseTestObjects(false)
				nm.Status = v1beta1.NodeMaintenanceStatus{} // Record the initial inventory and snapshot.
				req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
				server := newDrainTestServer(drainTestPods(node.Name, 7)...)
				lost := lease.AlreadyHeldError{}
				var requests, patches int
				var blocked, evictions atomic.Int32
				lm := fakeLeaseManager{request: func(context.Context, client.Object, time.Duration) error {
					requests++
					if requests == 3 {
						if block != "429 retry sleep" && blocked.Load() == 0 {
							t.Error("no in-flight drain request to cancel")
						}
						return lost // First renewal succeeded; the second loses the Lease.
					}
					return nil
				}}
				r := newLeaseTestReconciler(t, lm, interceptor.Funcs{
					Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
						patches++
						if patches == 1 {
							// Start the batch just before a renewal; its own deadline is longer than the time left until then.
							time.Sleep(2*LeaseRenewInterval - time.Second)
						}
						return cl.Patch(ctx, obj, patch, opts...)
					},
				}, nm, node)
				r.DrainBatchSize = 5
				base := r.MgrConfig.Transport
				firstPass := true
				server.evict = func(*http.Request, string) error {
					if block == "429 retry sleep" {
						return apiErrors.NewTooManyRequests("PDB blocks eviction", 0)
					}
					return nil // Accepted, but the pod doesn't terminate.
				}
				r.MgrConfig.Transport = leaseTestTransport(func(req *http.Request) (*http.Response, error) {
					path := req.URL.Path
					discovery := path == "/api/v1"
					eviction := strings.HasSuffix(path, "/eviction")
					podQuery := strings.Contains(path, "/pods/") && !eviction
					if eviction {
						evictions.Add(1)
					}
					if firstPass && ((block == "discovery" && discovery) || (block == "eviction" && eviction) || (block == "pod termination query" && podQuery)) {
						blocked.Add(1)
						defer blocked.Add(-1)
						<-req.Context().Done()
						return nil, req.Context().Err()
					}
					if strings.HasPrefix(path, "/api/v1/nodes/") {
						return base.RoundTrip(req)
					}
					return server.roundTrip(req)
				})
				result, err := r.Reconcile(ctx, req)
				g.Expect(errors.Is(err, lost)).To(BeTrue(), "unexpected error: %v", err)
				g.Expect(result).To(Equal(ctrl.Result{}))
				g.Expect(blocked.Load()).To(BeZero(), "drain request must have exited")
				g.Expect(requests).To(Equal(3))
				g.Expect(server.lists.Load()).To(Equal(int32(2)), "no refresh or additional batch after lease loss")
				if block == "discovery" {
					g.Expect(evictions.Load()).To(BeZero())
				} else {
					g.Expect(evictions.Load()).To(Equal(int32(5)), "no retries after lease loss")
				}
				g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
				ready := expectReady(g, nm, metav1.ConditionUnknown, reasonLeaseLost)
				g.Expect(ready.Message).To(ContainSubstring("lease renewal failed"))
				g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
				g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("pod-00", "pod-01", "pod-02", "pod-03", "pod-04", "pod-05", "pod-06")))
				g.Expect(r.Get(ctx, client.ObjectKeyFromObject(node), node)).To(Succeed())
				g.Expect(node.Spec.Unschedulable).To(BeTrue())

				firstPass, server.evict = false, nil
				evictions.Store(0)
				result, err = r.Reconcile(ctx, req)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(result.RequeueAfter).To(Equal(DrainBatchRequeueInterval))
				g.Expect(requests).To(Equal(4), "recovery must acquire again")
				g.Expect(evictions.Load()).To(Equal(int32(5)), "recovery still does only one batch")
				g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
				g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
				expectReady(g, nm, metav1.ConditionFalse, reasonDraining)
				g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("pod-05", "pod-06")))

				result, err = r.Reconcile(ctx, req)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(result.RequeueAfter).To(Equal(maintenanceCheckInterval))
				g.Expect(evictions.Load()).To(Equal(int32(7)))
				g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
				expectReady(g, nm, metav1.ConditionTrue, reasonMaintenanceActive)
				g.Expect(nm.Status.PendingEvictions).To(BeEmpty())
			})
		})
	}
}

func leaseTestObjects(deleting bool) (*v1beta1.NodeMaintenance, *corev1.Node) {
	node := getNode("node")
	node.UID = "node-uid"
	nm := getTestNM("maintenance", node.Name)
	setReadyCondition(nm, metav1.ConditionUnknown, reasonInitializing, "Initializing node maintenance.")
	if deleting {
		nm.Finalizers = []string{v1beta1.NodeMaintenanceFinalizer}
		nm.DeletionTimestamp = ptr.To(metav1.Now())
		nm.Status.OriginalScheduling = v1beta1.SchedulingUncordoned
		node.Spec.Unschedulable = true
		node.Spec.Taints = slices.Concat(node.Spec.Taints, []corev1.Taint{nodeUnschedulableTaint, drainTaint})
	}
	return nm, node
}

func leaseTestLease(holder string) *coordv1.Lease {
	return &coordv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "node-node", Namespace: "node-coordination", UID: "lease-uid"},
		Spec:       coordv1.LeaseSpec{HolderIdentity: &holder},
	}
}

func newLeaseTestReconciler(t *testing.T, lm lease.Manager, funcs interceptor.Funcs, objects ...client.Object) *NodeMaintenanceReconciler {
	t.Helper()
	g := NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(corev1.AddToScheme(scheme)).To(Succeed())
	g.Expect(coordv1.AddToScheme(scheme)).To(Succeed())
	g.Expect(v1beta1.AddToScheme(scheme)).To(Succeed())
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).
		WithStatusSubresource(&v1beta1.NodeMaintenance{}).WithInterceptorFuncs(funcs).Build()
	transport := leaseTestTransport(func(req *http.Request) (*http.Response, error) {
		name, isNode := strings.CutPrefix(req.URL.Path, "/api/v1/nodes/")
		if req.Method != http.MethodGet || !isNode {
			return nil, fmt.Errorf("unexpected API call: %s %s", req.Method, req.URL.Path)
		}
		node := &corev1.Node{}
		if err := cl.Get(req.Context(), client.ObjectKey{Name: name}, node); err != nil {
			var status *apiErrors.StatusError
			if errors.As(err, &status) {
				return leaseTestResponse(int(status.ErrStatus.Code), &status.ErrStatus)
			}
			return nil, err
		}
		return leaseTestResponse(200, node)
	})
	return &NodeMaintenanceReconciler{
		Client: cl, LeaseManager: lm, Recorder: record.NewFakeRecorder(10),
		MgrConfig:      &rest.Config{Host: "https://test", QPS: -1, Transport: transport},
		DrainBatchSize: DefaultDrainBatchSize,
	}
}

type leaseTestTransport func(*http.Request) (*http.Response, error)

func (fn leaseTestTransport) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

func leaseTestResponse(code int, obj any) (*http.Response, error) {
	if status, ok := obj.(*metav1.Status); ok {
		status = status.DeepCopy()
		status.APIVersion, status.Kind = "v1", "Status"
		obj = status
	}
	body, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	return &http.Response{
		StatusCode: code,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(body)),
	}, nil
}
