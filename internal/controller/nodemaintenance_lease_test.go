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
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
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
	leases := schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}
	for _, tc := range []struct {
		name      string
		deleting  bool
		finalized bool
		err       error
		requeue   time.Duration
	}{
		{"occupied", false, false, lease.AlreadyHeldError{}, PendingRequeueInterval},
		{"API error", false, false, apiErr, 0},
		{"Lease update conflict", false, false, apiErrors.NewConflict(leases, "node-node", apiErr), 0},
		{"Lease create race", false, false, apiErrors.NewAlreadyExists(leases, "node-node"), PendingRequeueInterval},
		{"Lease create race during deletion", true, true, apiErrors.NewAlreadyExists(leases, "node-node"), PendingRequeueInterval},
		{"occupied with existing finalizer", false, true, lease.AlreadyHeldError{}, PendingRequeueInterval},
		{"occupied during deletion", true, true, &lease.AlreadyHeldError{}, PendingRequeueInterval},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			nm, node := leaseTestObjects(tc.deleting)
			setReadyCondition(nm, metav1.ConditionTrue, reasonMaintenanceActive, messageMaintenanceActive)
			nm.Status.PendingEvictions = testPodRefs("last-seen")
			if tc.finalized {
				nm.Finalizers = []string{v1beta1.NodeMaintenanceFinalizer}
			}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
			var calls, finalizerPatches int
			var r *NodeMaintenanceReconciler
			lm := fakeLeaseManager{acquire: func(ctx context.Context, _ *corev1.Node) error {
				calls++
				persisted := &v1beta1.NodeMaintenance{}
				g.Expect(r.APIReader.Get(ctx, req.NamespacedName, persisted)).To(Succeed())
				g.Expect(persisted.Finalizers).To(ContainElement(v1beta1.NodeMaintenanceFinalizer))
				return fmt.Errorf("acquire: %w", tc.err)
			}}
			r = newLeaseTestReconciler(t, lm, interceptor.Funcs{
				Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if _, ok := obj.(*v1beta1.NodeMaintenance); !ok {
						t.Fatal("node patch attempted without a Lease")
					}
					finalizerPatches++
					return cl.Patch(ctx, obj, patch, opts...)
				},
			}, nm, node)
			getNode := func() *corev1.Node {
				current := &corev1.Node{}
				g.Expect(r.Get(ctx, client.ObjectKeyFromObject(node), current)).To(Succeed())
				return current
			}
			before := getNode()
			g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
			beforeStatus := nm.Status.DeepCopy()
			result, err := r.Reconcile(ctx, req)
			if tc.requeue != 0 {
				g.Expect(err).NotTo(HaveOccurred())
			} else {
				g.Expect(errors.Is(err, tc.err)).To(BeTrue(), "unexpected error: %v", err)
			}
			g.Expect(result.RequeueAfter).To(Equal(tc.requeue))
			g.Expect(calls).To(Equal(1))
			if tc.finalized {
				g.Expect(finalizerPatches).To(BeZero())
			} else {
				g.Expect(finalizerPatches).To(Equal(1))
			}
			g.Expect(getNode()).To(Equal(before))
			g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
			g.Expect(nm.Finalizers).To(ContainElement(v1beta1.NodeMaintenanceFinalizer))
			if tc.deleting || apiErrors.IsAlreadyExists(tc.err) {
				g.Expect(nm.Status).To(Equal(*beforeStatus))
			} else if leaseAlreadyHeld(tc.err) {
				ready := expectReady(g, nm, metav1.ConditionUnknown, reasonReconcileError)
				g.Expect(ready.Message).To(Equal("Node maintenance lease is held by another component."))
				g.Expect(nm.Status.PendingEvictions).To(Equal(beforeStatus.PendingEvictions))
			} else {
				ready := expectReady(g, nm, metav1.ConditionUnknown, reasonReconcileError)
				g.Expect(ready.Message).To(ContainSubstring(tc.err.Error()))
			}
		})
	}
}

func TestReconcileRejectsNodeReplacementDuringLeaseAcquire(t *testing.T) {
	for _, deleting := range []bool{false, true} {
		t.Run(fmt.Sprintf("deleting=%t", deleting), func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			nm, node := leaseTestObjects(deleting)
			nodeKey := client.ObjectKeyFromObject(node)
			r := newLeaseTestReconciler(t, nil, interceptor.Funcs{
				Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if _, ok := obj.(*corev1.Node); ok {
						t.Fatal("must not modify a replacement Node")
					}
					return cl.Patch(ctx, obj, patch, opts...)
				},
			}, nm, node)
			r.LeaseManager = fakeLeaseManager{
				acquire: func(ctx context.Context, old *corev1.Node) error {
					g.Expect(old.UID).To(Equal(node.UID))
					g.Expect(r.Delete(ctx, old)).To(Succeed())
					newNode := getNode(old.Name)
					newNode.UID = "replacement"
					return r.Create(ctx, newNode)
				},
				release: func(context.Context, string) error {
					t.Fatal("must not release the Lease when cleanup fails")
					return nil
				},
			}
			server := newDrainTestServer()
			r.DrainManager = newTestDrainManager(t, server.roundTrip, DefaultDrainConfig())
			key := client.ObjectKeyFromObject(nm)
			result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			g.Expect(result).To(Equal(ctrl.Result{}))
			g.Expect(err).To(MatchError(ContainSubstring("was replaced while acquiring its lease")))
			g.Expect(r.Get(ctx, nodeKey, node)).To(Succeed())
			g.Expect(node.UID).To(BeEquivalentTo("replacement"))
			g.Expect(node.Spec).To(Equal(getNode(node.Name).Spec))
			g.Expect(r.Get(ctx, key, nm)).To(Succeed())
			g.Expect(nm.Finalizers).To(ContainElement(v1beta1.NodeMaintenanceFinalizer))
			if deleting {
				g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
				g.Expect(nm.Status.Conditions).To(BeEmpty())
			} else {
				g.Expect(nm.Status.OriginalScheduling).To(BeEmpty())
				expectReady(g, nm, metav1.ConditionUnknown, reasonReconcileError)
			}
			g.Expect(server.lists.Load()).To(BeZero())
		})
	}
}

func TestReconcileSkipsFinalStatusWhenCanceled(t *testing.T) {
	g := NewWithT(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	nm, node := leaseTestObjects(false)
	owned := leaseTestLease(LeaseHolderIdentity)
	leaseKey := client.ObjectKeyFromObject(owned)
	gets := 0
	r := newLeaseTestReconciler(t, nil, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Node); ok {
				gets++
				if gets == 2 {
					cancel() // Cancel during the protected Node GET.
					return ctx.Err()
				}
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	}, nm, node)
	r.LeaseManager = fakeLeaseManager{acquire: func(ctx context.Context, _ *corev1.Node) error {
		return r.Create(ctx, owned)
	}}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
	g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
	before := nm.Status.DeepCopy()
	_, err := r.Reconcile(ctx, req)
	g.Expect(errors.Is(err, context.Canceled)).To(BeTrue(), "unexpected error: %v", err)
	g.Expect(gets).To(Equal(2))
	g.Expect(r.Get(t.Context(), req.NamespacedName, nm)).To(Succeed())
	g.Expect(nm.Status).To(Equal(*before))
	g.Expect(nm.Finalizers).To(ContainElement(v1beta1.NodeMaintenanceFinalizer))
	g.Expect(nm.Status.OriginalScheduling).To(BeEmpty())
	g.Expect(r.Get(t.Context(), leaseKey, owned)).To(Succeed())

	// Restart after acquisition but before the snapshot write, and process deletion.
	g.Expect(r.Delete(t.Context(), nm)).To(Succeed())
	restarted := NodeMaintenanceReconciler{Client: r.Client, APIReader: r.APIReader, Recorder: r.Recorder}
	restarted.LeaseManager = fakeLeaseManager{
		acquire: rejectLeaseAcquire(t),
		release: testLeaseManager(t, r.Client).Release,
	}
	expectNoDrainAPICalls(t, &restarted)
	_, err = restarted.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(apiErrors.IsNotFound(r.Get(t.Context(), leaseKey, owned))).To(BeTrue())
	g.Expect(apiErrors.IsNotFound(r.Get(t.Context(), req.NamespacedName, nm))).To(BeTrue())
}

func TestReconcileDeletionWithLease(t *testing.T) {
	lost := errors.New("renew failed")
	patchErr := errors.New("node patch failed")
	for _, mode := range []string{"success", "renewal failure", "retry after node cleanup failure", "retry after release failure"} {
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
				var releaseLease lease.Manager
				before := nm.Status.DeepCopy()
				lm := fakeLeaseManager{
					acquire: func(ctx context.Context, _ *corev1.Node) error {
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
					release: func(ctx context.Context, nodeName string) error {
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
						return releaseLease.Release(ctx, nodeName)
					},
				}
				r = newLeaseTestReconciler(t, lm, interceptor.Funcs{
					Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
						if _, ok := obj.(*v1beta1.NodeMaintenance); ok {
							return cl.Patch(ctx, obj, patch, opts...)
						}
						patches++
						<-started
						if patches == 1 {
							switch mode {
							case "renewal failure":
								<-ctx.Done()
								return ctx.Err()
							case "retry after node cleanup failure":
								return patchErr
							}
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
					SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
						t.Fatal("deletion must not write Status")
						return nil
					},
				}, nm, node, owned)
				releaseLease = testLeaseManager(t, r.Client)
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
					g.Expect(nm.Status).To(Equal(*before))
					g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
					g.Expect(releases).To(BeZero())
					g.Expect(r.Get(ctx, client.ObjectKeyFromObject(node), node)).To(Succeed())
					g.Expect(node.Spec.Unschedulable).To(BeTrue())
					g.Expect(node.Spec.Taints).To(ContainElement(drainTaint))
					_, err = r.Reconcile(ctx, req)
					g.Expect(requests).To(Equal(3))
					g.Expect(releases).To(Equal(1))
					g.Expect(patches).To(Equal(2), "retry must complete one combined cleanup patch")
				case "retry after node cleanup failure":
					g.Expect(err).To(MatchError(patchErr))
					g.Expect(releases).To(BeZero())
					_, err = r.Reconcile(ctx, req)
					g.Expect(requests).To(Equal(3))
					g.Expect(releases).To(Equal(1))
					g.Expect(patches).To(Equal(2), "retry must complete the combined cleanup patch")
				case "retry after release failure":
					g.Expect(apiErrors.IsConflict(err)).To(BeTrue(), "unexpected error: %v", err)
					_, err = r.Reconcile(ctx, req)
					g.Expect(requests).To(Equal(3))
					g.Expect(releases).To(Equal(2))
					g.Expect(patches).To(Equal(1), "retry must not rewrite the already-clean node")
				default:
					g.Expect(patches).To(Equal(1))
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
			var requests int
			wantRequests := 1
			if tc.snapshot == "" {
				wantRequests = 0
			}
			var r *NodeMaintenanceReconciler
			lm := fakeLeaseManager{
				acquire: func(context.Context, *corev1.Node) error {
					requests++
					return nil
				},
				release: func(ctx context.Context, nodeName string) error {
					g.Expect(requests).To(Equal(wantRequests))
					g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
					g.Expect(nm.Finalizers).To(ContainElement(v1beta1.NodeMaintenanceFinalizer))
					return testLeaseManager(t, r.Client).Release(ctx, nodeName)
				},
			}
			r = newLeaseTestReconciler(t, lm, interceptor.Funcs{
				Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if _, ok := obj.(*corev1.Node); ok {
						t.Fatal("unexpected node patch")
					}
					return cl.Patch(ctx, obj, patch, opts...)
				},
			}, nm, node, owned)
			if tc.snapshot == "" {
				expectNoDrainAPICalls(t, r)
			}
			before := &corev1.Node{}
			g.Expect(r.Get(ctx, nodeKey, before)).To(Succeed())

			_, err := r.Reconcile(ctx, req)
			g.Expect(requests).To(Equal(wantRequests))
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
	for _, holder := range []string{LeaseHolderIdentity, "other-controller", ""} {
		t.Run("holder="+holder, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			nm, node := leaseTestObjects(true)
			current := leaseTestLease(holder)
			objects := []client.Object{nm}
			if holder != "" {
				objects = append(objects, current)
			}
			r := newLeaseTestReconciler(t, nil, interceptor.Funcs{}, objects...)
			r.LeaseManager = fakeLeaseManager{
				acquire: rejectLeaseAcquire(t),
				release: func(ctx context.Context, nodeName string) error {
					g.Expect(nodeName).To(Equal(node.Name))
					return testLeaseManager(t, r.Client).Release(ctx, nodeName)
				},
			}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
			_, err := r.Reconcile(ctx, req)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(apiErrors.IsNotFound(r.Get(ctx, req.NamespacedName, nm))).To(BeTrue())
			err = r.Get(ctx, client.ObjectKeyFromObject(current), current)
			if holder == "other-controller" {
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(*current.Spec.HolderIdentity).To(Equal(holder))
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
		lm := fakeLeaseManager{acquire: func(context.Context, *corev1.Node) error {
			requests++
			if requests == 1 {
				return nil
			}
			return lost
		}}
		r := newLeaseTestReconciler(t, lm, interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				err := cl.SubResource(sub).Update(ctx, obj, opts...)
				if readyCondition(&obj.(*v1beta1.NodeMaintenance).Status) == nil {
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
			Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if _, ok := obj.(*corev1.Node); ok {
					t.Fatal("node patch attempted after Lease loss")
				}
				return cl.Patch(ctx, obj, patch, opts...)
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
	for _, block := range []string{"initial pod list", "eviction"} {
		t.Run(block, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewWithT(t)
				ctx := t.Context()
				nm, node := leaseTestObjects(false)
				nm.Status = v1beta1.NodeMaintenanceStatus{}
				req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
				server := newDrainTestServer(drainTestPods(node.Name, 7)...)
				lost := lease.AlreadyHeldError{}
				var requests, patches int
				var blocked, evictions atomic.Int32
				lm := fakeLeaseManager{acquire: func(context.Context, *corev1.Node) error {
					requests++
					if requests == 3 {
						if blocked.Load() == 0 {
							t.Error("no in-flight drain request to cancel")
						}
						return lost
					}
					return nil
				}}
				r := newLeaseTestReconciler(t, lm, interceptor.Funcs{
					Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
						if _, ok := obj.(*corev1.Node); ok {
							patches++
							if patches == 1 {
								// Bring the next Lease renewal inside the short drain deadline.
								time.Sleep(2*LeaseRenewInterval - time.Second)
							}
						}
						return cl.Patch(ctx, obj, patch, opts...)
					},
				}, nm, node)
				firstPass := true
				server.evict = func(*http.Request, string) error { return nil }
				r.DrainManager = newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
					path := req.URL.Path
					eviction := strings.HasSuffix(path, "/eviction")
					if eviction {
						evictions.Add(1)
					}
					if firstPass && ((block == "eviction" && eviction) ||
						(path == "/api/v1/pods" && block == "initial pod list")) {
						blocked.Add(1)
						defer blocked.Add(-1)
						<-req.Context().Done()
						return nil, req.Context().Err()
					}
					return server.roundTrip(req)
				}, DefaultDrainConfig())
				result, err := r.Reconcile(ctx, req)
				g.Expect(errors.Is(err, lost)).To(BeTrue(), "unexpected error: %v", err)
				g.Expect(result).To(Equal(ctrl.Result{}))
				g.Expect(blocked.Load()).To(BeZero(), "drain request must have exited")
				g.Expect(requests).To(Equal(3))
				if block == "initial pod list" {
					g.Expect(evictions.Load()).To(BeZero())
					g.Expect(server.lists.Load()).To(BeZero())
				} else {
					g.Expect(evictions.Load()).To(Equal(int32(DefaultEvictionConcurrency)), "no more dispatch after lease loss")
					g.Expect(server.lists.Load()).To(Equal(int32(1)), "no additional list after lease loss")
				}
				g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
				expectReady(g, nm, metav1.ConditionUnknown, reasonLeaseLost)
				g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
				g.Expect(r.Get(ctx, client.ObjectKeyFromObject(node), node)).To(Succeed())
				g.Expect(node.Spec.Unschedulable).To(BeTrue())

				firstPass, server.evict = false, nil
				evictions.Store(0)
				result, err = r.Reconcile(ctx, req)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(result.RequeueAfter).To(Equal(PendingRequeueInterval))
				g.Expect(requests).To(Equal(4), "recovery must acquire again")
				g.Expect(evictions.Load()).To(Equal(int32(7)))
				g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
				expectReady(g, nm, metav1.ConditionFalse, reasonDraining)
				result, err = r.Reconcile(ctx, req)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(result.RequeueAfter).To(Equal(MaintenanceCheckInterval))
				g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
				expectReady(g, nm, metav1.ConditionTrue, reasonMaintenanceActive)
				g.Expect(nm.Status.PendingEvictions).To(BeEmpty())
			})
		})
	}
}

func TestReconcileNodeConflictHonorsLease(t *testing.T) {
	leases := schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}
	conflict := apiErrors.NewConflict(nodesResource, "node", errors.New("version changed"))
	for _, tc := range []struct {
		name     string
		renewErr error
		patches  int
	}{
		{"retry exhaustion reaches Reconcile", nil, retry.DefaultRetry.Steps},
		{"renewal conflict cancels local retry", apiErrors.NewConflict(leases, "node-node", errors.New("version changed")), 1},
		{"renewal create race cancels local retry", apiErrors.NewAlreadyExists(leases, "node-node"), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewWithT(t)
				ctx := t.Context()
				nm, node := leaseTestObjects(false)
				nm.Finalizers = []string{v1beta1.NodeMaintenanceFinalizer}
				requests, patches := 0, 0
				lm := fakeLeaseManager{acquire: func(context.Context, *corev1.Node) error {
					requests++
					if requests == 1 {
						return nil
					}
					return tc.renewErr
				}}
				r := newLeaseTestReconciler(t, lm, interceptor.Funcs{
					Patch: func(workCtx context.Context, _ client.WithWatch, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
						patches++
						g.Expect(obj).To(BeAssignableToTypeOf(&corev1.Node{}))
						g.Expect(obj.(*corev1.Node).Spec.Unschedulable).To(BeTrue(), "cordon and taint share one patch")
						if tc.renewErr != nil && patches == 1 {
							<-workCtx.Done()
							g.Expect(workCtx.Err()).To(MatchError(context.Canceled))
						}
						return conflict
					},
				}, nm, node)
				result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)})
				g.Expect(result).To(Equal(ctrl.Result{}))
				g.Expect(patches).To(Equal(tc.patches))
				if tc.renewErr != nil {
					g.Expect(err).To(MatchError(tc.renewErr))
					g.Expect(requests).To(Equal(2), "one acquisition and one failed renewal")
					g.Expect(r.Get(ctx, client.ObjectKeyFromObject(nm), nm)).To(Succeed())
					expectReady(g, nm, metav1.ConditionUnknown, reasonLeaseLost)
				} else {
					g.Expect(err).To(MatchError(conflict))
					g.Expect(requests).To(Equal(1), "local retry must not reacquire the Lease")
				}
				g.Expect(r.Get(ctx, client.ObjectKeyFromObject(node), node)).To(Succeed())
				g.Expect(node.Spec.Taints).To(Equal(getNode(node.Name).Spec.Taints))
				g.Expect(node.Spec.Unschedulable).To(BeFalse())
			})
		})
	}
}

func leaseTestObjects(deleting bool) (*v1beta1.NodeMaintenance, *corev1.Node) {
	node := getNode("node")
	node.UID = "node-uid"
	nm := getTestNM(node.Name)
	nm.UID = "maintenance-uid"
	if deleting {
		nm.Finalizers = []string{v1beta1.NodeMaintenanceFinalizer}
		nm.DeletionTimestamp = ptr.To(metav1.Now())
		nm.Status.OriginalScheduling = v1beta1.SchedulingUncordoned
		node.Spec.Unschedulable = true
		node.Spec.Taints = slices.Concat(node.Spec.Taints, []corev1.Taint{drainTaint})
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
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(append(objects, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "node-coordination"}})...).
		WithStatusSubresource(&v1beta1.NodeMaintenance{}).WithInterceptorFuncs(funcs).Build()
	return &NodeMaintenanceReconciler{
		Client: cl, APIReader: cl, LeaseManager: lm, Recorder: record.NewFakeRecorder(10),
		DrainManager: newTestDrainManager(t, newDrainTestServer().roundTrip, DefaultDrainConfig()),
	}
}

func testLeaseManager(t *testing.T, cl client.Client) lease.Manager {
	t.Helper()
	t.Setenv(lease.NSEnvVar, "")
	manager, err := lease.NewManager(cl, LeaseHolderIdentity, LeaseDuration)
	NewWithT(t).Expect(err).NotTo(HaveOccurred())
	return manager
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
