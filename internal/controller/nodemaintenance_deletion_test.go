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
	coordv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
	"github.com/zjp2000/kube-node-maintenance/pkg/lease"
)

func TestReconcileDeletionWithoutSnapshot(t *testing.T) {
	const foreign = "other-controller"
	apiErr := errors.New("API unavailable")
	for _, tc := range []struct {
		name, holder                  string
		missing, noFinalizer, expired bool
		fault                         string
		retry                         bool
	}{
		{name: "without KNM finalizer", holder: LeaseHolderIdentity, noFinalizer: true},
		{name: "without Lease or Node", missing: true},
		{name: "foreign active Lease", holder: foreign},
		{name: "foreign expired Lease", holder: foreign, expired: true},
		{name: "owned Lease", holder: LeaseHolderIdentity},
		{name: "empty holder"},
		{name: "Lease lookup fails", holder: LeaseHolderIdentity, fault: "get", retry: true},
		{name: "Lease delete fails", holder: LeaseHolderIdentity, fault: "delete", retry: true},
		{name: "Lease was deleted concurrently", holder: LeaseHolderIdentity, fault: "gone"},
		{name: "Lease changed holders", holder: LeaseHolderIdentity, fault: "takeover", retry: true},
		{name: "Finalizer patch fails after Lease deletion", holder: LeaseHolderIdentity, fault: "finalizer", retry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewWithT(t)
				ctx := t.Context()
				nm, _ := leaseTestObjects(true)
				nm.Status.OriginalScheduling = ""
				if tc.noFinalizer {
					nm.Finalizers = []string{"test/blocker"}
				}
				current := leaseTestLease(tc.holder)
				current.Spec.RenewTime = ptr.To(metav1.NowMicro())
				current.Spec.LeaseDurationSeconds = ptr.To(int32(LeaseDuration.Seconds()))
				if tc.expired {
					current.Spec.RenewTime = ptr.To(metav1.NewMicroTime(time.Now().Add(-2 * LeaseDuration)))
				}
				leaseKey := client.ObjectKeyFromObject(current)
				req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
				objects := []client.Object{nm} // No Node is needed to locate the Lease.
				if !tc.missing {
					objects = append(objects, current)
				}
				fault := tc.fault
				gets := 0
				var lm lease.Manager
				r := newLeaseTestReconciler(t, fakeLeaseManager{
					acquire: rejectLeaseAcquire(t),
					release: func(ctx context.Context, nodeName string) error {
						gets++
						g.Expect(nodeName).To(Equal(nm.Spec.NodeName))
						// Allow enough virtual time for any incorrectly started renewal to fire.
						time.Sleep(2 * LeaseRenewInterval)
						return lm.Release(ctx, nodeName)
					},
				}, interceptor.Funcs{
					Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if _, ok := obj.(*coordv1.Lease); ok && fault == "get" && gets > 0 {
							return apiErr
						}
						return cl.Get(ctx, key, obj, opts...)
					},
					Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
						switch fault {
						case "delete":
							return apiErr
						case "gone":
							g.Expect(cl.Delete(ctx, obj)).To(Succeed())
						case "takeover":
							taken := obj.(*coordv1.Lease).DeepCopy()
							taken.Spec.HolderIdentity = ptr.To(foreign)
							g.Expect(cl.Update(ctx, taken)).To(Succeed())
						}
						return cl.Delete(ctx, obj, opts...)
					},
					Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
						if fault == "finalizer" {
							g.Expect(apiErrors.IsNotFound(cl.Get(ctx, leaseKey, &coordv1.Lease{}))).To(BeTrue())
							return apiErr
						}
						return cl.Patch(ctx, obj, patch, opts...)
					},
					SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
						t.Fatal("fast deletion must not update Status")
						return nil
					},
				}, objects...)
				lm = testLeaseManager(t, r.Client)
				expectNoDrainAPICalls(t, r)
				leaseBefore := &coordv1.Lease{}
				if !tc.missing {
					g.Expect(r.Get(ctx, leaseKey, leaseBefore)).To(Succeed())
				}
				result, err := r.Reconcile(ctx, req)
				g.Expect(result).To(Equal(ctrl.Result{}))
				if tc.retry {
					if tc.fault == "takeover" {
						g.Expect(err).To(Satisfy(apiErrors.IsConflict))
					} else {
						g.Expect(err).To(MatchError(apiErr))
					}
					g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
					g.Expect(nm.Finalizers).To(ContainElement(v1beta1.NodeMaintenanceFinalizer))
					fault = ""
					_, err = r.Reconcile(ctx, req)
				}
				g.Expect(err).NotTo(HaveOccurred())
				if tc.noFinalizer {
					g.Expect(gets).To(BeZero())
					g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
					g.Expect(nm.Finalizers).To(Equal([]string{"test/blocker"}))
				} else {
					g.Expect(gets).To(BeNumerically(">", 0))
					g.Expect(apiErrors.IsNotFound(r.Get(ctx, req.NamespacedName, nm))).To(BeTrue())
				}
				err = r.Get(ctx, leaseKey, current)
				switch {
				case tc.fault == "takeover":
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(current.Spec.HolderIdentity).To(Equal(ptr.To(foreign)))
				case tc.missing || (tc.holder == LeaseHolderIdentity && !tc.noFinalizer):
					g.Expect(apiErrors.IsNotFound(err)).To(BeTrue())
				default:
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(current).To(Equal(leaseBefore))
				}
			})
		})
	}
}

func TestReconcileDeletionUsesCurrentCR(t *testing.T) {
	for _, mode := range []string{"persisted snapshot", "replacement CR", "finalizer removed", "CR missing"} {
		t.Run(mode, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			nm, node := leaseTestObjects(true)
			nm.UID = "original-uid"
			cached := nm.DeepCopy()
			cached.Status.OriginalScheduling = ""
			switch mode {
			case "replacement CR":
				nm = getTestNM(node.Name)
				nm.UID = "new-uid"
				nm.Finalizers = []string{v1beta1.NodeMaintenanceFinalizer}
			case "finalizer removed":
				nm.Finalizers = []string{"test/blocker"}
			}
			owned := leaseTestLease(LeaseHolderIdentity)
			leaseKey := client.ObjectKeyFromObject(owned)
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
			objects := []client.Object{node, owned}
			if mode != "CR missing" {
				objects = append(objects, nm)
			}
			var acquisitions, releases int
			var r *NodeMaintenanceReconciler
			lm := fakeLeaseManager{
				acquire: func(context.Context, *corev1.Node) error {
					acquisitions++
					return nil
				},
				release: func(ctx context.Context, nodeName string) error {
					releases++
					g.Expect(acquisitions).To(Equal(1))
					return testLeaseManager(t, r.Client).Release(ctx, nodeName)
				},
			}
			r = newLeaseTestReconciler(t, lm, interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if mode != "replacement CR" {
						t.Fatal("cleanup must not write Status")
					}
					return cl.SubResource(sub).Update(ctx, obj, opts...)
				},
			}, objects...)
			r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if nm, ok := obj.(*v1beta1.NodeMaintenance); ok {
						cached.DeepCopyInto(nm)
						return nil
					}
					return cl.Get(ctx, key, obj, opts...)
				},
			})
			if mode == "finalizer removed" || mode == "CR missing" {
				expectNoDrainAPICalls(t, r)
			}
			_, err := r.Reconcile(ctx, req)
			g.Expect(err).NotTo(HaveOccurred())
			if mode == "replacement CR" {
				g.Expect(acquisitions).To(Equal(1), "the direct read reconciles the replacement as a new request")
				g.Expect(releases).To(BeZero(), "do not run deletion from the stale cache")
				g.Expect(r.APIReader.Get(ctx, req.NamespacedName, nm)).To(Succeed())
				g.Expect(nm.UID).To(BeEquivalentTo("new-uid"))
				g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingCordoned))
				g.Expect(r.APIReader.Get(ctx, leaseKey, owned)).To(Succeed())
			} else if mode == "persisted snapshot" {
				g.Expect(acquisitions).To(Equal(1))
				g.Expect(releases).To(Equal(1))
				g.Expect(r.APIReader.Get(ctx, client.ObjectKeyFromObject(node), node)).To(Succeed())
				g.Expect(node.Spec.Unschedulable).To(BeFalse())
				g.Expect(node.Spec.Taints).To(Equal(getNode(node.Name).Spec.Taints))
				g.Expect(apiErrors.IsNotFound(r.APIReader.Get(ctx, leaseKey, owned))).To(BeTrue())
				g.Expect(apiErrors.IsNotFound(r.APIReader.Get(ctx, req.NamespacedName, nm))).To(BeTrue())
			} else {
				g.Expect(acquisitions).To(BeZero())
				g.Expect(releases).To(BeZero())
				g.Expect(r.APIReader.Get(ctx, leaseKey, owned)).To(Succeed())
				if mode != "CR missing" {
					latest := &v1beta1.NodeMaintenance{}
					g.Expect(r.APIReader.Get(ctx, req.NamespacedName, latest)).To(Succeed())
					g.Expect(latest.UID).To(Equal(nm.UID))
					g.Expect(latest.Finalizers).To(Equal(nm.Finalizers))
				}
			}
		})
	}
}

func expectNoDrainAPICalls(t *testing.T, r *NodeMaintenanceReconciler) {
	t.Helper()
	r.DrainManager = newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
		err := fmt.Errorf("unexpected Node/Pod API call: %s %s", req.Method, req.URL.Path)
		t.Error(err)
		return nil, err
	}, DefaultDrainConfig())
	r.APIReader = interceptor.NewClient(r.APIReader.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Node); ok {
				t.Error("unexpected Node GET")
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*corev1.Node); ok {
				err := errors.New("unexpected Node patch")
				t.Error(err)
				return err
			}
			return cl.Patch(ctx, obj, patch, opts...)
		},
	})
}

func rejectLeaseAcquire(t *testing.T) func(context.Context, *corev1.Node) error {
	t.Helper()
	return func(context.Context, *corev1.Node) error {
		err := errors.New("unexpected Lease acquisition or renewal")
		t.Error(err)
		return err
	}
}
