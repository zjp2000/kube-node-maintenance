package controller

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	coordv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/zjp2000/kube-node-maintenance/pkg/lease"
)

type fakeLeaseManager struct {
	acquire func(context.Context, *corev1.Node) error
	release func(context.Context, string) error
}

func (m fakeLeaseManager) Acquire(ctx context.Context, node *corev1.Node) error {
	return m.acquire(ctx, node)
}

func (m fakeLeaseManager) Release(ctx context.Context, nodeName string) error {
	return m.release(ctx, nodeName)
}

func readTestLease(ctx context.Context, node *corev1.Node) (*coordv1.Lease, error) {
	current := &coordv1.Lease{}
	err := k8sClient.Get(ctx, client.ObjectKey{Namespace: "node-coordination", Name: "node-" + node.Name}, current)
	return current, err
}

var _ = It("does not delete a Lease taken over after the ownership check", func() {
	node := getNode("lease-takeover-node")
	Expect(k8sClient.Create(ctx, node)).To(Succeed())
	DeferCleanup(k8sClient.Delete, ctx, node)
	Expect(r.LeaseManager.Acquire(ctx, node)).To(Succeed())
	held, err := readTestLease(ctx, node)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(k8sClient.Delete, ctx, held)

	watchClient, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
	Expect(err).NotTo(HaveOccurred())
	cl := interceptor.NewClient(watchClient, interceptor.Funcs{
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			taken := obj.(*coordv1.Lease).DeepCopy()
			taken.Spec.HolderIdentity = ptr.To("another-holder")
			Expect(cl.Update(ctx, taken)).To(Succeed())
			return cl.Delete(ctx, obj, opts...)
		},
	})
	manager, err := lease.NewManager(cl, LeaseHolderIdentity, LeaseDuration)
	Expect(err).NotTo(HaveOccurred())
	Expect(manager.Release(ctx, node.Name)).To(Satisfy(apiErrors.IsConflict))
	Expect(r.LeaseManager.Release(ctx, node.Name)).To(Succeed())
	current, err := readTestLease(ctx, node)
	Expect(err).NotTo(HaveOccurred())
	Expect(current.Spec.HolderIdentity).To(Equal(ptr.To("another-holder")))
})

func TestLeaseRenewal(t *testing.T) {
	lost := errors.New("lease update failed")
	for _, tc := range []struct {
		name string
		want error
	}{
		{name: "successful renewals and normal stop"},
		{name: "failure takes precedence over work cancellation", want: lost},
		{name: "request timeout", want: context.DeadlineExceeded},
		{name: "parent cancellation", want: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				node := getNode("node")
				started := make(chan struct{})
				calls := 0
				r := &NodeMaintenanceReconciler{LeaseManager: fakeLeaseManager{acquire: func(ctx context.Context, obj *corev1.Node) error {
					calls++
					deadline, ok := ctx.Deadline()
					if !ok || deadline.Sub(time.Now()) != LeaseRenewTimeout || obj.GetName() != "node" {
						t.Error("renewal did not use an isolated Node, the renewal timeout")
					}
					obj.SetName("mutated by fake")
					started <- struct{}{}
					if calls == 1 || (calls == 2 && tc.want == nil) {
						return nil
					}
					if tc.want == lost {
						return lost
					}
					<-ctx.Done()
					return ctx.Err()
				}}}
				wantCalls := 2
				if tc.want == nil {
					wantCalls++ // Stop while the third renewal is still in flight.
				}
				begin := time.Now()
				err := r.runWithLeaseRenewal(ctx, node, func(workCtx context.Context) error {
					node.Name = "changed by work"
					for i := 1; i <= wantCalls; i++ {
						<-started
						if elapsed := time.Since(begin); elapsed != time.Duration(i)*LeaseRenewInterval {
							t.Errorf("renewal %d ran at %v", i, elapsed)
						}
					}
					if workCtx.Err() != nil && tc.want == nil {
						t.Error("successful renewal canceled the operation")
					}
					if tc.want == context.Canceled {
						cancel()
					}
					if tc.want != nil {
						<-workCtx.Done()
						return workCtx.Err()
					}
					return nil
				})
				if !errors.Is(err, tc.want) || (tc.want == context.Canceled && err != context.Canceled) {
					t.Fatalf("runWithLeaseRenewal = %v; want error %v", err, tc.want)
				}
				if tc.want == context.DeadlineExceeded && time.Since(begin) != 2*LeaseRenewInterval+LeaseRenewTimeout {
					t.Fatal("renewal timeout did not cancel work at the request deadline")
				}
				if calls != wantCalls || (tc.want != context.Canceled && ctx.Err() != nil) {
					t.Fatalf("got %d renewals and parent error %v", calls, ctx.Err())
				}
			})
		})
	}
}

func TestAcquireLeaseTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		node := getNode("node")
		r := &NodeMaintenanceReconciler{LeaseManager: fakeLeaseManager{acquire: func(ctx context.Context, obj *corev1.Node) error {
			obj.SetName("mutated by fake")
			<-ctx.Done()
			return ctx.Err()
		}}}
		begin := time.Now()
		if err := r.acquireLease(t.Context(), node); !errors.Is(err, context.DeadlineExceeded) || time.Since(begin) != LeaseAcquireTimeout || node.Name != "node" {
			t.Fatalf("acquireLease: error = %v, elapsed = %v, node = %s", err, time.Since(begin), node.Name)
		}
	})
}
