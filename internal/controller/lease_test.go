package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	coordv1 "k8s.io/api/coordination/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type fakeLeaseManager struct {
	request func(context.Context, client.Object, time.Duration) error
	get     func(context.Context, client.Object) (*coordv1.Lease, error)
}

func (m fakeLeaseManager) RequestLease(ctx context.Context, obj client.Object, duration time.Duration) error {
	return m.request(ctx, obj, duration)
}

func (m fakeLeaseManager) GetLease(ctx context.Context, obj client.Object) (*coordv1.Lease, error) {
	return m.get(ctx, obj)
}

var _ = It("does not delete a Lease taken over after the ownership check", func() {
	node := getNode("lease-takeover-node")
	Expect(k8sClient.Create(ctx, node)).To(Succeed())
	DeferCleanup(k8sClient.Delete, ctx, node)
	Expect(r.LeaseManager.RequestLease(ctx, node, LeaseDuration)).To(Succeed())
	held, err := r.LeaseManager.GetLease(ctx, node)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(k8sClient.Delete, ctx, held)

	reconciler := NodeMaintenanceReconciler{Client: r.Client}
	reconciler.LeaseManager = fakeLeaseManager{get: func(ctx context.Context, obj client.Object) (*coordv1.Lease, error) {
		before, err := r.LeaseManager.GetLease(ctx, obj)
		Expect(err).NotTo(HaveOccurred())
		taken := before.DeepCopy()
		taken.Spec.HolderIdentity = ptr.To("another-holder")
		Expect(k8sClient.Update(ctx, taken)).To(Succeed())
		return before, nil
	}}
	Expect(reconciler.releaseLease(ctx, node)).To(Satisfy(apiErrors.IsConflict))
	Expect(r.releaseLease(ctx, node)).To(Succeed())
	current, err := r.LeaseManager.GetLease(ctx, node)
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
				r := &NodeMaintenanceReconciler{LeaseManager: fakeLeaseManager{request: func(ctx context.Context, obj client.Object, duration time.Duration) error {
					calls++
					deadline, ok := ctx.Deadline()
					if !ok || deadline.Sub(time.Now()) != LeaseRenewTimeout || duration != LeaseDuration || obj.GetName() != "node" {
						t.Error("renewal did not use an isolated Node, the renewal timeout and Lease duration")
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
				wantResult := ctrl.Result{RequeueAfter: maintenanceCheckInterval}
				result, err := r.runWithLeaseRenewal(ctx, node, func(workCtx context.Context) (ctrl.Result, error) {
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
						return ctrl.Result{}, workCtx.Err()
					}
					return wantResult, nil
				})
				if !errors.Is(err, tc.want) || (tc.want == context.Canceled && err != context.Canceled) || (tc.want == nil && result != wantResult) {
					t.Fatalf("runWithLeaseRenewal = %v, %v; want error %v", result, err, tc.want)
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
		r := &NodeMaintenanceReconciler{LeaseManager: fakeLeaseManager{request: func(ctx context.Context, obj client.Object, duration time.Duration) error {
			obj.SetName("mutated by fake")
			if duration != LeaseDuration {
				return fmt.Errorf("unexpected Lease duration %v", duration)
			}
			<-ctx.Done()
			return ctx.Err()
		}}}
		begin := time.Now()
		if err := r.acquireLease(t.Context(), node); !errors.Is(err, context.DeadlineExceeded) || time.Since(begin) != LeaseAcquireTimeout || node.Name != "node" {
			t.Fatalf("acquireLease: error = %v, elapsed = %v, node = %s", err, time.Since(begin), node.Name)
		}
	})
}
