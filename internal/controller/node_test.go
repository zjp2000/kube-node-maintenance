package controller

import (
	"context"
	"errors"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
	"github.com/zjp2000/kube-node-maintenance/pkg/utils"
)

var nodesResource = schema.GroupResource{Resource: "nodes"}

func TestPatchNodeWithRetry(t *testing.T) {
	conflict := apiErrors.NewConflict(nodesResource, "node", errors.New("version changed"))
	forbidden := apiErrors.NewForbidden(nodesResource, "node", errors.New("denied"))
	for _, tc := range []struct {
		name, cancelAt     string
		conflicts          int
		missing, noOp      bool
		replaced           bool
		patchErr           error
		wantErr            any
		wantGet, wantPatch int
	}{
		{name: "success", wantGet: 1, wantPatch: 1},
		{name: "one conflict", conflicts: 1, wantGet: 2, wantPatch: 2},
		{name: "multiple conflicts", conflicts: 3, wantGet: 4, wantPatch: 4},
		{name: "exhausted", conflicts: retry.DefaultRetry.Steps, wantErr: conflict, wantGet: retry.DefaultRetry.Steps, wantPatch: retry.DefaultRetry.Steps},
		{name: "forbidden", patchErr: forbidden, wantErr: forbidden, wantGet: 1, wantPatch: 1},
		{name: "request deadline", patchErr: context.DeadlineExceeded, wantErr: context.DeadlineExceeded, wantGet: 1, wantPatch: 1},
		{name: "replaced after conflict", conflicts: 1, replaced: true, wantErr: ContainSubstring("was replaced"), wantGet: 2, wantPatch: 1},
		{name: "missing", missing: true, wantErr: apiErrors.NewNotFound(nodesResource, "node"), wantGet: 1},
		{name: "canceled before read", cancelAt: "start", wantErr: context.Canceled},
		{name: "canceled before write", cancelAt: "mutate", wantErr: context.Canceled, wantGet: 1},
		{name: "canceled after conflict", cancelAt: "patch", conflicts: 1, wantErr: context.Canceled, wantGet: 1, wantPatch: 1},
		{name: "already satisfied on server", noOp: true, wantGet: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			node := getNode("node")
			node.UID, node.ResourceVersion = "original", "1"
			before := node.DeepCopy()
			persisted := node.DeepCopy()
			persisted.Spec.Unschedulable = tc.noOp
			persisted.ResourceVersion = "2"
			objects := []client.Object{persisted}
			if tc.missing {
				objects = nil
			}
			base := newLeaseTestReconciler(t, nil, interceptor.Funcs{}, objects...).Client.(client.WithWatch)
			key := client.ObjectKeyFromObject(node)
			gets, patches := 0, 0
			r := &NodeMaintenanceReconciler{
				APIReader: interceptor.NewClient(base, interceptor.Funcs{
					Get: func(readCtx context.Context, cl client.WithWatch, gotKey client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						gets++
						g.Expect(readCtx).To(BeIdenticalTo(ctx))
						g.Expect(gotKey).To(Equal(key))
						err := cl.Get(readCtx, gotKey, obj, opts...)
						if tc.replaced && gets > 1 {
							obj.SetUID("replacement")
						}
						return err
					},
				}),
				Client: interceptor.NewClient(base, interceptor.Funcs{
					Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
						t.Fatal("read through the cached client")
						return nil
					},
					Patch: func(writeCtx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
						patches++
						g.Expect(writeCtx).To(BeIdenticalTo(ctx))
						g.Expect(obj).NotTo(BeIdenticalTo(node))
						g.Expect(node).To(Equal(before), "caller object changed before a confirmed patch")
						if patches <= tc.conflicts {
							if tc.cancelAt == "patch" {
								cancel()
							}
							return conflict
						}
						if tc.patchErr != nil {
							return tc.patchErr
						}
						return cl.Patch(writeCtx, obj, patch, opts...)
					},
				}),
			}
			if tc.cancelAt == "start" {
				cancel()
			}
			changed, err := r.patchNodeWithRetry(ctx, node, func(latest *corev1.Node) bool {
				if tc.cancelAt == "mutate" {
					cancel()
				}
				if latest.Spec.Unschedulable {
					return false
				}
				latest.Spec.Unschedulable = true
				return true
			})
			g.Expect(gets).To(Equal(tc.wantGet))
			g.Expect(patches).To(Equal(tc.wantPatch))
			if tc.wantErr != nil {
				g.Expect(err).To(MatchError(tc.wantErr))
				g.Expect(changed).To(BeFalse())
				g.Expect(node).To(Equal(before))
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(changed).To(Equal(!tc.noOp))
			g.Expect(base.Get(ctx, key, persisted)).To(Succeed())
			g.Expect(node).To(Equal(persisted))
			g.Expect(node.ResourceVersion).NotTo(Equal(before.ResourceVersion))
			g.Expect(node.Spec.Unschedulable).To(BeTrue())
		})
	}
}

var builtinUnschedulableTaint = corev1.Taint{Key: "node.kubernetes.io/unschedulable", Effect: corev1.TaintEffectNoSchedule}

func TestSyncNodeMaintenance(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		initial, enabled, want bool
		original               v1beta1.SchedulingState
		conflicts, patches     int
		event, fails           bool
	}{
		{name: "enter from schedulable", enabled: true, want: true, patches: 1},
		{name: "enter from cordoned", initial: true, enabled: true, want: true, patches: 1},
		{name: "restore cordoned", initial: true, want: true, original: v1beta1.SchedulingCordoned, patches: 1},
		{name: "uncordon", initial: true, original: v1beta1.SchedulingUncordoned, patches: 1, event: true},
		{name: "uncordon after conflicts", initial: true, original: v1beta1.SchedulingUncordoned, conflicts: 2, patches: 3, event: true},
		{name: "no snapshot", initial: true, want: true},
		{name: "invalid snapshot", initial: true, want: true, original: "invalid", fails: true},
		{name: "failed uncordon", initial: true, original: v1beta1.SchedulingUncordoned, conflicts: retry.DefaultRetry.Steps, patches: retry.DefaultRetry.Steps, fails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			node := getNode("node")
			node.Spec.Unschedulable = tc.initial
			if !tc.enabled {
				node.Spec.Taints = append(node.Spec.Taints, builtinUnschedulableTaint, drainTaint)
			}
			key := client.ObjectKeyFromObject(node)
			patches := 0
			r := newLeaseTestReconciler(t, nil, interceptor.Funcs{
				Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					patches++
					updated := obj.(*corev1.Node)
					g.Expect(updated.Spec.Unschedulable).To(Equal(tc.want))
					g.Expect(hasMaintenanceTaint(updated, drainTaint)).To(Equal(tc.enabled), "cordon and taint share a patch")
					if patches <= tc.conflicts {
						if patches == 1 {
							latest := &corev1.Node{}
							g.Expect(cl.Get(ctx, key, latest)).To(Succeed())
							latest.Spec.ProviderID = "other-controller"
							g.Expect(cl.Update(ctx, latest)).To(Succeed())
						}
						return apiErrors.NewConflict(nodesResource, key.Name, errors.New("version changed"))
					}
					return cl.Patch(ctx, obj, patch, opts...)
				},
			}, node)
			err := r.syncNodeMaintenance(t.Context(), node, tc.enabled, tc.original)
			g.Expect(patches).To(Equal(tc.patches))
			if tc.fails {
				if tc.conflicts > 0 {
					g.Expect(err).To(Satisfy(apiErrors.IsConflict))
				} else {
					g.Expect(err).To(MatchError(ContainSubstring("invalid original scheduling state")))
				}
				g.Expect(node.Spec.Unschedulable).To(Equal(tc.initial))
				g.Expect(node.Spec.Taints).To(ContainElement(drainTaint))
			} else {
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(node.Spec.Unschedulable).To(Equal(tc.want))
				if tc.conflicts > 0 {
					g.Expect(node.Spec.ProviderID).To(Equal("other-controller"))
				}
			}
			g.Expect(hasMaintenanceTaint(node, builtinUnschedulableTaint)).To(Equal(!tc.enabled))
			g.Expect(node.Spec.Taints).To(ContainElement(getNode(node.Name).Spec.Taints[0]))
			events := r.Recorder.(*record.FakeRecorder).Events
			if tc.event {
				g.Expect(events).To(Receive(ContainSubstring(utils.EventReasonUncordonNode)))
			}
			g.Expect(events).To(BeEmpty())
		})
	}
}

var _ = It("reapplies taints after real Node status and spec conflicts", func() {
	retained := corev1.Taint{Key: drainTaint.Key, Effect: corev1.TaintEffectPreferNoSchedule}
	removed := corev1.Taint{Key: "test/removed", Effect: corev1.TaintEffectNoSchedule}
	added := corev1.Taint{Key: "test/added", Effect: corev1.TaintEffectNoSchedule}
	node := getNode("taint-conflict-node")
	node.Spec.Taints = []corev1.Taint{retained, removed, builtinUnschedulableTaint}
	Expect(k8sClient.Create(ctx, node)).To(Succeed())
	DeferCleanup(k8sClient.Delete, ctx, node)
	cl, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
	Expect(err).NotTo(HaveOccurred())
	reconciler := NodeMaintenanceReconciler{APIReader: r.APIReader, Recorder: r.Recorder}
	patches := 0
	reconciler.Client = interceptor.NewClient(cl, interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			patches++
			if patches <= 2 {
				latest := &corev1.Node{}
				Expect(cl.Get(ctx, client.ObjectKeyFromObject(obj), latest)).To(Succeed())
				if patches == 1 {
					latest.Status.NodeInfo.BootID = "other-boot"
					Expect(cl.Status().Update(ctx, latest)).To(Succeed())
				} else {
					latest.Spec.Taints = []corev1.Taint{retained, added, builtinUnschedulableTaint}
					latest.Spec.ProviderID = "test://concurrent-provider"
					Expect(cl.Update(ctx, latest)).To(Succeed())
				}
				writeErr := cl.Patch(ctx, obj, patch, opts...)
				Expect(writeErr).To(Satisfy(apiErrors.IsConflict))
				return writeErr
			}
			return cl.Patch(ctx, obj, patch, opts...)
		},
	})

	Expect(reconciler.syncNodeMaintenance(ctx, node, true, "")).To(Succeed())
	Expect(patches).To(Equal(3))
	Expect(node.Spec.Taints).To(Equal([]corev1.Taint{retained, added, builtinUnschedulableTaint, drainTaint}))
	Expect(node.Status.NodeInfo.BootID).To(Equal("other-boot"))
	Expect(node.Spec.ProviderID).To(Equal("test://concurrent-provider"))
	Expect(node.Spec.Unschedulable).To(BeTrue())
	node.Spec.Taints[len(node.Spec.Taints)-1].Value = "different-value"
	Expect(k8sClient.Update(ctx, node)).To(Succeed())
	Expect(reconciler.syncNodeMaintenance(ctx, node, true, "")).To(Succeed())
	Expect(patches).To(Equal(3))
	Expect(reconciler.syncNodeMaintenance(ctx, node, false, v1beta1.SchedulingUncordoned)).To(Succeed())
	Expect(patches).To(Equal(4))
	Expect(node.Spec.Unschedulable).To(BeFalse())
	Expect(node.Spec.Taints).To(Equal([]corev1.Taint{retained, added, builtinUnschedulableTaint}))
	Expect(reconciler.syncNodeMaintenance(ctx, node, false, v1beta1.SchedulingUncordoned)).To(Succeed())
	Expect(patches).To(Equal(4))
})
