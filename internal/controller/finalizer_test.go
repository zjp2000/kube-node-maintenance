package controller

import (
	"context"
	"testing"

	. "github.com/onsi/gomega"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
	"github.com/zjp2000/kube-node-maintenance/pkg/utils"
)

func TestFinalizerPatch(t *testing.T) {
	resource := schema.GroupResource{Group: v1beta1.GroupVersion.Group, Resource: "nodemaintenances"}
	const own = v1beta1.NodeMaintenanceFinalizer
	const foreign = "test/blocker"
	const concurrent = "test/concurrent"
	for _, tc := range []struct {
		name        string
		remove      bool
		fault       string
		conflict    bool
		wantPatches int
		wantErr     any
		wantEvent   string
	}{
		{name: "add", wantPatches: 1, wantEvent: utils.EventReasonBeginMaintenance},
		{name: "remove", remove: true, wantPatches: 1, wantEvent: utils.EventReasonRemovedMaintenance},
		{name: "add conflicts with concurrent finalizer", conflict: true, wantPatches: 1},
		{name: "remove conflicts with concurrent finalizer", remove: true, conflict: true, wantPatches: 1},
		{name: "already added", fault: "no-op"},
		{name: "already removed", remove: true, fault: "no-op"},
		{name: "already deleted", remove: true, fault: "missing", wantPatches: 1},
		{name: "deleted during removal", remove: true, fault: "vanished", wantPatches: 1},
		{name: "add to missing CR", fault: "missing", wantPatches: 1, wantErr: apiErrors.NewNotFound(resource, "node")},
		{name: "replaced after conflict", fault: "UID", conflict: true, wantPatches: 1},
		{name: "generation changed after conflict", fault: "generation", conflict: true, wantPatches: 1},
		{name: "status changed after conflict", fault: "status", conflict: true, wantPatches: 1},
		{name: "deletion starts after conflict", fault: "deleting", conflict: true, wantPatches: 1},
		{name: "add after deletion", fault: "already deleting", wantErr: ContainSubstring("is being deleted")},
		{name: "remove before deletion", fault: "not deleting", remove: true, wantErr: ContainSubstring("is not being deleted")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			nm, _ := leaseTestObjects(tc.remove)
			if nm.DeletionTimestamp != nil {
				ts := metav1.Unix(1, 0)
				nm.DeletionTimestamp = &ts
			}
			nm.UID, nm.ResourceVersion, nm.Generation = "original", "1", 1
			nm.Finalizers = append(nm.Finalizers, foreign)
			if tc.remove && tc.conflict {
				nm.Finalizers = append(nm.Finalizers, concurrent)
			}
			latest := nm.DeepCopy()
			if tc.fault == "no-op" {
				latest.Finalizers = []string{foreign}
				if !tc.remove {
					latest.Finalizers = append(latest.Finalizers, own)
				}
			}
			if tc.fault == "already deleting" {
				now := metav1.Now()
				latest.DeletionTimestamp = &now
			}
			if tc.fault == "not deleting" {
				latest.DeletionTimestamp = nil
			}
			latest.DeepCopyInto(nm)
			objects := []client.Object{latest}
			if tc.fault == "missing" {
				objects = nil
			}
			key := client.ObjectKeyFromObject(nm)
			gets, patches := 0, 0
			r := newLeaseTestReconciler(t, nil, interceptor.Funcs{
				Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					gets++
					return cl.Get(ctx, key, obj, opts...)
				},
				Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					patches++
					if tc.fault == "vanished" {
						return apiErrors.NewNotFound(resource, key.Name)
					}
					if tc.conflict && patches == 1 {
						g.Expect(cl.Get(ctx, key, latest)).To(Succeed())
						if tc.remove {
							latest.Finalizers = latest.Finalizers[:len(latest.Finalizers)-1]
						} else {
							latest.Finalizers = append(latest.Finalizers, concurrent)
						}
						latest.Annotations = map[string]string{"test/concurrent": "keep"}
						if tc.fault == "generation" {
							latest.Generation++
							latest.Spec.Reason = "changed"
						}
						if tc.fault == "UID" {
							latest.Finalizers = nil
							g.Expect(cl.Update(ctx, latest)).To(Succeed())
							g.Expect(cl.Delete(ctx, latest)).To(Succeed())
							latest.ResourceVersion = ""
							latest.Finalizers = []string{concurrent}
							latest.UID = "replacement"
							g.Expect(cl.Create(ctx, latest)).To(Succeed())
							// Fake resource versions start over on Create.
							g.Expect(cl.Update(ctx, latest)).To(Succeed())
						} else {
							g.Expect(cl.Update(ctx, latest)).To(Succeed())
						}
						switch tc.fault {
						case "deleting":
							g.Expect(cl.Delete(ctx, latest)).To(Succeed())
							g.Expect(cl.Get(ctx, key, latest)).To(Succeed())
						case "status":
							latest.Status.PendingEvictions = testPodRefs("new-pod")
							g.Expect(cl.Status().Update(ctx, latest)).To(Succeed())
						}
					}
					return cl.Patch(ctx, obj, patch, opts...)
				},
			}, objects...)

			before := nm.DeepCopy()
			var err error
			if tc.remove {
				err = r.removeFinalizer(ctx, nm)
			} else {
				err = r.ensureFinalizer(ctx, nm)
			}
			g.Expect(patches).To(Equal(tc.wantPatches))
			g.Expect(gets).To(BeZero(), "use the resource version already read by Reconcile")
			switch {
			case tc.conflict:
				g.Expect(apiErrors.IsConflict(err)).To(BeTrue())
				g.Expect(nm).To(Equal(before))
				persisted := &v1beta1.NodeMaintenance{}
				g.Expect(r.Get(ctx, key, persisted)).To(Succeed())
				g.Expect(persisted).To(Equal(latest))
			case tc.wantErr != nil:
				g.Expect(err).To(MatchError(tc.wantErr))
				g.Expect(nm).To(Equal(before))
			case tc.fault == "missing" || tc.fault == "vanished":
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(nm).To(Equal(before))
			default:
				g.Expect(err).NotTo(HaveOccurred())
				persisted := &v1beta1.NodeMaintenance{}
				g.Expect(r.Get(ctx, key, persisted)).To(Succeed())
				g.Expect(nm).To(Equal(persisted))
				g.Expect(nm.Finalizers).To(ContainElement(foreign))
				if tc.remove {
					g.Expect(nm.Finalizers).NotTo(ContainElement(own))
				} else {
					g.Expect(nm.Finalizers).To(ContainElement(own))
				}
				g.Expect(nm.Spec).To(Equal(before.Spec))
				g.Expect(nm.Status).To(Equal(before.Status))
			}

			events := r.Recorder.(*record.FakeRecorder).Events
			if tc.wantEvent != "" {
				g.Expect(events).To(Receive(ContainSubstring(tc.wantEvent)))
			}
			g.Expect(events).To(BeEmpty())
		})
	}
}
