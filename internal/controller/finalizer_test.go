package controller

import (
	"context"
	"errors"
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

func TestSyncFinalizer(t *testing.T) {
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
		{name: "add after conflict", conflict: true, wantPatches: 2, wantEvent: utils.EventReasonBeginMaintenance},
		{name: "remove after conflict", remove: true, conflict: true, wantPatches: 2, wantEvent: utils.EventReasonRemovedMaintenance},
		{name: "already added", fault: "no-op"},
		{name: "already removed", remove: true, fault: "no-op"},
		{name: "already deleted", remove: true, fault: "missing"},
		{name: "deleted during removal", remove: true, fault: "vanished", wantPatches: 1},
		{name: "add to missing CR", fault: "missing", wantErr: apiErrors.NewNotFound(resource, "node")},
		{name: "replaced after conflict", fault: "UID", conflict: true, wantPatches: 1, wantErr: ContainSubstring("was replaced")},
		{name: "generation changed after conflict", fault: "generation", conflict: true, wantPatches: 1, wantErr: ContainSubstring("generation changed")},
		{name: "status changed after conflict", fault: "status", conflict: true, wantPatches: 1, wantErr: ContainSubstring("status changed")},
		{name: "deletion starts after conflict", fault: "deleting", conflict: true, wantPatches: 1, wantErr: ContainSubstring("is being deleted")},
		{name: "remove before deletion", fault: "not deleting", remove: true, wantErr: ContainSubstring("is not being deleted")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			nm, _ := leaseTestObjects(tc.remove)
			readyCondition(&nm.Status).LastTransitionTime = metav1.Unix(1, 0)
			nm.UID, nm.ResourceVersion, nm.Generation = "original", "1", 1
			nm.Finalizers = append(nm.Finalizers, foreign)
			if tc.remove && tc.conflict {
				nm.Finalizers = append(nm.Finalizers, concurrent)
			}
			latest := nm.DeepCopy()
			latest.ResourceVersion = "2"
			if tc.fault == "no-op" {
				latest.Finalizers = []string{foreign}
				if !tc.remove {
					latest.Finalizers = append(latest.Finalizers, own)
				}
			}
			if tc.fault == "not deleting" {
				latest.DeletionTimestamp = nil
			}
			objects := []client.Object{latest}
			if tc.fault == "missing" {
				objects = nil
			}
			key := client.ObjectKeyFromObject(nm)
			gets, patches := 0, 0
			r := newLeaseTestReconciler(t, nil, interceptor.Funcs{
				Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					gets++
					err := cl.Get(ctx, key, obj, opts...)
					if gets == 2 && tc.fault == "UID" {
						obj.SetUID("replacement")
					}
					return err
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
						g.Expect(cl.Update(ctx, latest)).To(Succeed())
						switch tc.fault {
						case "deleting":
							g.Expect(cl.Delete(ctx, latest)).To(Succeed())
						case "status":
							latest.Status.PendingEvictions = testPodRefs("new-pod")
							g.Expect(cl.Status().Update(ctx, latest)).To(Succeed())
						}
						return apiErrors.NewConflict(resource, key.Name, errors.New("version changed"))
					}
					return cl.Patch(ctx, obj, patch, opts...)
				},
			}, objects...)

			before := nm.DeepCopy()
			err := r.syncFinalizer(ctx, nm, !tc.remove)
			g.Expect(patches).To(Equal(tc.wantPatches))
			if tc.conflict {
				g.Expect(gets).To(Equal(2))
			} else {
				g.Expect(gets).To(Equal(1))
			}
			if tc.wantErr != nil {
				g.Expect(err).To(MatchError(tc.wantErr))
				g.Expect(nm).To(Equal(before))
			} else {
				g.Expect(err).NotTo(HaveOccurred())
				if tc.fault == "missing" || tc.fault == "vanished" {
					g.Expect(nm).To(Equal(before))
				} else {
					persisted := &v1beta1.NodeMaintenance{}
					g.Expect(r.Get(ctx, key, persisted)).To(Succeed())
					g.Expect(nm).To(Equal(persisted))
					g.Expect(nm.ResourceVersion).NotTo(Equal(before.ResourceVersion))
					g.Expect(nm.Finalizers).To(ContainElement(foreign))
					if tc.remove {
						g.Expect(nm.Finalizers).NotTo(ContainElement(own))
					} else {
						g.Expect(nm.Finalizers).To(ContainElement(own))
					}
					if tc.conflict {
						if tc.remove {
							g.Expect(nm.Finalizers).NotTo(ContainElement(concurrent))
						} else {
							g.Expect(nm.Finalizers).To(ContainElement(concurrent))
						}
						g.Expect(nm.Annotations).To(HaveKeyWithValue("test/concurrent", "keep"))
					}
					g.Expect(nm.Spec).To(Equal(before.Spec))
					g.Expect(nm.Status).To(Equal(latest.Status))
				}
			}
			events := r.Recorder.(*record.FakeRecorder).Events
			if tc.wantEvent != "" {
				g.Expect(events).To(Receive(ContainSubstring(tc.wantEvent)))
			}
			g.Expect(events).To(BeEmpty())
		})
	}
}
