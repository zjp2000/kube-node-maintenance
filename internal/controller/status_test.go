package controller

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
)

func expectReady(g Gomega, nm *v1beta1.NodeMaintenance, status metav1.ConditionStatus, reason string) *metav1.Condition {
	ready := readyCondition(&nm.Status)
	g.ExpectWithOffset(1, ready).NotTo(BeNil())
	g.ExpectWithOffset(1, ready.Status).To(Equal(status))
	g.ExpectWithOffset(1, ready.Reason).To(Equal(reason))
	g.ExpectWithOffset(1, ready.ObservedGeneration).To(Equal(nm.Generation))
	g.ExpectWithOffset(1, ready.LastTransitionTime).NotTo(BeZero())
	return ready
}

func testPodRefs(names ...string) (refs []v1beta1.PodReference) {
	for _, name := range names {
		refs = append(refs, v1beta1.PodReference{Namespace: testNamespace, Name: name, UID: testPodUID(name)})
	}
	return refs
}

func TestReadyConditionTransition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		nm := getTestNM(drainTestNode)
		nm.Generation = 1
		setReadyCondition(nm, metav1.ConditionFalse, reasonDraining, "draining")
		first := expectReady(g, nm, metav1.ConditionFalse, reasonDraining).DeepCopy()
		time.Sleep(time.Second)
		setReadyCondition(nm, metav1.ConditionFalse, reasonDraining, "draining")
		g.Expect(nm.Status.Conditions).To(Equal([]metav1.Condition{*first}))

		nm.Generation++
		setReadyCondition(nm, metav1.ConditionFalse, reasonEvictionBlocked, "blocked")
		ready := expectReady(g, nm, metav1.ConditionFalse, reasonEvictionBlocked)
		g.Expect(ready.Message).To(Equal("blocked"))
		g.Expect(ready.LastTransitionTime).To(Equal(first.LastTransitionTime))
		g.Expect(nm.Status.Conditions).To(HaveLen(1))

		setReadyCondition(nm, metav1.ConditionTrue, reasonMaintenanceActive, messageMaintenanceActive)
		ready = expectReady(g, nm, metav1.ConditionTrue, reasonMaintenanceActive)
		g.Expect(ready.LastTransitionTime.After(first.LastTransitionTime.Time)).To(BeTrue())
		g.Expect(nm.Status.Conditions).To(HaveLen(1))
	})
}

func TestReadyConditionBoundsErrorMessage(t *testing.T) {
	g := NewWithT(t)
	nm := getTestNM(drainTestNode)
	setReadyCondition(nm, metav1.ConditionUnknown, reasonReconcileError, strings.Repeat("错", 32768))
	message := readyCondition(&nm.Status).Message
	g.Expect(message).To(HavePrefix("错错"))
	g.Expect(message).To(HaveSuffix("..."))
	g.Expect(len(message)).To(BeNumerically("<=", 32768))
	g.Expect(utf8.ValidString(message)).To(BeTrue())
}

func TestObservationRequiresConfirmedDrainAndLease(t *testing.T) {
	g := NewWithT(t)
	nm := getTestNM(drainTestNode)
	nm.Status.OriginalScheduling = v1beta1.SchedulingUncordoned
	nm.Status.PendingEvictions = testPodRefs("old-pod")
	nm.Status.TerminatingPods = testPodRefs("terminating")
	nm.Status.BlockedEvictions = testPodRefs("old-pod")
	applyMaintenanceObservation(nm, nil, nil)
	expectReady(g, nm, metav1.ConditionUnknown, reasonReconcileError)
	g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("old-pod")))
	g.Expect(nm.Status.TerminatingPods).To(Equal(testPodRefs("terminating")))
	g.Expect(nm.Status.BlockedEvictions).To(Equal(testPodRefs("old-pod")))

	applyMaintenanceObservation(nm, &DrainResult{}, leaseRenewalError{errors.New("lost")})
	expectReady(g, nm, metav1.ConditionUnknown, reasonLeaseLost)
	g.Expect(nm.Status.PendingEvictions).To(BeEmpty(), "keep the trusted inventory, but don't report Ready")
	g.Expect(nm.Status.BlockedEvictions).To(BeEmpty())
	g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
}

func TestPendingEvictionsSortsPodReferences(t *testing.T) {
	g := NewWithT(t)
	nm := getTestNM(drainTestNode)
	pods := []corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{Namespace: "z", Name: "same"}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "a", Name: "same"}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "a", Name: "first"}},
	}
	applyMaintenanceObservation(nm, &DrainResult{PendingPods: pods}, nil)
	g.Expect(nm.Status.PendingEvictions).To(Equal(GetPodRefList([]corev1.Pod{pods[2], pods[1], pods[0]})))
}

func TestReconcilePersistsSnapshotBeforeNodePatch(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	nm, node := leaseTestObjects(false)
	nm.Status = v1beta1.NodeMaintenanceStatus{PendingEvictions: testPodRefs("previous")}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
	apiErr := errors.New("API unavailable")
	failFinalizer, failList, failSnapshot := true, false, true
	leaseRequests, snapshotWrites, writes := 0, 0, 0
	conflict := apiErrors.NewConflict(schema.GroupResource{Group: v1beta1.GroupVersion.Group, Resource: "nodemaintenances"}, nm.Name, errors.New("status changed"))
	lm := fakeLeaseManager{acquire: func(context.Context, *corev1.Node) error {
		leaseRequests++
		return nil
	}}
	r := newLeaseTestReconciler(t, lm, interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*v1beta1.NodeMaintenance); ok {
				if failFinalizer {
					return apiErr
				}
				return cl.Patch(ctx, obj, patch, opts...)
			}
			persisted := &v1beta1.NodeMaintenance{}
			g.Expect(cl.Get(ctx, req.NamespacedName, persisted)).To(Succeed())
			g.Expect(persisted.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
			return cl.Patch(ctx, obj, patch, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			g.Expect(sub).To(Equal("status"))
			g.Expect((&client.SubResourceUpdateOptions{}).ApplyOptions(opts).UpdateOptions.FieldValidation).To(Equal(metav1.FieldValidationStrict))
			writes++
			current := obj.(*v1beta1.NodeMaintenance)
			if readyCondition(&current.Status) == nil {
				g.Expect(current.Status.OriginalScheduling).NotTo(BeEmpty(), "no standalone initialization write")
			}
			if failSnapshot && obj.(*v1beta1.NodeMaintenance).Status.OriginalScheduling != "" {
				snapshotWrites++
				return conflict
			}
			return cl.SubResource(sub).Update(ctx, obj, opts...)
		},
	}, nm, node)
	server := newDrainTestServer(drainTestPods(node.Name, 1)...)
	r.DrainManager = newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
		path := req.URL.Path
		if failSnapshot && strings.HasSuffix(path, "/eviction") {
			t.Error("eviction attempted before saving the snapshot")
		}
		if failList && path == "/api/v1/pods" {
			return nil, errors.New("cannot list pods")
		}
		return server.roundTrip(req)
	}, DefaultDrainConfig())

	_, err := r.Reconcile(ctx, req)
	g.Expect(err).To(MatchError(apiErr))
	g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
	g.Expect(nm.Finalizers).To(BeEmpty())
	g.Expect(nm.Annotations).To(BeEmpty())
	g.Expect(nm.Status.OriginalScheduling).To(BeEmpty())
	g.Expect(nm.Status.Conditions).To(BeEmpty())
	g.Expect(server.lists.Load()).To(BeZero())
	g.Expect(leaseRequests).To(BeZero())

	g.Expect(writes).To(BeZero())

	failFinalizer = false
	_, err = r.Reconcile(ctx, req)
	g.Expect(errors.Is(err, conflict)).To(BeTrue())
	g.Expect(snapshotWrites).To(Equal(1), "snapshot Conflict must not be retried locally")
	g.Expect(writes).To(Equal(1), "do not write an observation with the stale resource version")
	g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
	g.Expect(nm.Status.Conditions).To(BeEmpty())
	g.Expect(nm.Status.OriginalScheduling).To(BeEmpty())
	g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("previous")))
	g.Expect(server.lists.Load()).To(BeZero(), "must not start drain when snapshot persistence fails")
	g.Expect(r.Get(ctx, client.ObjectKeyFromObject(node), node)).To(Succeed())
	g.Expect(node.Spec.Unschedulable).To(BeFalse())
	g.Expect(node.Spec.Taints).NotTo(ContainElement(drainTaint))

	failSnapshot, failList = false, true
	writes = 0
	result, err := r.Reconcile(ctx, req)
	g.Expect(err).To(MatchError(ContainSubstring("cannot list pods")))
	g.Expect(result).To(Equal(ctrl.Result{}))
	g.Expect(writes).To(Equal(2), "only snapshot persistence and the observation")
	g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
	ready := expectReady(g, nm, metav1.ConditionUnknown, reasonReconcileError)
	g.Expect(ready.Message).To(ContainSubstring("cannot list pods"))
	g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("previous")))
	g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))

	failList = false
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(PendingRequeueInterval))
	g.Expect(writes).To(Equal(3), "a later reconcile writes at most one observation")
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(MaintenanceCheckInterval))
	g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
	expectReady(g, nm, metav1.ConditionTrue, reasonMaintenanceActive)
	g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
}

func TestReconcileResumesFromPersistedSnapshot(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	nm, node := leaseTestObjects(false)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
	nodeKey := client.ObjectKeyFromObject(node)
	node.Spec.Unschedulable = true
	lostResponse := errors.New("snapshot response lost")
	phase, patches := 0, 0
	cordonCtx, stopAfterCordon := context.WithCancel(ctx)
	defer stopAfterCordon()

	var r *NodeMaintenanceReconciler
	lm := fakeLeaseManager{
		acquire: func(ctx context.Context, obj *corev1.Node) error {
			if phase == 0 {
				// The first Node read is stale by the time the Lease is acquired.
				latest := obj
				latest.Spec.Unschedulable = false
				return r.Update(ctx, latest)
			}
			return nil
		},
		release: func(context.Context, string) error { return nil },
	}
	r = newLeaseTestReconciler(t, lm, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if phase == 0 && obj.(*v1beta1.NodeMaintenance).Status.OriginalScheduling != "" {
				// Commit without returning the updated object, as with a lost response.
				g.Expect(cl.SubResource(sub).Update(ctx, obj.DeepCopyObject().(client.Object), opts...)).To(Succeed())
				return lostResponse
			}
			return cl.SubResource(sub).Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			node, ok := obj.(*corev1.Node)
			if !ok {
				return cl.Patch(ctx, obj, patch, opts...)
			}
			patches++
			if err := cl.Patch(ctx, node, patch, opts...); err != nil {
				return err
			}
			if phase == 1 && node.Spec.Unschedulable {
				stopAfterCordon()
			}
			return nil
		},
	}, nm, node)
	server := newDrainTestServer(drainTestPods(node.Name, 1)...)
	r.DrainManager = newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
		if phase == 0 || (phase == 1 && strings.HasSuffix(req.URL.Path, "/eviction")) {
			t.Errorf("unexpected drain acquire: %s %s", req.Method, req.URL.Path)
		}
		return server.roundTrip(req)
	}, DefaultDrainConfig())

	_, err := r.Reconcile(ctx, req)
	g.Expect(err).To(MatchError(lostResponse))
	g.Expect(patches).To(BeZero())
	g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
	g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))

	phase = 1
	// Restart with the persisted API state.
	restarted := &NodeMaintenanceReconciler{Client: r.Client, APIReader: r.APIReader, DrainManager: r.DrainManager,
		LeaseManager: r.LeaseManager, Recorder: r.Recorder}
	_, err = restarted.Reconcile(cordonCtx, req)
	g.Expect(err).To(MatchError(context.Canceled))
	g.Expect(patches).To(Equal(1))
	g.Expect(r.Get(ctx, nodeKey, node)).To(Succeed())
	g.Expect(node.Spec.Unschedulable).To(BeTrue())

	phase = 2
	for round := range 3 {
		result, err := restarted.Reconcile(ctx, req)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
		if round == 0 {
			g.Expect(result.RequeueAfter).To(Equal(PendingRequeueInterval))
			expectReady(g, nm, metav1.ConditionFalse, reasonDraining)
		} else {
			g.Expect(result.RequeueAfter).To(Equal(MaintenanceCheckInterval))
			expectReady(g, nm, metav1.ConditionTrue, reasonMaintenanceActive)
		}
		g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
	}
	g.Expect(patches).To(Equal(1), "recovery must not rewrite the already-cordoned node")

	g.Expect(r.Delete(ctx, nm)).To(Succeed())
	_, err = restarted.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(r.Get(ctx, nodeKey, node)).To(Succeed())
	g.Expect(node.Spec.Unschedulable).To(BeFalse())
	g.Expect(node.Spec.Taints).To(Equal(getNode(node.Name).Spec.Taints))
}

func TestReconcilePreservesInventoryOnNodeGetError(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status metav1.ConditionStatus
		reason string
	}{
		{apiErrors.NewNotFound(schema.GroupResource{Resource: "nodes"}, "node"), metav1.ConditionFalse, reasonNodeNotFound},
		{apiErrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, "node", errors.New("denied")), metav1.ConditionUnknown, reasonReconcileError},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			g := NewWithT(t)
			ctx := t.Context()
			nm, _ := leaseTestObjects(false)
			nm.Status.OriginalScheduling = v1beta1.SchedulingUncordoned
			nm.Status.PendingEvictions = testPodRefs("old-pod")
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
			r := newLeaseTestReconciler(t, nil, interceptor.Funcs{
				Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*corev1.Node); ok {
						return tc.err
					}
					return cl.Get(ctx, key, obj, opts...)
				},
			}, nm)
			result, err := r.Reconcile(ctx, req)
			g.Expect(result).To(Equal(ctrl.Result{}))
			if tc.reason == reasonNodeNotFound {
				g.Expect(err).NotTo(HaveOccurred())
			} else {
				g.Expect(apiErrors.IsForbidden(err)).To(BeTrue())
			}
			g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
			g.Expect(nm.Finalizers).To(BeEmpty())
			ready := expectReady(g, nm, tc.status, tc.reason)
			g.Expect(ready.Message).To(Equal(tc.err.Error()))
			g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("old-pod")))
			g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
		})
	}
}
