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
		refs = append(refs, v1beta1.PodReference{Namespace: testNamespace, Name: name})
	}
	return refs
}

func TestReadyConditionTransition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		nm := getTestNM("maintenance", drainTestNode)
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
	nm := getTestNM("maintenance", drainTestNode)
	setReadyCondition(nm, metav1.ConditionUnknown, reasonReconcileError, strings.Repeat("错", 32768))
	message := readyCondition(&nm.Status).Message
	g.Expect(message).To(HavePrefix("错错"))
	g.Expect(message).To(HaveSuffix("..."))
	g.Expect(len(message)).To(BeNumerically("<=", 32768))
	g.Expect(utf8.ValidString(message)).To(BeTrue())
}

func TestObservationRequiresConfirmedDrainAndLease(t *testing.T) {
	g := NewWithT(t)
	nm := getTestNM("maintenance", drainTestNode)
	nm.Status.OriginalScheduling = v1beta1.SchedulingUncordoned
	nm.Status.PendingEvictions = testPodRefs("old-pod")
	completed := DrainResult{PendingKnown: true, Completed: true}
	applyMaintenanceObservation(nm, completed, false, nil)
	g.Expect(nm.Status.Conditions).To(BeEmpty())
	g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("old-pod")))

	applyMaintenanceObservation(nm, completed, true, leaseRenewalError{errors.New("lost")})
	expectReady(g, nm, metav1.ConditionUnknown, reasonLeaseLost)
	g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("old-pod")))
	g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))

	applyMaintenanceObservation(nm, DrainResult{Completed: true}, true, nil)
	expectReady(g, nm, metav1.ConditionUnknown, reasonDrainError)
	g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("old-pod")))
}

func TestPendingEvictionsSortsPodReferences(t *testing.T) {
	g := NewWithT(t)
	status := v1beta1.NodeMaintenanceStatus{}
	pods := []corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{Namespace: "z", Name: "same"}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "a", Name: "same"}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "a", Name: "first"}},
	}
	updatePendingEvictions(&status, DrainResult{PendingKnown: true, PendingPods: pods})
	g.Expect(status.PendingEvictions).To(Equal(GetPodRefList([]corev1.Pod{pods[2], pods[1], pods[0]})))
}

func TestReconcileRetriesStatusInitialization(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	nm, node := leaseTestObjects(false)
	nm.Status = v1beta1.NodeMaintenanceStatus{PendingEvictions: testPodRefs("previous")}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
	apiErr := errors.New("status unavailable")
	failWrite, failList, failSnapshot := true, true, true
	lm := fakeLeaseManager{request: func(context.Context, client.Object, time.Duration) error { return nil }}
	r := newLeaseTestReconciler(t, lm, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if failWrite || (failSnapshot && obj.(*v1beta1.NodeMaintenance).Status.OriginalScheduling == v1beta1.SchedulingUncordoned) {
				return apiErr
			}
			return cl.SubResource(sub).Update(ctx, obj, opts...)
		},
	}, nm, node)
	base := r.MgrConfig.Transport
	server := newDrainTestServer()
	r.MgrConfig.Transport = leaseTestTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/api/v1/pods" {
			if failList {
				return nil, errors.New("cannot list pods")
			}
			return server.roundTrip(req)
		}
		return base.RoundTrip(req)
	})

	_, err := r.Reconcile(ctx, req)
	g.Expect(errors.Is(err, apiErr)).To(BeTrue())
	g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
	g.Expect(nm.Finalizers).To(ContainElement(v1beta1.NodeMaintenanceFinalizer))
	g.Expect(nm.Status.OriginalScheduling).To(BeEmpty())

	failWrite = false
	result, err := r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(DrainErrorRequeueInterval))
	g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
	ready := expectReady(g, nm, metav1.ConditionUnknown, reasonInitializationFailed)
	g.Expect(ready.Message).To(ContainSubstring("cannot list pods"))
	g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("previous")))
	g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingPending))

	failList = false
	_, err = r.Reconcile(ctx, req)
	g.Expect(errors.Is(err, apiErr)).To(BeTrue())
	g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
	expectReady(g, nm, metav1.ConditionUnknown, reasonReconcileError)
	g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingPending))
	g.Expect(r.Get(ctx, client.ObjectKeyFromObject(node), node)).To(Succeed())
	g.Expect(node.Spec.Unschedulable).To(BeFalse())
	g.Expect(node.Spec.Taints).NotTo(ContainElement(drainTaint))

	failSnapshot = false
	result, err = r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(maintenanceCheckInterval))
	g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
	expectReady(g, nm, metav1.ConditionTrue, reasonMaintenanceActive)
	g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
}

func TestReconcileDoesNotInventLegacySnapshot(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	nm, node := leaseTestObjects(false)
	nm.Finalizers = []string{v1beta1.NodeMaintenanceFinalizer}
	nm.Status = v1beta1.NodeMaintenanceStatus{}
	node.Spec.Unschedulable = true
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)}
	lm := fakeLeaseManager{request: func(context.Context, client.Object, time.Duration) error { return nil }}
	r := newLeaseTestReconciler(t, lm, interceptor.Funcs{}, nm, node)
	base := r.MgrConfig.Transport
	server := newDrainTestServer()
	r.MgrConfig.Transport = leaseTestTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/api/v1/pods" {
			return server.roundTrip(req)
		}
		return base.RoundTrip(req)
	})

	_, err := r.Reconcile(ctx, req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
	expectReady(g, nm, metav1.ConditionTrue, reasonMaintenanceActive)
	g.Expect(nm.Status.OriginalScheduling).To(BeEmpty())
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
			r := newLeaseTestReconciler(t, nil, interceptor.Funcs{}, nm)
			r.MgrConfig.Transport = leaseTestTransport(func(*http.Request) (*http.Response, error) {
				status := tc.err.(*apiErrors.StatusError)
				return leaseTestResponse(int(status.ErrStatus.Code), &status.ErrStatus)
			})
			result, err := r.Reconcile(ctx, req)
			g.Expect(result).To(Equal(ctrl.Result{}))
			if tc.reason == reasonNodeNotFound {
				g.Expect(err).NotTo(HaveOccurred())
			} else {
				g.Expect(apiErrors.IsForbidden(err)).To(BeTrue())
			}
			g.Expect(r.Get(ctx, req.NamespacedName, nm)).To(Succeed())
			ready := expectReady(g, nm, tc.status, tc.reason)
			g.Expect(ready.Message).To(Equal(tc.err.Error()))
			g.Expect(nm.Status.PendingEvictions).To(Equal(testPodRefs("old-pod")))
			g.Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
		})
	}
}
