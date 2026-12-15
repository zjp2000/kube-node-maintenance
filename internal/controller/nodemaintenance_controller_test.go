// Modified for kube-node-maintenance: adapted project imports.
package controller

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
	"github.com/zjp2000/kube-node-maintenance/pkg/lease"
	utils "github.com/zjp2000/kube-node-maintenance/pkg/utils"
)

const (
	taintedNodeName = "node01"
	invalidNodeName = "non-existing"
	dummyTaintKey   = "dummy-key"
	testNamespace   = "test-namespace"

	defaultTimeout  = 2 * time.Second
	defaultInterval = 500 * time.Millisecond
	watchTimeout    = 10 * time.Second
)

var testLog = ctrl.Log.WithName("nmo-controllers-unit-test")
var _ = Describe("Node Maintenance", func() {

	var (
		nodeOne        *corev1.Node
		podOne, podTwo *corev1.Pod
	)

	BeforeEach(func() {
		// create testNamespace ns
		testNs := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: testNamespace,
			},
		}
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(testNs), &corev1.Namespace{}); err != nil {
			Expect(k8sClient.Create(ctx, testNs)).To(Succeed())
		}
		nodeOne = getNode(taintedNodeName)
	})
	Context("Functionality test", func() {
		Context("Testing initMaintenanceStatus", func() {
			var nm *v1beta1.NodeMaintenance
			BeforeEach(func() {
				Expect(k8sClient.Create(ctx, nodeOne)).To(Succeed())
				DeferCleanup(k8sClient.Delete, ctx, nodeOne)

				podOne, podTwo = getTestPod("test-pod-1", taintedNodeName), getTestPod("test-pod-2", taintedNodeName)
				Expect(k8sClient.Create(ctx, podOne)).To(Succeed())
				Expect(k8sClient.Create(ctx, podTwo)).To(Succeed())
				DeferCleanup(cleanupPod, ctx, podOne)
				DeferCleanup(cleanupPod, ctx, podTwo)
				nm = getTestNM(taintedNodeName)
			})
			It("initializes the pending inventory and Ready condition", func() {
				nm.Generation = 1

				Expect(initMaintenanceStatus(ctx, nm, drainManager)).To(Succeed())
				ready := expectReady(Default, nm, metav1.ConditionUnknown, reasonInitializing)
				Expect(ready.Message).To(Equal("Initializing node maintenance."))
				Expect(nm.Status.OriginalScheduling).To(BeEmpty())
				Expect(nm.Status.PendingEvictions).To(Equal(GetPodRefList([]corev1.Pod{*podOne, *podTwo})))
			})

			It("rebuilds the inventory without overwriting an existing snapshot", func() {
				nm.Status.OriginalScheduling = v1beta1.SchedulingCordoned
				Expect(initMaintenanceStatus(ctx, nm, drainManager)).To(Succeed())
				expectReady(Default, nm, metav1.ConditionUnknown, reasonInitializing)
				Expect(nm.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingCordoned))

				setReadyCondition(nm, metav1.ConditionTrue, reasonMaintenanceActive, messageMaintenanceActive)
				nm.Status.PendingEvictions = nil
				before := nm.Status.DeepCopy()
				Expect(initMaintenanceStatus(ctx, nm, drainManager)).To(Succeed())
				Expect(nm.Status).To(Equal(*before))
			})
		})

		Context("Testing Taints", func() {
			BeforeEach(func() {
				Expect(k8sClient.Create(ctx, nodeOne)).To(Succeed())
				DeferCleanup(k8sClient.Delete, ctx, nodeOne)
			})
			When("Adding and then removing a taint", func() {
				It("should keep the dummy taint", func() {
					node := &corev1.Node{}
					Expect(k8sClient.Get(ctx, client.ObjectKey{Name: taintedNodeName}, node)).To(Succeed())
					Expect(isTaintExist(node, drainTaint.Key, drainTaint.Effect)).To(BeFalse())
					By("Adding drain taint")
					Expect(r.syncTaints(ctx, node, true, nodeUnschedulableTaint, drainTaint)).To(Succeed())
					taintedNode := &corev1.Node{}
					Expect(k8sClient.Get(ctx, client.ObjectKey{Name: taintedNodeName}, taintedNode)).To(Succeed())
					Expect(isTaintExist(taintedNode, drainTaint.Key, drainTaint.Effect)).To(BeTrue())
					By("Removing drain taint")
					Expect(r.syncTaints(ctx, taintedNode, false, nodeUnschedulableTaint, drainTaint)).To(Succeed())
					unTaintedNode := &corev1.Node{}
					Expect(k8sClient.Get(ctx, client.ObjectKey{Name: taintedNodeName}, unTaintedNode)).To(Succeed())
					Expect(isTaintExist(unTaintedNode, drainTaint.Key, drainTaint.Effect)).To(BeFalse())
					By("Finding dummy taint")
					Expect(isTaintExist(unTaintedNode, dummyTaintKey, corev1.TaintEffectPreferNoSchedule)).To(BeTrue())
				})
			})
		})

		It("should not update the node during cleanup without a snapshot", func() {
			nodeOne.Spec.Unschedulable = true
			nodeOne.Spec.Taints = append(nodeOne.Spec.Taints, nodeUnschedulableTaint, drainTaint)
			Expect(k8sClient.Create(ctx, nodeOne)).To(Succeed())
			DeferCleanup(k8sClient.Delete, ctx, nodeOne)

			before := nodeOne.DeepCopy()
			Expect(r.clearNodeMaintenance(ctx, nodeOne, "")).To(Succeed())
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nodeOne), nodeOne)).To(Succeed())
			Expect(nodeOne.ResourceVersion).To(Equal(before.ResourceVersion))
			Expect(nodeOne.Spec).To(Equal(before.Spec))
		})
	})

	Context("Reconciliation", func() {
		var nm *v1beta1.NodeMaintenance
		BeforeEach(func() {
			Expect(k8sClient.Create(ctx, nodeOne)).To(Succeed())
			DeferCleanup(k8sClient.Delete, ctx, nodeOne)

			podOne, podTwo = getTestPod("test-pod-1", taintedNodeName), getTestPod("test-pod-2", taintedNodeName)
			Expect(k8sClient.Create(ctx, podOne)).To(Succeed())
			Expect(k8sClient.Create(ctx, podTwo)).To(Succeed())
			DeferCleanup(cleanupPod, ctx, podOne)
			DeferCleanup(cleanupPod, ctx, podTwo)
			DeferCleanup(clearEvents)
		})
		JustBeforeEach(func() {
			// Sleep for a second to ensure dummy reconciliation has begun running before the unit tests
			time.Sleep(1 * time.Second)
		})

		When("nm CR is valid", func() {
			BeforeEach(func() {
				nm = getTestNM(taintedNodeName)
				Expect(k8sClient.Create(ctx, nm)).To(Succeed())
				DeferCleanup(func() {
					Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, nm))).To(Succeed())
					Eventually(func() error {
						return k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), &v1beta1.NodeMaintenance{})
					}, watchTimeout, defaultInterval).Should(Satisfy(apierrors.IsNotFound))
				})
			})
			It("should cordon the node, repair drift and evict newly bound pods on events", func() {
				By("Checking that the node is ready for maintenance")
				maintenance := &v1beta1.NodeMaintenance{}
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), maintenance)).To(Succeed())

				expectReady(Default, maintenance, metav1.ConditionTrue, reasonMaintenanceActive)
				Expect(maintenance.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
				Expect(maintenance.Status.PendingEvictions).To(BeEmpty())
				verifyEvent(corev1.EventTypeNormal, utils.EventReasonMaintenanceReady, messageMaintenanceActive)

				By("Check whether node was cordoned")
				node := &corev1.Node{}
				Expect(k8sClient.Get(ctx, client.ObjectKey{Name: nm.Spec.NodeName}, node)).To(Succeed())
				Expect(node.Spec.Unschedulable).To(Equal(true))

				By("Check node taints")
				Expect(isTaintExist(node, drainTaint.Key, corev1.TaintEffectNoSchedule)).To(BeTrue())
				Expect(isTaintExist(node, nodeUnschedulableTaint.Key, corev1.TaintEffectNoSchedule)).To(BeTrue())

				const remediationLabel = "remediation.medik8s.io/exclude-from-remediation"
				Expect(node.Labels).NotTo(HaveKey(remediationLabel))

				By("Ignoring status-only updates")
				nodeKey, nmKey := client.ObjectKeyFromObject(node), client.ObjectKeyFromObject(nm)
				currentLease, err := r.LeaseManager.GetLease(ctx, node)
				Expect(err).NotTo(HaveOccurred())
				Expect(currentLease.Namespace).To(Equal("node-coordination"))
				meta.SetStatusCondition(&maintenance.Status.Conditions, metav1.Condition{
					Type: "Test", Status: metav1.ConditionTrue, Reason: "StatusOnlyUpdate",
				})
				Expect(k8sClient.Status().Update(ctx, maintenance)).To(Succeed())
				Consistently(func(g Gomega) {
					latest, err := r.LeaseManager.GetLease(ctx, node)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(latest.ResourceVersion).To(Equal(currentLease.ResourceVersion))
				}, time.Second, 100*time.Millisecond).Should(Succeed())

				By("Repairing scheduling drift from a Node event")
				currentLease.Spec.RenewTime = ptr.To(metav1.NewMicroTime(time.Now().Add(-3 * LeaseDuration / 4)))
				Expect(k8sClient.Update(ctx, currentLease)).To(Succeed())
				currentNode := node.DeepCopy()
				currentNode.Spec.Unschedulable = false
				currentNode.Spec.Taints = getNode(node.Name).Spec.Taints
				currentNode.Labels = map[string]string{remediationLabel: "true"}
				Expect(k8sClient.Update(ctx, currentNode)).To(Succeed())
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, nodeKey, currentNode)).To(Succeed())
					g.Expect(currentNode.Spec.Unschedulable).To(BeTrue())
					g.Expect(currentNode.Spec.Taints).To(ConsistOf(drainTaint, nodeUnschedulableTaint, getNode(node.Name).Spec.Taints[0]))
					renewedLease, err := r.LeaseManager.GetLease(ctx, node)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(renewedLease.UID).To(Equal(currentLease.UID))
					g.Expect(renewedLease.Spec.RenewTime.After(currentLease.Spec.RenewTime.Time)).To(BeTrue())
				}, watchTimeout, defaultInterval).Should(Succeed())

				By("Evicting a Pod bound to the node after maintenance became Ready")
				latePod := getTestPod("late-pod", "")
				Expect(k8sClient.Create(ctx, latePod)).To(Succeed())
				DeferCleanup(cleanupPod, ctx, latePod)
				pods := kubernetes.NewForConfigOrDie(cfg).CoreV1().Pods(latePod.Namespace)
				Expect(pods.Bind(ctx, &corev1.Binding{
					ObjectMeta: metav1.ObjectMeta{Name: latePod.Name, UID: latePod.UID},
					Target:     corev1.ObjectReference{Kind: "Node", Name: node.Name},
				}, metav1.CreateOptions{})).To(Succeed())
				current := &v1beta1.NodeMaintenance{}
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(latePod), &corev1.Pod{})).To(Satisfy(apierrors.IsNotFound))
					g.Expect(k8sClient.Get(ctx, nmKey, current)).To(Succeed())
					expectReady(g, current, metav1.ConditionTrue, reasonMaintenanceActive)
					g.Expect(current.Status.PendingEvictions).To(BeEmpty())
				}, watchTimeout, defaultInterval).Should(Succeed())

				By("Deleting the request and waiting for cleanup")
				Expect(k8sClient.Delete(ctx, nm)).To(Succeed())
				Eventually(func(g Gomega) {
					g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, nmKey, current))).To(BeTrue())
					g.Expect(k8sClient.Get(ctx, nodeKey, currentNode)).To(Succeed())
					g.Expect(currentNode.Spec.Unschedulable).To(BeFalse())
					g.Expect(currentNode.Spec.Taints).NotTo(ContainElement(nodeUnschedulableTaint))
					g.Expect(isTaintExist(currentNode, drainTaint.Key, drainTaint.Effect)).To(BeFalse())
					g.Expect(currentNode.Labels).To(HaveKeyWithValue(remediationLabel, "true"))
					_, err := r.LeaseManager.GetLease(ctx, node)
					g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
				}, defaultTimeout, defaultInterval).Should(Succeed())
				verifyEvent(corev1.EventTypeNormal, utils.EventReasonRemovedMaintenance, utils.EventMessageRemovedMaintenance)
			})

			It("does not evict a newly bound pod while a different holder owns the Lease", func() {
				current := &v1beta1.NodeMaintenance{}
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), current)).To(Succeed())
				expectReady(Default, current, metav1.ConditionTrue, reasonMaintenanceActive)
				held, err := r.LeaseManager.GetLease(ctx, nodeOne)
				Expect(err).NotTo(HaveOccurred())
				held.Spec.HolderIdentity = ptr.To("another-holder")
				held.Spec.RenewTime = ptr.To(metav1.NowMicro())
				Expect(k8sClient.Update(ctx, held)).To(Succeed())
				DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, held))).To(Succeed()) })

				latePod := getTestPod("lease-protected-pod", nodeOne.Name)
				Expect(k8sClient.Create(ctx, latePod)).To(Succeed())
				DeferCleanup(cleanupPod, ctx, latePod)
				podKey := client.ObjectKeyFromObject(latePod)
				Consistently(func(g Gomega) {
					pod := &corev1.Pod{}
					g.Expect(k8sClient.Get(ctx, podKey, pod)).To(Succeed())
					g.Expect(pod.DeletionTimestamp.IsZero()).To(BeTrue())
				}, time.Second, 100*time.Millisecond).Should(Succeed())

				By("Allowing the scheduled Lease retry to take over, without another Pod or Node event")
				held.Spec.RenewTime = ptr.To(metav1.NewMicroTime(time.Now().Add(-2 * LeaseDuration)))
				Expect(k8sClient.Update(ctx, held)).To(Succeed())
				Eventually(func() error {
					return k8sClient.Get(ctx, podKey, &corev1.Pod{})
				}, watchTimeout, defaultInterval).Should(Satisfy(apierrors.IsNotFound))
			})
		})
		It("deletes a request still waiting on a foreign Lease without changing the node or evicting pods", func() {
			foreign, err := lease.NewManager(k8sClient, "another-holder")
			Expect(err).NotTo(HaveOccurred())
			Expect(foreign.RequestLease(ctx, nodeOne, LeaseDuration)).To(Succeed())
			held, err := foreign.GetLease(ctx, nodeOne)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(k8sClient.Delete, ctx, held)
			nm := getTestNM(nodeOne.Name)
			Expect(k8sClient.Create(ctx, nm)).To(Succeed())
			DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, nm))).To(Succeed()) })
			key := client.ObjectKeyFromObject(nm)
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, key, nm)).To(Succeed())
				g.Expect(nm.Finalizers).To(ContainElement(v1beta1.NodeMaintenanceFinalizer))
				g.Expect(nm.Status.OriginalScheduling).To(BeEmpty())
			}, defaultTimeout, defaultInterval).Should(Succeed())

			Expect(k8sClient.Delete(ctx, nm)).To(Succeed())
			Eventually(func() error {
				return k8sClient.Get(ctx, key, nm)
			}, defaultTimeout, defaultInterval).Should(Satisfy(apierrors.IsNotFound))
			current, err := foreign.GetLease(ctx, nodeOne)
			Expect(err).NotTo(HaveOccurred())
			Expect(current.ResourceVersion).To(Equal(held.ResourceVersion))
			node := &corev1.Node{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nodeOne), node)).To(Succeed())
			Expect(node.ResourceVersion).To(Equal(nodeOne.ResourceVersion))
			for _, pod := range []*corev1.Pod{podOne, podTwo} {
				latest := &corev1.Pod{}
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), latest)).To(Succeed())
				Expect(latest.DeletionTimestamp.IsZero()).To(BeTrue())
			}
		})
		When("the node was already cordoned", func() {
			BeforeEach(func() {
				nodeOne.Spec.Unschedulable = true
				nodeOne.Spec.Taints = append(nodeOne.Spec.Taints, nodeUnschedulableTaint)
				Expect(k8sClient.Update(ctx, nodeOne)).To(Succeed())

				nm = getTestNM(taintedNodeName)
				Expect(k8sClient.Create(ctx, nm)).To(Succeed())
				DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, nm))).To(Succeed()) })
			})
			It("should restore the original cordon after deletion", func() {
				maintenance := &v1beta1.NodeMaintenance{}
				nmKey := client.ObjectKeyFromObject(nm)
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, nmKey, maintenance)).To(Succeed())
					g.Expect(maintenance.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingCordoned))
					expectReady(g, maintenance, metav1.ConditionTrue, reasonMaintenanceActive)
				}, defaultTimeout, defaultInterval).Should(Succeed())

				node := &corev1.Node{}
				nodeKey := client.ObjectKey{Name: nm.Spec.NodeName}
				Expect(k8sClient.Get(ctx, nodeKey, node)).To(Succeed())
				node.Spec.Unschedulable = false
				Expect(k8sClient.Update(ctx, node)).To(Succeed())
				Expect(k8sClient.Delete(ctx, nm)).To(Succeed())
				Eventually(func() bool {
					return apierrors.IsNotFound(k8sClient.Get(ctx, nmKey, maintenance))
				}, defaultTimeout, defaultInterval).Should(BeTrue())
				Expect(k8sClient.Get(ctx, nodeKey, node)).To(Succeed())
				Expect(node.Spec.Unschedulable).To(BeTrue())
				Expect(node.Spec.Taints).To(ContainElement(nodeUnschedulableTaint))
				Expect(node.Spec.Taints).NotTo(ContainElement(drainTaint))
			})
		})
		When("nm CR is invalid for a missing node", func() {
			BeforeEach(func() {
				nm = getTestNM(invalidNodeName)
				Expect(k8sClient.Create(ctx, nm)).To(Succeed())
				DeferCleanup(k8sClient.Delete, ctx, nm)
			})
			It("reports the missing node as a blocked maintenance", func() {
				maintenance := &v1beta1.NodeMaintenance{}
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), maintenance)).To(Succeed())

				Expect(maintenance.Status.PendingEvictions).To(BeEmpty())
				Expect(maintenance.Status.OriginalScheduling).To(BeEmpty())
				ready := expectReady(Default, maintenance, metav1.ConditionFalse, reasonNodeNotFound)
				Expect(ready.Message).To(Equal(fmt.Sprintf("nodes %q not found", invalidNodeName)))
				Expect(maintenance.Finalizers).NotTo(ContainElement(v1beta1.NodeMaintenanceFinalizer))
				verifyNoEvent(corev1.EventTypeNormal, utils.EventReasonBeginMaintenance, utils.EventMessageBeginMaintenance)
				verifyEvent(corev1.EventTypeWarning, utils.EventReasonMaintenanceBlocked, ready.Message)
				verifyNoEvent(corev1.EventTypeNormal, utils.EventReasonMaintenanceReady, messageMaintenanceActive)

				By("Resuming maintenance when the missing node is created")
				node := getNode(invalidNodeName)
				Expect(k8sClient.Create(ctx, node)).To(Succeed())
				DeferCleanup(k8sClient.Delete, ctx, node)
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), maintenance)).To(Succeed())
					expectReady(g, maintenance, metav1.ConditionTrue, reasonMaintenanceActive)
				}, watchTimeout, defaultInterval).Should(Succeed())
			})
		})
		When("nm CR is deleted and NMO finalizer is already removed", func() {
			BeforeEach(func() {
				nm = getTestNM(taintedNodeName)
				// Add a blocker finalizer to keep the NM alive after NMO removes its own
				// finalizer during deletion. This forces repeated reconciles in the
				// "deleting + no NMO finalizer" state — the exact edge case where the old
				// code would fall through to normal reconcile and re-cordon the node.
				nm.Finalizers = []string{"test/blocker"}
				Expect(k8sClient.Create(ctx, nm)).To(Succeed())
				DeferCleanup(func() {
					maintenance := &v1beta1.NodeMaintenance{}
					if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), maintenance); err != nil {
						return
					}
					maintenance.Finalizers = nil
					_ = k8sClient.Update(ctx, maintenance)
				})
			})
			It("should not re-apply maintenance to the node", func() {
				By("Waiting for maintenance to succeed")
				maintenance := &v1beta1.NodeMaintenance{}
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), maintenance)).To(Succeed())
					expectReady(g, maintenance, metav1.ConditionTrue, reasonMaintenanceActive)
				}, defaultTimeout, defaultInterval).Should(Succeed())

				By("Deleting the nm CR — NMO will uncordon and remove its finalizer, but test/blocker keeps the object alive")
				Expect(k8sClient.Delete(ctx, nm)).To(Succeed())

				By("Waiting for cleanup and finalizer removal")
				Eventually(func(g Gomega) {
					node := &corev1.Node{}
					g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: taintedNodeName}, node)).To(Succeed())
					g.Expect(node.Spec.Unschedulable).To(BeFalse())
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), maintenance)).To(Succeed())
					g.Expect(maintenance.Finalizers).To(Equal([]string{"test/blocker"}))
				}, defaultTimeout, defaultInterval).Should(Succeed())

				By("Verifying a new Pod doesn't restart maintenance while the deleted CR is still present")
				pod := getTestPod("after-maintenance", taintedNodeName)
				Expect(k8sClient.Create(ctx, pod)).To(Succeed())
				DeferCleanup(cleanupPod, ctx, pod)
				Consistently(func(g Gomega) {
					current := &corev1.Pod{}
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), current)).To(Succeed())
					g.Expect(current.DeletionTimestamp.IsZero()).To(BeTrue())
					node := &corev1.Node{}
					g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: taintedNodeName}, node)).To(Succeed())
					g.Expect(node.Spec.Unschedulable).To(BeFalse())
					g.Expect(isTaintExist(node, drainTaint.Key, corev1.TaintEffectNoSchedule)).To(BeFalse())
				}, 2*time.Second, defaultInterval).Should(Succeed())
			})
		})

	})
})

var _ = DescribeTable("Finalizer persistence gates Lease acquisition", func(mode string) {
	// Keep the suite controller out of the write race by giving only this Reconcile a Node.
	nm := getTestNM("finalizer-race-node")
	if mode == "deleting with another finalizer" {
		nm.Finalizers = []string{"test/blocker"}
	}
	Expect(k8sClient.Create(ctx, nm)).To(Succeed())
	key := client.ObjectKeyFromObject(nm)
	DeferCleanup(func() {
		if err := k8sClient.Get(ctx, key, nm); !apierrors.IsNotFound(err) {
			Expect(err).NotTo(HaveOccurred())
			nm.Finalizers = nil
			Expect(k8sClient.Update(ctx, nm)).To(Succeed())
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, nm))).To(Succeed())
		}
	})
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(ctx, key, nm)).To(Succeed())
		expectReady(g, nm, metav1.ConditionFalse, reasonNodeNotFound)
	}, defaultTimeout, defaultInterval).Should(Succeed())

	cl, err := client.NewWithWatch(cfg, client.Options{Scheme: r.Scheme})
	Expect(err).NotTo(HaveOccurred())
	patches, requests := 0, 0
	before := nm.DeepCopy()
	reconciler := *r
	reconciler.Client = interceptor.NewClient(cl, interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			patches++
			if mode == "concurrent metadata" {
				if patches == 1 {
					latest := nm.DeepCopy()
					latest.Annotations = map[string]string{"test/concurrent": "keep"}
					latest.Finalizers = []string{"test/blocker"}
					Expect(cl.Update(ctx, latest)).To(Succeed())
					err := cl.Patch(ctx, obj, patch, opts...)
					Expect(err).To(Satisfy(apierrors.IsConflict))
					return err
				}
				return cl.Patch(ctx, obj, patch, opts...)
			}
			Expect(patches).To(Equal(1), "must not patch again after deletion or a lost response")
			if mode == "response lost after commit" {
				Expect(cl.Patch(ctx, obj, patch, opts...)).To(Succeed())
				return context.DeadlineExceeded
			}
			// Delete after the read but before the real API server handles the Patch.
			Expect(cl.Delete(ctx, nm)).To(Succeed())
			err := cl.Patch(ctx, obj, patch, opts...)
			if mode == "deleting with another finalizer" {
				Expect(err).To(Satisfy(apierrors.IsConflict))
			}
			return err
		},
	})
	reconciler.MgrConfig = &rest.Config{Host: "https://test", Transport: leaseTestTransport(func(req *http.Request) (*http.Response, error) {
		Expect(req.Method).To(Equal(http.MethodGet))
		Expect(req.URL.Path).To(Equal("/api/v1/nodes/" + nm.Name))
		return leaseTestResponse(http.StatusOK, getNode(nm.Name))
	})}
	reconciler.LeaseManager = fakeLeaseManager{request: func(context.Context, client.Object, time.Duration) error {
		Expect(mode).To(Equal("concurrent metadata"), "acquired a Lease without a confirmed Finalizer write")
		requests++
		return lease.AlreadyHeldError{}
	}}
	result, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	if mode != "concurrent metadata" {
		Expect(patches).To(Equal(1))
		Expect(requests).To(BeZero())
	}
	switch mode {
	case "concurrent metadata":
		Expect(err).NotTo(HaveOccurred())
		Expect(result.RequeueAfter).To(Equal(LeaseAcquireRetryInterval))
		Expect(requests).To(Equal(1))
		Expect(patches).To(Equal(2))
		Expect(k8sClient.Get(ctx, key, nm)).To(Succeed())
		Expect(nm.Finalizers).To(ConsistOf("test/blocker", v1beta1.NodeMaintenanceFinalizer))
		Expect(nm.Annotations).To(HaveKeyWithValue("test/concurrent", "keep"))
		Expect(nm.Spec).To(Equal(before.Spec))
		Expect(nm.Status).To(Equal(before.Status))
	case "deleting with another finalizer":
		Expect(err).To(MatchError(ContainSubstring("is being deleted")))
		Expect(apierrors.IsConflict(err)).To(BeFalse())
		Expect(k8sClient.Get(ctx, key, nm)).To(Succeed())
		Expect(nm.DeletionTimestamp.IsZero()).To(BeFalse())
		Expect(nm.Finalizers).To(Equal([]string{"test/blocker"}))
	case "response lost after commit":
		Expect(err).To(MatchError(context.DeadlineExceeded))
		Expect(k8sClient.Get(ctx, key, nm)).To(Succeed())
		Expect(nm.Finalizers).To(ContainElement(v1beta1.NodeMaintenanceFinalizer))
		Expect(nm.Status.OriginalScheduling).To(BeEmpty())
		Expect(k8sClient.Delete(ctx, nm)).To(Succeed())
		Eventually(func() error { return k8sClient.Get(ctx, key, nm) }, defaultTimeout, defaultInterval).
			Should(Satisfy(apierrors.IsNotFound))
	default:
		Expect(err).To(Satisfy(apierrors.IsNotFound))
		Expect(k8sClient.Get(ctx, key, nm)).To(Satisfy(apierrors.IsNotFound))
	}
},
	Entry("when the CR was deleted", "deleted"),
	Entry("when the CR was marked for deletion", "deleting with another finalizer"),
	Entry("when the response was lost after the API server committed", "response lost after commit"),
	Entry("when another controller changed Finalizers and Annotations", "concurrent metadata"),
)

// isTaintExist checks whether a node has a specific taint
func isTaintExist(node *corev1.Node, key string, effect corev1.TaintEffect) bool {
	checkTaint := corev1.Taint{
		Key:    key,
		Effect: effect,
	}
	taints := node.Spec.Taints
	for _, taint := range taints {
		if reflect.DeepEqual(taint, checkTaint) {
			return true
		}
	}
	return false
}

func getNode(nodeName string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: nodeName,
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{
				Key:    dummyTaintKey,
				Effect: corev1.TaintEffectPreferNoSchedule},
			},
		},
	}
}

func getTestPod(podName, nodeName string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: testNamespace,
			Name:      podName,
		},
		Spec: corev1.PodSpec{
			NodeName: nodeName,
			Containers: []corev1.Container{
				{
					Name:  "c1",
					Image: "i1",
				},
			},
			TerminationGracePeriodSeconds: ptr.To[int64](0),
		},
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{
				{
					Type:   corev1.PodReady,
					Status: corev1.ConditionTrue,
				},
			},
		},
	}
}

// cleanupPod deletes the pod only if it exists
func cleanupPod(ctx context.Context, pod *corev1.Pod) {

	podErr := k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{})
	if podErr != nil {
		// There is no to pod to delete/clean
		testLog.Info("Cleanup: pods is missing", "pod", pod.Name)
		return
	}
	var force client.GracePeriodSeconds = 0
	if err := k8sClient.Delete(ctx, pod, force); err != nil {
		if !apierrors.IsNotFound(err) {
			ConsistentlyWithOffset(1, func() error {
				podErr := k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{})
				if apierrors.IsNotFound(podErr) {
					testLog.Info("Cleanup: Got error 404", "name", pod.Name)
					return nil
				}
				return podErr
			}, "4s", "100ms").Should(BeNil(), "pod should be deleted")
		}
	}
}

func getTestNM(nodeName string) *v1beta1.NodeMaintenance {
	return &v1beta1.NodeMaintenance{
		ObjectMeta: metav1.ObjectMeta{
			Name: nodeName,
		},
		Spec: v1beta1.NodeMaintenanceSpec{
			NodeName: nodeName,
			Reason:   "test reason",
		},
	}
}

func verifyEvent(eventType, eventReason, eventMessage string) {
	By(fmt.Sprintf("Verifying that event %s was created", eventReason))
	isEventMatch := isEventOccurred(eventType, eventReason, eventMessage)
	ExpectWithOffset(1, isEventMatch).To(BeTrue())
}

func verifyNoEvent(eventType, eventReason, eventMessage string) {
	By(fmt.Sprintf("Verifying that event %s was not created", eventReason))
	isEventMatch := isEventOccurred(eventType, eventReason, eventMessage)
	ExpectWithOffset(1, isEventMatch).To(BeFalse())
}

// isEventOccurred checks whether an event has occoured
func isEventOccurred(eventType, eventReason, eventMessage string) bool {
	expected := fmt.Sprintf("%s %s %s", eventType, eventReason, eventMessage)
	isEventMatch := false

	unMatchedEvents := make(chan string, len(fakeRecorder.Events))
	isDone := false
	for {
		select {
		case event := <-fakeRecorder.Events:
			if isEventMatch = event == expected; isEventMatch {
				isDone = true
			} else {
				unMatchedEvents <- event
			}
		default:
			isDone = true
		}
		if isDone {
			break
		}
	}

	close(unMatchedEvents)
	for unMatchedEvent := range unMatchedEvents {
		fakeRecorder.Events <- unMatchedEvent
	}
	return isEventMatch
}

// clearEvents loop over the events channel until it is empty from events
func clearEvents() {
	for len(fakeRecorder.Events) > 0 {
		<-fakeRecorder.Events
	}
	testLog.Info("Cleanup: events list is empty")
}
