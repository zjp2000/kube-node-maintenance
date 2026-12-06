// Modified for kube-node-maintenance: adapted project imports.
package controller

import (
	"context"
	"fmt"
	"reflect"
	"time"

	commonLabels "github.com/medik8s/common/pkg/labels"
	"github.com/medik8s/common/pkg/lease"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
	utils "github.com/zjp2000/kube-node-maintenance/pkg/utils"
)

const (
	taintedNodeName = "node01"
	invalidNodeName = "non-existing"
	dummyTaintKey   = "dummy-key"
	dummyLabelKey   = "dummyLabel"
	dummyLabelValue = "true"
	testNamespace   = "test-namespace"

	defaultTimeout  = 2 * time.Second
	defaultInterval = 500 * time.Millisecond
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
				nm = getTestNM("node-maintenance-cr-initMaintenanceStatus", taintedNodeName)
			})
			When("Status was initalized", func() {
				It("should be set for running with 2 pods to drain", func() {
					Expect(initMaintenanceStatus(ctx, nm, drainer)).To(Succeed())
					Expect(nm.Status.Phase).To(Equal(v1beta1.MaintenanceRunning))
					Expect(len(nm.Status.PendingPods)).To(Equal(2))
					Expect(len(nm.Status.PendingPodsRefs)).To(Equal(2))
					Expect(nm.Status.EvictionPods).To(Equal(2))
					Expect(nm.Status.TotalPods).To(Equal(2))
					Expect(nm.Status.DrainProgress).To(Equal(0))
				})
			})
			When("Node Maintenance CR was initalized", func() {
				It("Should not modify the CR after initalization", func() {
					nmCopy := nm.DeepCopy()
					nmCopy.Status.Phase = v1beta1.MaintenanceFailed
					Expect(initMaintenanceStatus(ctx, nmCopy, drainer)).To(Succeed())
					Expect(nmCopy.Status.Phase).To(Equal(v1beta1.MaintenanceFailed))
					Expect(len(nmCopy.Status.PendingPods)).To(Equal(0))
					Expect(len(nmCopy.Status.PendingPodsRefs)).To(Equal(0))
					Expect(nmCopy.Status.EvictionPods).To(Equal(0))
					Expect(nmCopy.Status.TotalPods).To(Equal(0))
					Expect(nmCopy.Status.DrainProgress).To(Equal(0))
					Expect(nmCopy.Status.LastUpdate).To(BeZero())
				})
			})
		})

		Context("Testing exclude remediation label", func() {
			BeforeEach(func() {
				Expect(k8sClient.Create(ctx, nodeOne)).To(Succeed())
				DeferCleanup(k8sClient.Delete, ctx, nodeOne)
			})
			When("Adding and removing exclude remediation label", func() {
				It("should keep the dummy label", func() {
					node := &corev1.Node{}
					Expect(k8sClient.Get(ctx, client.ObjectKey{Name: taintedNodeName}, node)).To(Succeed())
					Expect(len(node.Labels)).To(Equal(1))
					By("Adding exclude remediation label")
					Expect(r.syncLabel(ctx, node, true)).To(Succeed())
					labeledNode := &corev1.Node{}
					Expect(k8sClient.Get(ctx, client.ObjectKey{Name: taintedNodeName}, labeledNode)).To(Succeed())
					Expect(isLabelExist(labeledNode, commonLabels.ExcludeFromRemediation)).To(BeTrue())
					Expect(len(labeledNode.Labels)).To(Equal(2))
					By("Removing exclude remediation label")
					Expect(r.syncLabel(ctx, labeledNode, false)).To(Succeed())
					unlabeledNode := &corev1.Node{}
					Expect(k8sClient.Get(ctx, client.ObjectKey{Name: taintedNodeName}, unlabeledNode)).To(Succeed())
					Expect(isLabelExist(unlabeledNode, commonLabels.ExcludeFromRemediation)).To(BeFalse())
					By("Finding dummy label")
					Expect(isLabelExist(unlabeledNode, dummyLabelKey)).To(BeTrue())
					Expect(len(unlabeledNode.Labels)).To(Equal(1))
				})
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

		It("should not open scheduling during cleanup without a snapshot", func() {
			nodeOne.Spec.Unschedulable = true
			nodeOne.Spec.Taints = append(nodeOne.Spec.Taints, nodeUnschedulableTaint, drainTaint)
			Expect(k8sClient.Create(ctx, nodeOne)).To(Succeed())
			DeferCleanup(k8sClient.Delete, ctx, nodeOne)

			Expect(r.clearMaintenance(ctx, nodeOne, "")).To(Succeed())
			Expect(nodeOne.Spec.Unschedulable).To(BeTrue())
			Expect(nodeOne.Spec.Taints).To(ContainElement(nodeUnschedulableTaint))
			Expect(nodeOne.Spec.Taints).NotTo(ContainElement(drainTaint))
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
				nm = getTestNM("node-maintenance-cr", taintedNodeName)
				Expect(k8sClient.Create(ctx, nm)).To(Succeed())
				DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, nm))).To(Succeed()) })
			})
			It("should cordon node and add proper taints", func() {
				By("check nm CR status was success")
				maintenance := &v1beta1.NodeMaintenance{}
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), maintenance)).To(Succeed())

				Expect(maintenance.Status.Phase).To(Equal(v1beta1.MaintenanceSucceeded))
				Expect(maintenance.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingUncordoned))
				Expect(len(maintenance.Status.PendingPods)).To(Equal(0))
				Expect(len(maintenance.Status.PendingPodsRefs)).To(Equal(0))
				Expect(maintenance.Status.EvictionPods).To(Equal(2))
				Expect(maintenance.Status.TotalPods).To(Equal(2))
				Expect(maintenance.Status.DrainProgress).To(Equal(100))
				Expect(maintenance.Status.LastError).To(Equal(""))
				Expect(maintenance.Status.LastUpdate).NotTo(BeZero())
				Expect(maintenance.Status.ErrorOnLeaseCount).To(Equal(0))
				verifyEvent(corev1.EventTypeNormal, utils.EventReasonSucceedMaintenance, utils.EventMessageSucceedMaintenance)

				By("Check whether node was cordoned")
				node := &corev1.Node{}
				Expect(k8sClient.Get(ctx, client.ObjectKey{Name: nm.Spec.NodeName}, node)).To(Succeed())
				Expect(node.Spec.Unschedulable).To(Equal(true))

				By("Check node taints")
				Expect(isTaintExist(node, drainTaint.Key, corev1.TaintEffectNoSchedule)).To(BeTrue())
				Expect(isTaintExist(node, nodeUnschedulableTaint.Key, corev1.TaintEffectNoSchedule)).To(BeTrue())

				By("Check add/remove Exclude remediation label")
				// Label added on CR creation
				Expect(node.Labels[commonLabels.ExcludeFromRemediation]).To(Equal("true"))
				By("Reconciling the completed maintenance without rewriting healthy resources")
				nodeKey, nmKey := client.ObjectKeyFromObject(node), client.ObjectKeyFromObject(nm)
				leaseBefore, err := r.LeaseManager.GetLease(ctx, node)
				Expect(err).NotTo(HaveOccurred())
				req := ctrl.Request{NamespacedName: nmKey}
				result, err := r.Reconcile(ctx, req)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(maintenanceCheckInterval))

				current := &v1beta1.NodeMaintenance{}
				Expect(k8sClient.Get(ctx, nmKey, current)).To(Succeed())
				Expect(current.ResourceVersion).To(Equal(maintenance.ResourceVersion))
				currentNode := &corev1.Node{}
				Expect(k8sClient.Get(ctx, nodeKey, currentNode)).To(Succeed())
				Expect(currentNode.ResourceVersion).To(Equal(node.ResourceVersion))
				currentLease, err := r.LeaseManager.GetLease(ctx, node)
				Expect(err).NotTo(HaveOccurred())
				Expect(currentLease.ResourceVersion).To(Equal(leaseBefore.ResourceVersion))

				By("Repairing node drift, renewing a Lease due for renewal, and draining a newly bound pod")
				latePod := getTestPod("late-pod", node.Name)
				Expect(k8sClient.Create(ctx, latePod)).To(Succeed())
				DeferCleanup(cleanupPod, ctx, latePod)
				currentNode.Spec.Unschedulable = false
				currentNode.Spec.Taints = nil
				delete(currentNode.Labels, commonLabels.ExcludeFromRemediation)
				Expect(k8sClient.Update(ctx, currentNode)).To(Succeed())
				currentLease.Spec.RenewTime = ptr.To(metav1.NewMicroTime(time.Now().Add(-3 * LeaseDuration / 4)))
				Expect(k8sClient.Update(ctx, currentLease)).To(Succeed())

				result, err = r.Reconcile(ctx, req)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(maintenanceCheckInterval))
				Expect(apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(latePod), latePod))).To(BeTrue())
				Expect(k8sClient.Get(ctx, nmKey, current)).To(Succeed())
				Expect(current.Status.Phase).To(Equal(v1beta1.MaintenanceSucceeded))
				Expect(current.Status.DrainProgress).To(Equal(100))
				Expect(current.Status.PendingPodsRefs).To(BeEmpty())
				Expect(k8sClient.Get(ctx, nodeKey, currentNode)).To(Succeed())
				Expect(currentNode.Spec.Unschedulable).To(BeTrue())
				Expect(isTaintExist(currentNode, drainTaint.Key, drainTaint.Effect)).To(BeTrue())
				Expect(currentNode.Labels[commonLabels.ExcludeFromRemediation]).To(Equal("true"))
				renewedLease, err := r.LeaseManager.GetLease(ctx, node)
				Expect(err).NotTo(HaveOccurred())
				Expect(renewedLease.Spec.RenewTime.After(currentLease.Spec.RenewTime.Time)).To(BeTrue())

				By("Deleting the request and waiting for cleanup")
				Expect(k8sClient.Delete(ctx, nm)).To(Succeed())
				Eventually(func(g Gomega) {
					g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, nmKey, current))).To(BeTrue())
					g.Expect(k8sClient.Get(ctx, nodeKey, currentNode)).To(Succeed())
					g.Expect(currentNode.Spec.Unschedulable).To(BeFalse())
					g.Expect(currentNode.Spec.Taints).NotTo(ContainElement(nodeUnschedulableTaint))
					g.Expect(isTaintExist(currentNode, drainTaint.Key, drainTaint.Effect)).To(BeFalse())
					g.Expect(currentNode.Labels).NotTo(HaveKey(commonLabels.ExcludeFromRemediation))
					_, err := r.LeaseManager.GetLease(ctx, node)
					g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
				}, defaultTimeout, defaultInterval).Should(Succeed())
				verifyEvent(corev1.EventTypeNormal, utils.EventReasonRemovedMaintenance, utils.EventMessageRemovedMaintenance)
			})
		})
		When("the node was already cordoned", func() {
			BeforeEach(func() {
				nodeOne.Spec.Unschedulable = true
				nodeOne.Spec.Taints = append(nodeOne.Spec.Taints, nodeUnschedulableTaint)
				Expect(k8sClient.Update(ctx, nodeOne)).To(Succeed())

				nm = getTestNM("node-maintenance-precordoned", taintedNodeName)
				Expect(k8sClient.Create(ctx, nm)).To(Succeed())
				DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, nm))).To(Succeed()) })
			})
			It("should leave the node cordoned after deletion", func() {
				maintenance := &v1beta1.NodeMaintenance{}
				nmKey := client.ObjectKeyFromObject(nm)
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, nmKey, maintenance)).To(Succeed())
					g.Expect(maintenance.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingCordoned))
					g.Expect(maintenance.Status.Phase).To(Equal(v1beta1.MaintenanceSucceeded))
				}, defaultTimeout, defaultInterval).Should(Succeed())

				Expect(k8sClient.Delete(ctx, nm)).To(Succeed())
				Eventually(func() bool {
					return apierrors.IsNotFound(k8sClient.Get(ctx, nmKey, maintenance))
				}, defaultTimeout, defaultInterval).Should(BeTrue())
				node := &corev1.Node{}
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nodeOne), node)).To(Succeed())
				Expect(node.Spec.Unschedulable).To(BeTrue())
				Expect(node.Spec.Taints).To(ContainElement(nodeUnschedulableTaint))
				Expect(node.Spec.Taints).NotTo(ContainElement(drainTaint))
			})
		})
		When("nm CR is invalid for a missing node", func() {
			BeforeEach(func() {
				nm = getTestNM("non-existing-node-cr", invalidNodeName)
				Expect(k8sClient.Create(ctx, nm)).To(Succeed())
				DeferCleanup(k8sClient.Delete, ctx, nm)
			})
			It("should fail on non existing node", func() {
				By("check nm CR status and whether LastError was updated")
				maintenance := &v1beta1.NodeMaintenance{}
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), maintenance)).To(Succeed())

				Expect(len(maintenance.Status.PendingPods)).To(Equal(0))
				Expect(len(maintenance.Status.PendingPodsRefs)).To(Equal(0))
				Expect(maintenance.Status.EvictionPods).To(Equal(0))
				Expect(maintenance.Status.TotalPods).To(Equal(0))
				Expect(maintenance.Status.DrainProgress).To(Equal(0))
				Expect(maintenance.Status.LastError).To(Equal(fmt.Sprintf("nodes \"%s\" not found", invalidNodeName)))
				Expect(maintenance.Status.LastUpdate).NotTo(BeZero())
				Expect(maintenance.Status.ErrorOnLeaseCount).To(Equal(0))
				Expect(maintenance.Status.Phase).To(Equal(v1beta1.MaintenanceFailed))
				verifyEvent(corev1.EventTypeNormal, utils.EventReasonBeginMaintenance, utils.EventMessageBeginMaintenance)
				verifyEvent(corev1.EventTypeWarning, utils.EventReasonFailedMaintenance, utils.EventMessageFailedMaintenance)
				verifyNoEvent(corev1.EventTypeNormal, utils.EventReasonSucceedMaintenance, utils.EventMessageSucceedMaintenance)
			})
		})
		When("lease is already held by another entity", func() {
			BeforeEach(func() {
				originalLeaseManager := r.LeaseManager
				r.LeaseManager = &mockLeaseManager{
					Manager:         originalLeaseManager.(*mockLeaseManager).Manager,
					requestLeaseErr: lease.AlreadyHeldError{},
				}
				DeferCleanup(func() {
					r.LeaseManager = originalLeaseManager
				})

				nm = getTestNM("node-maintenance-lease-held", taintedNodeName)
				Expect(k8sClient.Create(ctx, nm)).To(Succeed())
				DeferCleanup(k8sClient.Delete, ctx, nm)
			})
			It("should retry without incrementing ErrorOnLeaseCount when DrainProgress is 0", func() {
				By("Waiting for the reconciler to attempt lease acquisition and report the error")
				maintenance := &v1beta1.NodeMaintenance{}
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), maintenance)).To(Succeed())
					g.Expect(maintenance.Status.LastError).To(ContainSubstring("failed to obtain a lease that is not owned by us"))
				}, defaultTimeout, defaultInterval).Should(Succeed())

				By("Verifying ErrorOnLeaseCount stays at 0 since DrainProgress is 0")
				Expect(maintenance.Status.ErrorOnLeaseCount).To(Equal(0))
				Expect(maintenance.Status.DrainProgress).To(Equal(0))

				By("Verifying maintenance stays in Running phase, not Failed")
				Expect(maintenance.Status.Phase).To(Equal(v1beta1.MaintenanceRunning))
				Expect(maintenance.Status.OriginalScheduling).To(Equal(v1beta1.SchedulingPending))
				node := &corev1.Node{}
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nodeOne), node)).To(Succeed())
				Expect(node.Spec.Unschedulable).To(BeFalse())
				Expect(node.Spec.Taints).NotTo(ContainElement(drainTaint))
				verifyNoEvent(corev1.EventTypeWarning, utils.EventReasonFailedMaintenance, utils.EventMessageFailedMaintenance)
			})
		})
		When("lease is held then released by another entity", func() {
			BeforeEach(func() {
				originalLeaseManager := r.LeaseManager
				// The mock returns AlreadyHeldError for exactly (maxAllowedErrorToUpdateOwnedLease + 2)
				// RequestLease calls, then returns nil — simulating NHC releasing the lease.
				// Since DrainProgress=0 throughout the failure period, ErrorOnLeaseCount is never
				// incremented and no FailedMaintenance event is emitted.
				r.LeaseManager = &mockLeaseManager{
					Manager:            originalLeaseManager.(*mockLeaseManager).Manager,
					requestLeaseErr:    lease.AlreadyHeldError{},
					maxRequestFailures: maxAllowedErrorToUpdateOwnedLease + 2,
				}
				DeferCleanup(func() {
					r.LeaseManager = originalLeaseManager
				})

				nm = getTestNM("node-maintenance-lease-released", taintedNodeName)
				Expect(k8sClient.Create(ctx, nm)).To(Succeed())
				DeferCleanup(k8sClient.Delete, ctx, nm)
			})
			It("should succeed maintenance directly after lease is released without entering Failed state", func() {
				By("Confirming the lease was held by another entity")
				maintenance := &v1beta1.NodeMaintenance{}
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), maintenance)).To(Succeed())
					g.Expect(maintenance.Status.LastError).To(ContainSubstring("failed to obtain a lease that is not owned by us"))
				}, defaultTimeout, defaultInterval).Should(Succeed())

				By("Waiting for NMO to acquire the lease and complete maintenance")
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), maintenance)).To(Succeed())
					g.Expect(maintenance.Status.Phase).To(Equal(v1beta1.MaintenanceSucceeded))
					g.Expect(maintenance.Status.ErrorOnLeaseCount).To(Equal(0))
					g.Expect(maintenance.Status.DrainProgress).To(Equal(100))
				}, defaultTimeout, defaultInterval).Should(Succeed())

				By("Verifying node was cordoned with proper taints")
				node := &corev1.Node{}
				Expect(k8sClient.Get(ctx, client.ObjectKey{Name: taintedNodeName}, node)).To(Succeed())
				Expect(node.Spec.Unschedulable).To(BeTrue())
				Expect(isTaintExist(node, drainTaint.Key, corev1.TaintEffectNoSchedule)).To(BeTrue())
				Expect(isTaintExist(node, nodeUnschedulableTaint.Key, corev1.TaintEffectNoSchedule)).To(BeTrue())

				verifyNoEvent(corev1.EventTypeWarning, utils.EventReasonFailedMaintenance, utils.EventMessageFailedMaintenance)
				verifyEvent(corev1.EventTypeNormal, utils.EventReasonSucceedMaintenance, utils.EventMessageSucceedMaintenance)
			})
		})
		When("lease is transiently lost during maintenance", func() {
			BeforeEach(func() {
				originalLeaseManager := r.LeaseManager
				// First RequestLease succeeds (NMO starts maintenance), then 2 calls
				// fail with AlreadyHeldError (another entity temporarily takes the
				// lease), then succeed again (lease released back to NMO).
				// 2 failures < threshold of 4, so NMO suspends, then resumes
				// maintenance and eventually succeeds.
				r.LeaseManager = &mockLeaseManager{
					Manager:            originalLeaseManager.(*mockLeaseManager).Manager,
					requestLeaseErr:    lease.AlreadyHeldError{},
					failAfterSuccesses: 1,
					maxRequestFailures: 2,
				}
				DeferCleanup(func() {
					r.LeaseManager = originalLeaseManager
				})

				nm = getTestNM("node-maintenance-lease-recovered", taintedNodeName)
				Expect(k8sClient.Create(ctx, nm)).To(Succeed())
				DeferCleanup(k8sClient.Delete, ctx, nm)
			})
			It("should suspend, recover the lease, and succeed maintenance", func() {
				By("Confirming the lease was lost during maintenance")
				maintenance := &v1beta1.NodeMaintenance{}
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), maintenance)).To(Succeed())
					g.Expect(maintenance.Status.LastError).To(ContainSubstring("failed to extend a lease that used to be owned by us"))
				}, defaultTimeout, defaultInterval).Should(Succeed())

				By("Waiting for NMO to recover the lease and complete maintenance")
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), maintenance)).To(Succeed())
					g.Expect(maintenance.Status.Phase).To(Equal(v1beta1.MaintenanceSucceeded))
					g.Expect(maintenance.Status.ErrorOnLeaseCount).To(Equal(0))
					g.Expect(maintenance.Status.DrainProgress).To(Equal(100))
				}, defaultTimeout, defaultInterval).Should(Succeed())

				By("Verifying no FailedMaintenance event was emitted")
				verifyNoEvent(corev1.EventTypeWarning, utils.EventReasonFailedMaintenance, utils.EventMessageFailedMaintenance)
				verifyEvent(corev1.EventTypeNormal, utils.EventReasonSucceedMaintenance, utils.EventMessageSucceedMaintenance)
			})
		})
		When("nm CR is deleted and NMO finalizer is already removed", func() {
			BeforeEach(func() {
				nm = getTestNM("node-maintenance-cr-deletion-no-finalizer", taintedNodeName)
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
					g.Expect(maintenance.Status.Phase).To(Equal(v1beta1.MaintenanceSucceeded))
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

				By("Verifying node stays uncordoned — no rogue reconcile re-applies maintenance")
				Consistently(func(g Gomega) {
					node := &corev1.Node{}
					g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: taintedNodeName}, node)).To(Succeed())
					g.Expect(node.Spec.Unschedulable).To(BeFalse())
					g.Expect(isTaintExist(node, drainTaint.Key, corev1.TaintEffectNoSchedule)).To(BeFalse())
				}, 2*time.Second, defaultInterval).Should(Succeed())
			})
		})
		When("lease is permanently lost during maintenance", func() {
			BeforeEach(func() {
				originalLeaseManager := r.LeaseManager
				// First RequestLease succeeds (NMO starts maintenance), then all
				// subsequent calls return AlreadyHeldError — simulating the lease
				// being permanently taken by another entity during maintenance.
				// ErrorOnLeaseCount exceeds the threshold and NMO gives up.
				r.LeaseManager = &mockLeaseManager{
					Manager:            originalLeaseManager.(*mockLeaseManager).Manager,
					requestLeaseErr:    lease.AlreadyHeldError{},
					failAfterSuccesses: 1,
				}
				DeferCleanup(func() {
					r.LeaseManager = originalLeaseManager
				})

				nm = getTestNM("node-maintenance-lease-lost", taintedNodeName)
				Expect(k8sClient.Create(ctx, nm)).To(Succeed())
				DeferCleanup(k8sClient.Delete, ctx, nm)
			})
			It("should fail maintenance when lease cannot be recovered", func() {
				By("Waiting for maintenance to start, lease errors to exceed the threshold, and phase to become Failed")
				maintenance := &v1beta1.NodeMaintenance{}
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), maintenance)).To(Succeed())
					g.Expect(maintenance.Status.DrainProgress).To(BeNumerically(">", 0))
					g.Expect(maintenance.Status.ErrorOnLeaseCount).To(BeNumerically(">", maxAllowedErrorToUpdateOwnedLease))
					g.Expect(maintenance.Status.Phase).To(Equal(v1beta1.MaintenanceFailed))
				}, defaultTimeout, defaultInterval).Should(Succeed())

				By("Verifying maintenance failed event was emitted")
				verifyEvent(corev1.EventTypeWarning, utils.EventReasonFailedMaintenance, utils.EventMessageFailedMaintenance)

				By("Verifying LastError mentions lease extension failure")
				Expect(maintenance.Status.LastError).To(ContainSubstring("maintenance failed: lease could not be extended"))

				By("Verifying terminal failure does not rewrite resources or schedule another check")
				result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(nm)})
				Expect(err).NotTo(HaveOccurred())
				Expect(result).To(BeZero())
				current := &v1beta1.NodeMaintenance{}
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(nm), current)).To(Succeed())
				Expect(current.ResourceVersion).To(Equal(maintenance.ResourceVersion))
				node := &corev1.Node{}
				Expect(k8sClient.Get(ctx, client.ObjectKey{Name: nm.Spec.NodeName}, node)).To(Succeed())
				Expect(node.Spec.Unschedulable).To(BeFalse())
				Expect(isTaintExist(node, drainTaint.Key, drainTaint.Effect)).To(BeFalse())
			})
		})
	})
})

// isLabelExist checks whether a node label has the value true
func isLabelExist(node *corev1.Node, label string) bool {
	return node.Labels[label] == "true"
}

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
			Name:   nodeName,
			Labels: map[string]string{dummyLabelKey: dummyLabelValue},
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

func getTestNM(crName, nodeName string) *v1beta1.NodeMaintenance {
	return &v1beta1.NodeMaintenance{
		ObjectMeta: metav1.ObjectMeta{
			Name: crName,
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

type mockLeaseManager struct {
	lease.Manager
	requestLeaseErr error

	// failAfterSuccesses: if > 0, the first N RequestLease calls succeed,
	// then requestLeaseErr is returned. Use for "succeed then fail" scenarios.
	failAfterSuccesses int
	// maxRequestFailures: if > 0, requestLeaseErr is returned for at most N calls,
	// then nil is returned. 0 means unlimited failures once they start.
	// Use for "fail then succeed" scenarios.
	maxRequestFailures int

	callCount int
	failCount int
}

func (mock *mockLeaseManager) RequestLease(ctx context.Context, obj client.Object, duration time.Duration) error {
	if mock.requestLeaseErr == nil {
		return mock.Manager.RequestLease(ctx, obj, duration)
	}
	mock.callCount++
	if mock.failAfterSuccesses > 0 && mock.callCount <= mock.failAfterSuccesses {
		return nil
	}
	if mock.maxRequestFailures > 0 && mock.failCount >= mock.maxRequestFailures {
		return nil
	}
	mock.failCount++
	return mock.requestLeaseErr
}
