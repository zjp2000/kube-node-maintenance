// Modified for kube-node-maintenance: adapted project imports.
package v1beta1

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	nodemaintenancev1beta1 "github.com/zjp2000/kube-node-maintenance/api/v1beta1"
)

var _ = Describe("NodeMaintenance Validation", func() {

	const (
		nonExistingNodeName = "node-not-exists"
		existingNodeName    = "node-exists"
	)

	Describe("creating NodeMaintenance", func() {

		Context("for not existing node", func() {

			It("should be rejected", func() {
				nm := getTestNMO(nonExistingNodeName)
				err := k8sClient.Create(context.Background(), nm)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring(errorNodeNotExists, nonExistingNodeName))
			})

		})

		Context("for node already in maintenance", func() {

			var node *corev1.Node
			var nmExisting *nodemaintenancev1beta1.NodeMaintenance

			BeforeEach(func() {
				// add a node and node maintenance CR to fake client
				node = getTestNode(existingNodeName, false)
				Expect(k8sClient.Create(context.Background(), node)).To(Succeed())

				nmExisting = getTestNMO(existingNodeName)
				Expect(k8sClient.Create(context.Background(), nmExisting)).To(Succeed())
			})

			AfterEach(func() {
				Expect(k8sClient.Delete(context.Background(), node)).To(Succeed())
				Expect(k8sClient.Delete(context.Background(), nmExisting)).To(Succeed())
			})

			It("should be rejected", func() {
				nm := getTestNMO(existingNodeName)
				Eventually(func() error {
					err := k8sClient.Create(context.Background(), nm)
					return err
				}, time.Second, 200*time.Millisecond).Should(And(
					HaveOccurred(),
					WithTransform(func(err error) string { return err.Error() }, ContainSubstring(errorNodeMaintenanceExists, existingNodeName)),
				))
			})

		})

		It("allows maintenance for a control-plane node", func() {
			node := getTestNode(existingNodeName, true)
			Expect(k8sClient.Create(context.Background(), node)).To(Succeed())
			DeferCleanup(k8sClient.Delete, context.Background(), node)

			nm := getTestNMO(existingNodeName)
			Expect(k8sClient.Create(context.Background(), nm)).To(Succeed())
			DeferCleanup(k8sClient.Delete, context.Background(), nm)
		})
	})

	Describe("updating NodeMaintenance", func() {

		Context("with new nodeName", func() {

			var node *corev1.Node

			BeforeEach(func() {
				node = getTestNode(existingNodeName, false)
				Expect(k8sClient.Create(context.Background(), node)).To(Succeed())
			})

			AfterEach(func() {
				Expect(k8sClient.Delete(context.Background(), node)).To(Succeed())
			})

			It("should be rejected", func() {
				nm := getTestNMO(existingNodeName)
				Expect(k8sClient.Create(context.Background(), nm)).To(Succeed())
				DeferCleanup(k8sClient.Delete, context.Background(), nm)
				nm.Spec.NodeName = "new-node-name"
				err := k8sClient.Update(context.Background(), nm)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring(errorNodeNameUpdateForbidden))
			})

		})
	})
})

func getTestNMO(nodeName string) *nodemaintenancev1beta1.NodeMaintenance {
	return &nodemaintenancev1beta1.NodeMaintenance{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-" + nodeName,
		},
		Spec: nodemaintenancev1beta1.NodeMaintenanceSpec{
			NodeName: nodeName,
		},
	}
}

func getTestNode(name string, isControlPlane bool) *corev1.Node {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
		},
	}
	if isControlPlane {
		node.ObjectMeta.Labels = map[string]string{
			"node-role.kubernetes.io/control-plane": "",
		}
	}
	return node
}
