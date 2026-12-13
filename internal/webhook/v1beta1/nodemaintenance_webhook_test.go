// Modified for kube-node-maintenance: adapted project imports.
package v1beta1

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nodemaintenancev1beta1 "github.com/zjp2000/kube-node-maintenance/api/v1beta1"
)

var _ = Describe("NodeMaintenance Validation", func() {
	It("allows independent maintenance on a worker and a control-plane node", func() {
		worker := createTestNode("worker", false)
		createTestMaintenance(worker.Name)
		controlPlane := createTestNode("control-plane", true)
		createTestMaintenance(controlPlane.Name)
	})

	It("rejects maintenance for a missing node", func() {
		nm := getTestNMO("missing-node")
		Expect(k8sClient.Create(ctx, nm)).To(MatchError(ContainSubstring(fmt.Sprintf(errorNodeNotExists, nm.Name))))
	})

	It("rejects a maintenance name that differs from the node name", func() {
		node := createTestNode("node-for-mismatch", false)
		nm := getTestNMO(node.Name)
		nm.Name = "different-name"
		Expect(k8sClient.Create(ctx, nm)).To(MatchError(ContainSubstring(errorNodeNameMismatch)))

		nm = getTestNMO(node.Name)
		nm.Name, nm.GenerateName = "", "generated-"
		Expect(k8sClient.Create(ctx, nm)).To(MatchError(ContainSubstring(errorNodeNameMismatch)))
	})

	It("rejects an empty nodeName", func() {
		nm := getTestNMO("empty-node-name")
		nm.Spec.NodeName = ""
		Expect(k8sClient.Create(ctx, nm)).NotTo(Succeed())
	})

	It("returns AlreadyExists for a duplicate", func() {
		node := createTestNode("node-for-duplicate", false)
		createTestMaintenance(node.Name)
		Expect(k8sClient.Create(ctx, getTestNMO(node.Name))).To(Satisfy(apierrors.IsAlreadyExists))
	})

	It("allows only one of two concurrent creates for the same node", func() {
		node := createTestNode("node-for-concurrent-create", false)
		requestCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		ready := make(chan struct{}, 2)
		start := make(chan struct{})
		results := make(chan error, 2)
		for range 2 {
			nm := getTestNMO(node.Name)
			go func() {
				ready <- struct{}{}
				<-start
				results <- k8sClient.Create(requestCtx, nm)
			}()
		}
		for range 2 {
			<-ready
		}
		close(start)
		Expect([]error{<-results, <-results}).To(ConsistOf(BeNil(), Satisfy(apierrors.IsAlreadyExists)))

		var list nodemaintenancev1beta1.NodeMaintenanceList
		Expect(k8sClient.List(ctx, &list, client.MatchingFields{"metadata.name": node.Name})).To(Succeed())
		Expect(list.Items).To(HaveLen(1))
		DeferCleanup(k8sClient.Delete, ctx, &list.Items[0])
	})

	It("rejects changing the target node", func() {
		node := createTestNode("node-for-update", false)
		nm := createTestMaintenance(node.Name)
		nm.Spec.NodeName = "new-node-name"
		Expect(k8sClient.Update(ctx, nm)).To(MatchError(ContainSubstring(errorNodeNameUpdateForbidden)))
	})

	It("allows reason and finalizer changes even after the node is deleted", func() {
		node := createTestNode("node-for-missing-update", false)
		nm := createTestMaintenance(node.Name)
		nm.Spec.Reason = "Kernel upgrade"
		Expect(k8sClient.Update(ctx, nm)).To(Succeed())
		nm.Finalizers = []string{nodemaintenancev1beta1.NodeMaintenanceFinalizer}
		Expect(k8sClient.Update(ctx, nm)).To(Succeed())

		Expect(k8sClient.Delete(ctx, node)).To(Succeed())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(node), &corev1.Node{})).To(Satisfy(apierrors.IsNotFound))
		nm.Spec.Reason = "Node removed"
		Expect(k8sClient.Update(ctx, nm)).To(Succeed())
		Expect(k8sClient.Delete(ctx, nm)).To(Succeed())
		key := client.ObjectKeyFromObject(nm)
		Expect(k8sClient.Get(ctx, key, nm)).To(Succeed())
		Expect(nm.DeletionTimestamp.IsZero()).To(BeFalse())
		nm.Finalizers = nil
		Expect(k8sClient.Update(ctx, nm)).To(Succeed())
		Expect(k8sClient.Get(ctx, key, nm)).To(Satisfy(apierrors.IsNotFound))
	})

	It("holds the name until the deleting maintenance is fully removed", func() {
		node := createTestNode("node-for-recreate", false)
		nm := createTestMaintenance(node.Name)
		nm.Finalizers = []string{nodemaintenancev1beta1.NodeMaintenanceFinalizer}
		Expect(k8sClient.Update(ctx, nm)).To(Succeed())
		Expect(k8sClient.Delete(ctx, nm)).To(Succeed())
		key := client.ObjectKeyFromObject(nm)
		Expect(k8sClient.Get(ctx, key, nm)).To(Succeed())
		Expect(nm.DeletionTimestamp.IsZero()).To(BeFalse())
		Expect(k8sClient.Create(ctx, getTestNMO(node.Name))).To(Satisfy(apierrors.IsAlreadyExists))

		nm.Finalizers = nil
		Expect(k8sClient.Update(ctx, nm)).To(Succeed())
		Expect(k8sClient.Get(ctx, key, nm)).To(Satisfy(apierrors.IsNotFound))
		Expect(createTestMaintenance(node.Name).UID).NotTo(Equal(nm.UID))
	})
})

func createTestNode(name string, isControlPlane bool) *corev1.Node {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if isControlPlane {
		node.Labels = map[string]string{"node-role.kubernetes.io/control-plane": ""}
	}
	Expect(k8sClient.Create(ctx, node)).To(Succeed())
	DeferCleanup(func() error { return client.IgnoreNotFound(k8sClient.Delete(ctx, node)) })
	return node
}

func getTestNMO(nodeName string) *nodemaintenancev1beta1.NodeMaintenance {
	return &nodemaintenancev1beta1.NodeMaintenance{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName},
		Spec:       nodemaintenancev1beta1.NodeMaintenanceSpec{NodeName: nodeName},
	}
}

func createTestMaintenance(nodeName string) *nodemaintenancev1beta1.NodeMaintenance {
	nm := getTestNMO(nodeName)
	Expect(k8sClient.Create(ctx, nm)).To(Succeed())
	DeferCleanup(func() error { return client.IgnoreNotFound(k8sClient.Delete(ctx, nm)) })
	return nm
}

type testAPIReader struct {
	get func(context.Context, client.ObjectKey, client.Object) error
}

func (r testAPIReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	return r.get(ctx, key, obj)
}

func (testAPIReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	panic("validation must not list resources")
}

func TestValidateCreateReadsNodeWithAdmissionContext(t *testing.T) {
	apiErr := errors.New("API unavailable")
	for _, tc := range []struct {
		name   string
		apiErr error
		cancel bool
	}{
		{name: "one Node Get"},
		{name: "wraps API error", apiErr: apiErr},
		{name: "propagates cancellation", apiErr: context.Canceled, cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			nm := getTestNMO("worker")
			gets := 0
			v := nodeMaintenanceValidator{apiReader: testAPIReader{get: func(gotCtx context.Context, key client.ObjectKey, obj client.Object) error {
				gets++
				g.Expect(gotCtx).To(BeIdenticalTo(ctx))
				g.Expect(key).To(Equal(client.ObjectKey{Name: nm.Spec.NodeName}))
				g.Expect(obj).To(BeAssignableToTypeOf(&corev1.Node{}))
				if tc.cancel {
					cancel()
					return gotCtx.Err()
				}
				return tc.apiErr
			}}}
			_, err := v.ValidateCreate(ctx, nm)
			if tc.apiErr == nil {
				g.Expect(err).NotTo(HaveOccurred())
			} else {
				g.Expect(err).To(MatchError(ContainSubstring(`could not get node "worker" for validation`)))
				g.Expect(errors.Is(err, tc.apiErr)).To(BeTrue())
			}
			g.Expect(gets).To(Equal(1))
		})
	}
}

func TestValidateIdentityWithoutAPIReads(t *testing.T) {
	g := NewWithT(t)
	v := nodeMaintenanceValidator{} // Any read from this validator would fail.
	nm := getTestNMO("worker")
	invalid := nm.DeepCopy()
	invalid.Name = "different-name"
	_, err := v.ValidateCreate(t.Context(), invalid)
	g.Expect(err).To(MatchError(ContainSubstring(errorNodeNameMismatch)))
	_, err = v.ValidateUpdate(t.Context(), invalid, invalid.DeepCopy())
	g.Expect(err).To(MatchError(ContainSubstring(errorNodeNameMismatch)))
	invalid.Spec.NodeName = ""
	_, err = v.ValidateCreate(t.Context(), invalid)
	g.Expect(err).To(MatchError(errorNodeNameRequired))

	updated := nm.DeepCopy()
	updated.Spec.Reason = "Kernel upgrade"
	updated.Annotations = map[string]string{"test": "update"}
	_, err = v.ValidateUpdate(t.Context(), nm, updated)
	g.Expect(err).NotTo(HaveOccurred())
}
