package lease

import (
	"context"
	"errors"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	coordv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestLeaseNamespaceCreateRace(t *testing.T) {
	namespaces := schema.GroupResource{Resource: "namespaces"}
	for _, err := range []error{
		apierrors.NewAlreadyExists(namespaces, defaultLeaseNs),
		apierrors.NewForbidden(namespaces, defaultLeaseNs, errors.New("denied")),
	} {
		t.Run(string(apierrors.ReasonForError(err)), func(t *testing.T) {
			g := NewWithT(t)
			t.Setenv(NSEnvVar, "")
			creates := 0
			cl := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
				Create: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
					creates++
					g.Expect(obj).To(BeAssignableToTypeOf(&corev1.Namespace{}))
					g.Expect(obj.GetName()).To(Equal(defaultLeaseNs))
					return err
				},
			}).Build()
			manager, initErr := NewManager(cl, "knm")
			g.Expect(creates).To(Equal(1))
			if apierrors.IsAlreadyExists(err) {
				g.Expect(initErr).NotTo(HaveOccurred())
				g.Expect(manager).NotTo(BeNil())
			} else {
				g.Expect(initErr).To(MatchError(err))
				g.Expect(manager).To(BeNil())
			}
		})
	}
}

func TestRequestLeaseCreateRace(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	t.Setenv(NSEnvVar, "")
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node", UID: "node-uid"}}
	duration := time.Hour
	gets, creates, updates := 0, 0, 0
	key := client.ObjectKey{Namespace: defaultLeaseNs, Name: "node-node"}
	resource := schema.GroupResource{Group: coordv1.GroupName, Resource: "leases"}
	alreadyExists := apierrors.NewAlreadyExists(resource, key.Name)
	conflict := apierrors.NewConflict(resource, key.Name, errors.New("version changed"))
	cl := fake.NewClientBuilder().WithObjects(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: defaultLeaseNs}}).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*coordv1.Lease); ok {
					gets++
				}
				return cl.Get(ctx, key, obj, opts...)
			},
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				creates++
				foreign := obj.(*coordv1.Lease).DeepCopy()
				foreign.Spec.HolderIdentity = ptr.To("foreign")
				g.Expect(client.ObjectKeyFromObject(foreign)).To(Equal(key))
				g.Expect(cl.Create(ctx, foreign, opts...)).To(Succeed())
				return alreadyExists
			},
			Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
				updates++
				return conflict
			},
		}).Build()
	manager, err := NewManager(cl, "knm")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(manager.RequestLease(ctx, node, duration)).To(MatchError(alreadyExists))
	g.Expect(gets).To(Equal(1))
	g.Expect(manager.RequestLease(ctx, node, duration)).To(MatchError(ContainSubstring("foreign")))
	g.Expect(gets).To(Equal(2))
	g.Expect(creates).To(Equal(1))
	g.Expect(updates).To(BeZero())

	// A subsequent request by the current holder tries just one Update.
	owner, err := NewManager(cl, "foreign")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(owner.RequestLease(ctx, node, 2*duration)).To(MatchError(conflict))
	g.Expect(gets).To(Equal(3))
	g.Expect(updates).To(Equal(1))
}
