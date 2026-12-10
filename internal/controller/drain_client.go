package controller

import (
	"context"
	"errors"
	"fmt"
	"sync"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	policyv1beta1 "k8s.io/api/policy/v1beta1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes"
	policyclient "k8s.io/client-go/kubernetes/typed/policy/v1"
	betapolicyclient "k8s.io/client-go/kubernetes/typed/policy/v1beta1"
	"k8s.io/kubectl/pkg/drain"
)

// Kubectl probes core/v1 for eviction support without passing its work context.
type drainClient struct {
	kubernetes.Interface
	ctx context.Context
}

func (c drainClient) Discovery() discovery.DiscoveryInterface {
	return drainDiscovery{DiscoveryInterface: c.Interface.Discovery(), ctx: c.ctx}
}

type drainDiscovery struct {
	discovery.DiscoveryInterface
	ctx context.Context
}

func (d drainDiscovery) ServerResourcesForGroupVersion(version string) (*metav1.APIResourceList, error) {
	if version != "v1" {
		return d.DiscoveryInterface.ServerResourcesForGroupVersion(version)
	}
	restClient := d.RESTClient()
	if restClient == nil {
		return nil, errors.New("eviction discovery requires a context-aware REST client")
	}
	resources := &metav1.APIResourceList{GroupVersion: version}
	if err := restClient.Get().AbsPath("/api/v1").Do(d.ctx).Into(resources); err != nil {
		return nil, err
	}
	for _, resource := range resources.APIResources {
		if resource.Name == drain.EvictionSubresource && resource.Kind == drain.EvictionKind && resource.Group != "" && resource.Version != "" {
			return resources, nil
		}
	}
	// Fail closed rather than let Helper fall back to Pod DELETE without PDB protection.
	return nil, errors.New("API server does not advertise the pod eviction subresource")
}

type evictionBlockedError struct{ error }

// Kubectl retries some rejections and flattens others to text; keep the API error for the remaining pods.
type observedEvictions struct {
	kubernetes.Interface
	mu       sync.Mutex
	rejected map[types.NamespacedName]error
}

func (c *observedEvictions) record(ctx context.Context, pod metav1.ObjectMeta, err error) error {
	if err != nil && ctx.Err() != nil {
		return err // A canceled retry must not erase the last API response.
	}
	key := types.NamespacedName{Namespace: pod.Namespace, Name: pod.Name}
	c.mu.Lock()
	defer c.mu.Unlock()
	var status apiErrors.APIStatus
	if errors.As(err, &status) && status.Status().Code >= 400 && status.Status().Code < 500 && !apiErrors.IsNotFound(err) {
		if c.rejected == nil {
			c.rejected = make(map[types.NamespacedName]error)
		}
		c.rejected[key] = err
	} else {
		delete(c.rejected, key)
	}
	return err
}

func (c *observedEvictions) blocked(pending []corev1.Pod) error {
	// Kubectl has joined the eviction workers, so no more writes can occur.
	for _, pod := range pending {
		key := types.NamespacedName{Namespace: pod.Namespace, Name: pod.Name}
		if err := c.rejected[key]; err != nil {
			return evictionBlockedError{fmt.Errorf("cannot evict pod %s: %w", key, err)}
		}
	}
	return nil
}

func (c *observedEvictions) PolicyV1() policyclient.PolicyV1Interface {
	return observedPolicyV1{PolicyV1Interface: c.Interface.PolicyV1(), observer: c}
}

type observedPolicyV1 struct {
	policyclient.PolicyV1Interface
	observer *observedEvictions
}

func (c observedPolicyV1) Evictions(namespace string) policyclient.EvictionInterface {
	return observedEvictionV1{EvictionInterface: c.PolicyV1Interface.Evictions(namespace), observer: c.observer}
}

type observedEvictionV1 struct {
	policyclient.EvictionInterface
	observer *observedEvictions
}

func (c observedEvictionV1) Evict(ctx context.Context, pod *policyv1.Eviction) error {
	return c.observer.record(ctx, pod.ObjectMeta, c.EvictionInterface.Evict(ctx, pod))
}

func (c *observedEvictions) PolicyV1beta1() betapolicyclient.PolicyV1beta1Interface {
	return observedPolicyV1beta1{PolicyV1beta1Interface: c.Interface.PolicyV1beta1(), observer: c}
}

type observedPolicyV1beta1 struct {
	betapolicyclient.PolicyV1beta1Interface
	observer *observedEvictions
}

func (c observedPolicyV1beta1) Evictions(namespace string) betapolicyclient.EvictionInterface {
	return observedEvictionV1beta1{EvictionInterface: c.PolicyV1beta1Interface.Evictions(namespace), observer: c.observer}
}

type observedEvictionV1beta1 struct {
	betapolicyclient.EvictionInterface
	observer *observedEvictions
}

func (c observedEvictionV1beta1) Evict(ctx context.Context, pod *policyv1beta1.Eviction) error {
	return c.observer.record(ctx, pod.ObjectMeta, c.EvictionInterface.Evict(ctx, pod))
}
