package controller

import (
	"context"
	"errors"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes"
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
