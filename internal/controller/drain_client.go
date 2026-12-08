package controller

import (
	"context"

	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes"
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
	resources := &metav1.APIResourceList{GroupVersion: version}
	err := d.RESTClient().Get().AbsPath("/api/v1").Do(d.ctx).Into(resources)
	if err != nil && !apiErrors.IsNotFound(err) {
		return nil, err
	}
	return resources, nil
}
