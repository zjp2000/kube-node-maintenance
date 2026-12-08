/*
Copyright 2021.

Modified for kube-node-maintenance: adapted project imports and webhook registration.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1beta1

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	nodemaintenancev1beta1 "github.com/zjp2000/kube-node-maintenance/api/v1beta1"
)

const (
	errorNodeNotExists           = "invalid nodeName, no node with name %s found"
	errorNodeMaintenanceExists   = "invalid nodeName, a NodeMaintenance for node %s already exists"
	errorNodeNameUpdateForbidden = "updating spec.NodeName isn't allowed"
)

// log is for logging in this package.
var nodemaintenancelog = logf.Log.WithName("nodemaintenance-resource")

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!

func SetupNodeMaintenanceWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &nodemaintenancev1beta1.NodeMaintenance{}).
		WithValidator(&nodeMaintenanceValidator{client: mgr.GetClient()}).
		Complete()
}

// TODO(user): change verbs to "verbs=create;update;delete" if you want to enable deletion validation.
//+kubebuilder:webhook:path=/validate-nodemaintenance-zjp2000-github-io-v1beta1-nodemaintenance,mutating=false,failurePolicy=fail,sideEffects=None,groups=nodemaintenance.zjp2000.github.io,resources=nodemaintenances,verbs=create;update,versions=v1beta1,name=vnodemaintenance.zjp2000.github.io,admissionReviewVersions=v1

type nodeMaintenanceValidator struct {
	client client.Client
}

var _ admission.Validator[*nodemaintenancev1beta1.NodeMaintenance] = &nodeMaintenanceValidator{}

// ValidateCreate implements webhook.Validator so a webhook will be registered for the type
func (v *nodeMaintenanceValidator) ValidateCreate(_ context.Context, nm *nodemaintenancev1beta1.NodeMaintenance) (admission.Warnings, error) {
	nodemaintenancelog.Info("validate create", "name", nm.Name)

	// Validate that node with given name exists
	nodeName := nm.Spec.NodeName
	if err := v.validateNodeExists(nodeName); err != nil {
		nodemaintenancelog.Info("validation failed ", "nmName", nm.Name, "nodeName", nodeName, "error", err)
		return nil, err
	}

	// Validate that no NodeMaintenance for given node exists yet
	if err := v.validateNoNodeMaintenanceExists(nodeName); err != nil {
		nodemaintenancelog.Info("validation failed", "nmName", nm.Name, "nodeName", nodeName, "error", err)
		return nil, err
	}

	return nil, nil
}

// ValidateUpdate implements webhook.Validator so a webhook will be registered for the type
func (v *nodeMaintenanceValidator) ValidateUpdate(_ context.Context, nmOld, nmNew *nodemaintenancev1beta1.NodeMaintenance) (admission.Warnings, error) {
	// Validate that node name didn't change
	if nmNew.Spec.NodeName != nmOld.Spec.NodeName {
		nodemaintenancelog.Info("validation failed", "error", errorNodeNameUpdateForbidden)
		return nil, fmt.Errorf(errorNodeNameUpdateForbidden)
	}
	return nil, nil
}

// ValidateDelete implements webhook.Validator so a webhook will be registered for the type
func (v *nodeMaintenanceValidator) ValidateDelete(_ context.Context, nm *nodemaintenancev1beta1.NodeMaintenance) (admission.Warnings, error) {
	nodemaintenancelog.Info("validate delete", "name", nm.Name)
	return nil, nil
}

func (v *nodeMaintenanceValidator) validateNodeExists(nodeName string) error {
	if err := v.client.Get(context.TODO(), client.ObjectKey{Name: nodeName}, &corev1.Node{}); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf(errorNodeNotExists, nodeName)
		}
		return fmt.Errorf("could not get node for validating spec.NodeName, please try again: %w", err)
	}
	return nil
}

func (v *nodeMaintenanceValidator) validateNoNodeMaintenanceExists(nodeName string) error {
	var nodeMaintenances nodemaintenancev1beta1.NodeMaintenanceList
	if err := v.client.List(context.TODO(), &nodeMaintenances, &client.ListOptions{}); err != nil {
		return fmt.Errorf("could not list NodeMaintenances for validating spec.NodeName, please try again: %v", err)
	}

	for _, nm := range nodeMaintenances.Items {
		if nm.Spec.NodeName == nodeName {
			return fmt.Errorf(errorNodeMaintenanceExists, nodeName)
		}
	}

	return nil
}
