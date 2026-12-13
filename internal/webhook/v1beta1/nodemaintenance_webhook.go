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
	"errors"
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
	errorNodeNameMismatch        = "metadata.name must equal spec.nodeName"
	errorNodeNameRequired        = "spec.nodeName must not be empty"
	errorNodeNameUpdateForbidden = "updating spec.NodeName isn't allowed"
)

// log is for logging in this package.
var nodemaintenancelog = logf.Log.WithName("nodemaintenance-resource")

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!

func SetupNodeMaintenanceWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &nodemaintenancev1beta1.NodeMaintenance{}).
		WithValidator(&nodeMaintenanceValidator{apiReader: mgr.GetAPIReader()}).
		Complete()
}

// TODO(user): change verbs to "verbs=create;update;delete" if you want to enable deletion validation.
//+kubebuilder:webhook:path=/validate-nodemaintenance-zjp2000-github-io-v1beta1-nodemaintenance,mutating=false,failurePolicy=fail,sideEffects=None,groups=nodemaintenance.zjp2000.github.io,resources=nodemaintenances,verbs=create;update,versions=v1beta1,name=vnodemaintenance.zjp2000.github.io,admissionReviewVersions=v1

type nodeMaintenanceValidator struct {
	apiReader client.Reader
}

var _ admission.Validator[*nodemaintenancev1beta1.NodeMaintenance] = &nodeMaintenanceValidator{}

// ValidateCreate implements webhook.Validator so a webhook will be registered for the type
func (v *nodeMaintenanceValidator) ValidateCreate(ctx context.Context, nm *nodemaintenancev1beta1.NodeMaintenance) (admission.Warnings, error) {
	nodemaintenancelog.Info("validate create", "name", nm.Name, "nodeName", nm.Spec.NodeName)
	if err := validateMaintenanceIdentity(nm); err != nil {
		return nil, err
	}
	return nil, v.validateNodeExists(ctx, nm.Spec.NodeName)
}

// ValidateUpdate implements webhook.Validator so a webhook will be registered for the type
func (v *nodeMaintenanceValidator) ValidateUpdate(_ context.Context, nmOld, nmNew *nodemaintenancev1beta1.NodeMaintenance) (admission.Warnings, error) {
	if nmNew.Spec.NodeName != nmOld.Spec.NodeName {
		return nil, errors.New(errorNodeNameUpdateForbidden)
	}
	return nil, validateMaintenanceIdentity(nmNew)
}

// ValidateDelete implements webhook.Validator so a webhook will be registered for the type
func (v *nodeMaintenanceValidator) ValidateDelete(_ context.Context, nm *nodemaintenancev1beta1.NodeMaintenance) (admission.Warnings, error) {
	nodemaintenancelog.Info("validate delete", "name", nm.Name)
	return nil, nil
}

func validateMaintenanceIdentity(nm *nodemaintenancev1beta1.NodeMaintenance) error {
	if nm.Spec.NodeName == "" {
		return errors.New(errorNodeNameRequired)
	}
	if nm.Name != nm.Spec.NodeName {
		return fmt.Errorf("%s: name=%q, nodeName=%q", errorNodeNameMismatch, nm.Name, nm.Spec.NodeName)
	}
	return nil
}

func (v *nodeMaintenanceValidator) validateNodeExists(ctx context.Context, nodeName string) error {
	var node corev1.Node
	if err := v.apiReader.Get(ctx, client.ObjectKey{Name: nodeName}, &node); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf(errorNodeNotExists, nodeName)
		}
		return fmt.Errorf("could not get node %q for validation: %w", nodeName, err)
	}
	return nil
}
